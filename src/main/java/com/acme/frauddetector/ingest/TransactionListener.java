package com.acme.frauddetector.ingest;

import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.decision.DedupGate;
import com.acme.frauddetector.decision.DecisionService;
import com.acme.frauddetector.domain.Decision;
import com.acme.frauddetector.domain.Transaction;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.ObjectMapper;

@Component
public class TransactionListener {

    private static final Logger log = LoggerFactory.getLogger(TransactionListener.class);

    private final ObjectMapper mapper;
    private final DecisionService decisionService;
    private final DedupGate dedup;
    private final EventClock eventClock;
    private final AccountIndex accountIndex;
    private final Counter dedupHits;
    private final Counter lateEvents;
    private final AtomicLong processed = new AtomicLong();

    public TransactionListener(ObjectMapper mapper, DecisionService decisionService, DedupGate dedup,
                               EventClock eventClock, AccountIndex accountIndex, MeterRegistry metrics) {
        this.mapper = mapper;
        this.decisionService = decisionService;
        this.dedup = dedup;
        this.eventClock = eventClock;
        this.accountIndex = accountIndex;
        this.dedupHits = Counter.builder("fraud_dedup_total").register(metrics);
        this.lateEvents = Counter.builder("fraud_late_total").register(metrics);
    }

    /** monotonic count of records handled; the watchdog uses it to detect stalls */
    public long processedTotal() {
        return processed.get();
    }

    @KafkaListener(topics = "${fraud.topics.transactions}")
    public void onRecord(ConsumerRecord<String, String> record, Acknowledgment ack) {
        // deserialization failures propagate to the error handler: bounded retry, then DLQ
        Transaction txn = mapper.readValue(record.value(), Transaction.class);

        String prior = dedup.reserve(txn.txnId());
        if (prior != null) {
            dedupHits.increment();
            processed.incrementAndGet();
            log.info("duplicate txnId={} suppressed (first decision {})", txn.txnId(), prior);
            ack.acknowledge();
            return;
        }

        Decision decision;
        if (eventClock.isLate(txn.occurredAt())) {
            lateEvents.increment();
            decision = decisionService.decide(txn, record.timestamp(), true,
                    accountIndex.latestDecisionId(txn.accountId()));
        } else {
            decision = decisionService.decide(txn, record.timestamp(), false, null);
            eventClock.advance(txn.occurredAt());
        }
        dedup.bind(txn.txnId(), decision.decisionId());
        accountIndex.record(txn.accountId(), decision.decisionId());
        processed.incrementAndGet();
        ack.acknowledge();
    }
}
