package com.acme.frauddetector.ingest;

import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.decision.DedupGate;
import com.acme.frauddetector.decision.DecisionService;
import com.acme.frauddetector.decision.RecentDecisions;
import com.acme.frauddetector.domain.Decision;
import com.acme.frauddetector.domain.Transaction;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * The transport-independent pipeline: dedup gate, watermark/correction routing,
 * decision, indexing. Kafka and SQS sources both feed this, so dual-source delivery
 * of one txnId yields exactly one decision (dedup) regardless of transport.
 */
@Component
public class TransactionProcessor {

    private static final Logger log = LoggerFactory.getLogger(TransactionProcessor.class);

    private final DecisionService decisionService;
    private final DedupGate dedup;
    private final RecentDecisions recentDecisions;
    private final EventClock eventClock;
    private final AccountIndex accountIndex;
    private final Counter dedupHits;
    private final Counter lateEvents;
    private final java.util.concurrent.atomic.AtomicLong processed =
            new java.util.concurrent.atomic.AtomicLong();

    public TransactionProcessor(DecisionService decisionService, DedupGate dedup,
                                RecentDecisions recentDecisions, EventClock eventClock,
                                AccountIndex accountIndex, MeterRegistry metrics) {
        this.decisionService = decisionService;
        this.dedup = dedup;
        this.recentDecisions = recentDecisions;
        this.eventClock = eventClock;
        this.accountIndex = accountIndex;
        this.dedupHits = Counter.builder("fraud_dedup_total").register(metrics);
        this.lateEvents = Counter.builder("fraud_late_total").register(metrics);
    }

    public Optional<Decision> process(Transaction txn, long sourceTimestampMs) {
        String prior = dedup.reserve(txn.txnId());
        if (prior != null) {
            dedupHits.increment();
            log.info("duplicate txnId={} suppressed (first decision {})", txn.txnId(), prior);
            return Optional.empty();
        }
        Decision decision;
        if (eventClock.isLate(txn.occurredAt())) {
            lateEvents.increment();
            decision = decisionService.decide(txn, sourceTimestampMs, true,
                    accountIndex.latestDecisionId(txn.accountId()));
        } else {
            decision = decisionService.decide(txn, sourceTimestampMs, false, null);
            eventClock.advance(txn.occurredAt());
        }
        dedup.bind(txn.txnId(), decision.decisionId());
        recentDecisions.put(decision);
        accountIndex.record(txn.accountId(), decision.decisionId());
        processed.incrementAndGet();
        return Optional.of(decision);
    }

    /** monotonic count of records handled; the watchdog uses it to detect stalls */
    public long processedTotal() {
        return processed.get();
    }
}
