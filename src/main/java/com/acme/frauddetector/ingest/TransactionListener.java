package com.acme.frauddetector.ingest;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.decision.DecisionService;
import com.acme.frauddetector.domain.Transaction;
import tools.jackson.databind.ObjectMapper;

@Component
public class TransactionListener {

    private static final Logger log = LoggerFactory.getLogger(TransactionListener.class);

    private final ObjectMapper mapper;
    private final DecisionService decisionService;

    public TransactionListener(ObjectMapper mapper, DecisionService decisionService) {
        this.mapper = mapper;
        this.decisionService = decisionService;
    }

    @KafkaListener(topics = "${fraud.topics.transactions}")
    public void onRecord(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            Transaction txn = mapper.readValue(record.value(), Transaction.class);
            decisionService.decide(txn);
        } catch (Exception ex) {
            // commit 1: log+commit so one bad record cannot stall the partition;
            // bounded retry + DLQ lands in commit 2
            log.error("undecidable record topic={} partition={} offset={}",
                    record.topic(), record.partition(), record.offset(), ex);
        }
        ack.acknowledge();
    }
}
