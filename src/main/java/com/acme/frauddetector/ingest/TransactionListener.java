package com.acme.frauddetector.ingest;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.domain.Transaction;
import tools.jackson.databind.ObjectMapper;

@Component
public class TransactionListener implements TransactionSource {

    private static final Logger log = LoggerFactory.getLogger(TransactionListener.class);

    private final ObjectMapper mapper;
    private final TransactionProcessor processor;

    public TransactionListener(ObjectMapper mapper, TransactionProcessor processor) {
        this.mapper = mapper;
        this.processor = processor;
    }

    @Override
    public String transport() {
        return "kafka";
    }

    @KafkaListener(topics = "${fraud.topics.transactions}")
    public void onRecord(ConsumerRecord<String, String> record, Acknowledgment ack) {
        // deserialization failures propagate to the error handler: bounded retry, then DLQ
        Transaction txn = mapper.readValue(record.value(), Transaction.class);
        processor.process(txn, record.timestamp());
        ack.acknowledge();
    }
}
