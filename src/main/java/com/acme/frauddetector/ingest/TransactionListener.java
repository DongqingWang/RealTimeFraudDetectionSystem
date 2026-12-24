package com.acme.frauddetector.ingest;

import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.domain.Transaction;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import tools.jackson.databind.ObjectMapper;

// decision-api role (fraud.ingest.kafka.enabled=false) runs the sync facade only:
// no listener container, no consumer in the group, no lag-gated readiness
@Component
@ConditionalOnProperty(name = "fraud.ingest.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class TransactionListener implements TransactionSource {

    private final ObjectMapper mapper;
    private final TransactionProcessor processor;
    private final Timer deserializeStage;

    public TransactionListener(ObjectMapper mapper, TransactionProcessor processor, MeterRegistry metrics) {
        this.mapper = mapper;
        this.processor = processor;
        this.deserializeStage = Timer.builder("fraud_pipeline_seconds")
                .tag("stage", "deserialize")
                .register(metrics);
    }

    @Override
    public String transport() {
        return "kafka";
    }

    @KafkaListener(topics = "${fraud.topics.transactions}")
    public void onRecord(ConsumerRecord<String, String> record, Acknowledgment ack) {
        long t0 = System.nanoTime();
        // deserialization failures propagate to the error handler: bounded retry, then DLQ
        Transaction txn = mapper.readValue(record.value(), Transaction.class);
        deserializeStage.record(System.nanoTime() - t0, TimeUnit.NANOSECONDS);
        processor.process(txn, record.timestamp());
        ack.acknowledge();
    }
}
