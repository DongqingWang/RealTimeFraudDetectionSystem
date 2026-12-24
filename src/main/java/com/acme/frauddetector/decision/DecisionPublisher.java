package com.acme.frauddetector.decision;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.domain.Decision;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.ObjectMapper;

@Component
public class DecisionPublisher {

    private static final Logger log = LoggerFactory.getLogger(DecisionPublisher.class);
    private static final long SLOW_PUBLISH_MS = 2000;

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final String topic;
    private final Counter publishFailures;
    private final Counter publishSlow;
    private final io.micrometer.core.instrument.Timer publishStage;

    public DecisionPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper,
                             FraudProperties props, MeterRegistry metrics) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.topic = props.topics().decisions();
        this.publishFailures = Counter.builder("fraud_decision_publish_failures_total")
                .register(metrics);
        this.publishSlow = Counter.builder("fraud_publish_slow_total")
                .description("publishes slower than 2s; bursts indicate a wedged producer")
                .register(metrics);
        this.publishStage = io.micrometer.core.instrument.Timer.builder("fraud_pipeline_seconds")
                .tag("stage", "publish")
                .register(metrics);
    }

    public void publish(Decision decision) {
        String payload = mapper.writeValueAsString(decision);
        long startNanos = System.nanoTime();
        // Async by design: a synchronous per-record ack would serialize broker fsync
        // latency into the listener thread (~100ms/record on virtiofs-backed dev
        // brokers). Durability trade-off is documented: the producer retries internally
        // (delivery.timeout 30s) and flushes on shutdown; the authoritative audit chain
        // is the S3 snapshot job plus reconciliation, not this topic alone.
        kafka.send(topic, decision.accountId(), payload).whenComplete((result, ex) -> {
            long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000;
            publishStage.record(elapsedMs, java.util.concurrent.TimeUnit.MILLISECONDS);
            if (ex != null) {
                publishFailures.increment();
                log.error("decision publish failed txnId={} topic={}", decision.txnId(), topic, ex);
            } else if (elapsedMs > SLOW_PUBLISH_MS) {
                publishSlow.increment();
            }
        });
    }
}
