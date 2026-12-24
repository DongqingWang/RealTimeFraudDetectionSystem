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
    private static final int[] RETRY_BACKOFF_MS = {200, 800, 3200};
    private static final long SLOW_PUBLISH_MS = 2000;

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final String topic;
    private final Counter publishFailures;
    private final Counter publishSlow;

    public DecisionPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper,
                             FraudProperties props, MeterRegistry metrics) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.topic = props.topics().decisions();
        this.publishFailures = Counter.builder("fraud_decision_publish_failures_total")
                .register(metrics);
        this.publishSlow = Counter.builder("fraud_publish_slow_total")
                .description("publishes slower than 2s; bursts indicate a wedged producer (OCB-4-8)")
                .register(metrics);
    }

    public void publish(Decision decision) {
        String payload = mapper.writeValueAsString(decision);
        long startNanos = System.nanoTime();
        for (int attempt = 0; ; attempt++) {
            try {
                // keyed by accountId so downstream consumers see one account's decisions in order;
                // bounded wait: a wedged producer must never freeze the listener thread
                // (unbounded .get() once stalled a consumer into a rebalance loop)
                kafka.send(topic, decision.accountId(), payload).get(5, java.util.concurrent.TimeUnit.SECONDS);
                if ((System.nanoTime() - startNanos) / 1_000_000 > SLOW_PUBLISH_MS) {
                    publishSlow.increment();
                }
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted publishing decision " + decision.txnId(), e);
            } catch (Exception e) {
                if (attempt >= RETRY_BACKOFF_MS.length) {
                    // the decision was made but not durably recorded: surface it, never hide it
                    publishFailures.increment();
                    log.error("decision publish failed after {} attempts txnId={} topic={}",
                            attempt + 1, decision.txnId(), topic, e);
                    return;
                }
                sleep(RETRY_BACKOFF_MS[attempt]);
            }
        }
    }

    private static void sleep(int millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
