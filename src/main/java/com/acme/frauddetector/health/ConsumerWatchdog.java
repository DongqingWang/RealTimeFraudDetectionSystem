package com.acme.frauddetector.health;

import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.ingest.TransactionProcessor;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Self-heal for two stall classes chaos testing exposed:
 * (a) lag > 0 with zero processed records for two ticks (hard wedge), and
 * (b) a burst of slow publishes (>2s each), the OCB-4-8 symptom where a recreated
 * broker leaves the shared producer timing out per send while trickle progress hides
 * the stall from (a). Healing resets the producer factory (connections, metadata,
 * idempotent state) and restarts the listener containers. Conservative triggers:
 * idle periods have lag == 0 and no slow publishes, so they never fire.
 */
@Component
@ConditionalOnProperty(name = "fraud.ingest.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class ConsumerWatchdog {

    private static final Logger log = LoggerFactory.getLogger(ConsumerWatchdog.class);
    private static final double SLOW_BURST_THRESHOLD = 5;

    private final KafkaListenerEndpointRegistry registry;
    private final LagReadinessIndicator lagIndicator;
    private final TransactionProcessor processor;
    private final ProducerFactory<String, String> producerFactory;
    private final Counter slowPublishes;
    private final Counter restarts;
    private final int stallTicks;
    private final AtomicLong lastProcessed = new AtomicLong(-1);
    private double lastSlow;
    private int streak;

    public ConsumerWatchdog(KafkaListenerEndpointRegistry registry,
                            LagReadinessIndicator lagIndicator,
                            TransactionProcessor processor,
                            ProducerFactory<String, String> producerFactory,
                            MeterRegistry metrics,
                            @Value("${fraud.health.watchdog-stall-ticks:2}") int stallTicks) {
        this.registry = registry;
        this.lagIndicator = lagIndicator;
        this.processor = processor;
        this.producerFactory = producerFactory;
        this.slowPublishes = Counter.builder("fraud_publish_slow_total")
                .description("publishes slower than 2s; bursts indicate a wedged producer (OCB-4-8)")
                .register(metrics);
        this.restarts = Counter.builder("fraud_consumer_watchdog_restarts_total").register(metrics);
        this.stallTicks = stallTicks;
    }

    @Scheduled(fixedDelayString = "${fraud.health.watchdog-interval-ms:30000}")
    public void check() {
        long lag = lagIndicator.currentLag();
        long processed = processor.processedTotal();
        double slowNow = slowPublishes.count();
        boolean slowBurst = (slowNow - lastSlow) >= SLOW_BURST_THRESHOLD;
        lastSlow = slowNow;
        long previous = lastProcessed.getAndSet(processed);
        boolean noProgress = previous >= 0 && processed == previous;
        if (slowBurst || (lag > 0 && noProgress)) {
            streak++;
        } else {
            streak = 0;
        }
        if (streak >= stallTicks) {
            streak = 0;
            restarts.increment();
            log.warn("stall detected (lag={}, slowPublishBurst={}, processed={}): resetting producer and listener containers",
                    lag, slowBurst, processed);
            if (producerFactory instanceof DefaultKafkaProducerFactory<String, String> factory) {
                factory.reset();
            }
            for (MessageListenerContainer container : registry.getListenerContainers()) {
                try {
                    container.stop();
                    container.start();
                } catch (RuntimeException e) {
                    log.error("listener container restart failed", e);
                }
            }
        }
    }
}
