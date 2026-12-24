package com.acme.frauddetector.health;

import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.ingest.TransactionListener;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Self-heal for a wedge class chaos testing exposed: after a full broker outage the
 * listener can stop making progress while the group still looks STABLE with backlog.
 * Lag > 0 plus two consecutive ticks of zero processed records restarts the listener
 * containers. Deliberately conservative (two ticks, lag must be positive) so idle
 * periods never trigger it.
 */
@Component
public class ConsumerWatchdog {

    private static final Logger log = LoggerFactory.getLogger(ConsumerWatchdog.class);

    private final KafkaListenerEndpointRegistry registry;
    private final LagReadinessIndicator lagIndicator;
    private final TransactionListener listener;
    private final Counter restarts;
    private final int stallTicks;
    private final AtomicLong lastProcessed = new AtomicLong(-1);
    private int streak;

    public ConsumerWatchdog(KafkaListenerEndpointRegistry registry,
                            LagReadinessIndicator lagIndicator,
                            TransactionListener listener,
                            MeterRegistry metrics,
                            @Value("${fraud.health.watchdog-stall-ticks:2}") int stallTicks) {
        this.registry = registry;
        this.lagIndicator = lagIndicator;
        this.listener = listener;
        this.restarts = Counter.builder("fraud_consumer_watchdog_restarts_total").register(metrics);
        this.stallTicks = stallTicks;
    }

    @Scheduled(fixedDelayString = "${fraud.health.watchdog-interval-ms:30000}")
    public void check() {
        long lag = lagIndicator.currentLag();
        long processed = listener.processedTotal();
        if (lag <= 0) {
            streak = 0;
            lastProcessed.set(processed);
            return;
        }
        long previous = lastProcessed.getAndSet(processed);
        if (previous >= 0 && processed == previous) {
            streak++;
        } else {
            streak = 0;
        }
        if (streak >= stallTicks) {
            streak = 0;
            restarts.increment();
            log.warn("consumer stalled with lag={}; restarting listener containers", lag);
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
