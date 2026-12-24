package com.acme.frauddetector.api;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Bounded-concurrency admission for the sync decision API. The sync contract is a
 * latency SLA, so saturation sheds load (503 + Retry-After) instead of queueing
 * past the budget. Rules are in-memory and sub-millisecond; the timeout is slack
 * for GC pauses, not for waiting behind slow work.
 */
@Component
public class ApiAdmission {

    private final Semaphore permits;
    private final long acquireTimeoutMs;
    private final Counter rejected;

    public ApiAdmission(@Value("${fraud.api.max-concurrent:64}") int maxConcurrent,
                        @Value("${fraud.api.acquire-timeout-ms:50}") long acquireTimeoutMs,
                        MeterRegistry metrics) {
        this.permits = new Semaphore(maxConcurrent);
        this.acquireTimeoutMs = acquireTimeoutMs;
        this.rejected = Counter.builder("fraud_api_rejected_total")
                .description("sync decisions shed at admission; sustained nonzero means raise max-concurrent or scale")
                .register(metrics);
    }

    public boolean tryEnter() {
        boolean entered;
        try {
            entered = permits.tryAcquire(acquireTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            entered = false;
        }
        if (!entered) {
            rejected.increment();
        }
        return entered;
    }

    public void exit() {
        permits.release();
    }
}
