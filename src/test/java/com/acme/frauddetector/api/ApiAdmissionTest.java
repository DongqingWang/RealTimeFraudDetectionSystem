package com.acme.frauddetector.api;

import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import static org.assertj.core.api.Assertions.assertThat;

class ApiAdmissionTest {

    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();

    @Test
    void saturatesAtMaxConcurrentAndRecoversOnRelease() {
        ApiAdmission admission = new ApiAdmission(2, 10, metrics);

        assertThat(admission.tryEnter()).isTrue();
        assertThat(admission.tryEnter()).isTrue();
        assertThat(admission.tryEnter()).isFalse();
        assertThat(metrics.counter("fraud_api_rejected_total").count()).isEqualTo(1.0);

        admission.exit();
        assertThat(admission.tryEnter()).isTrue();
        assertThat(metrics.counter("fraud_api_rejected_total").count()).isEqualTo(1.0);
        admission.exit();
        admission.exit();
    }

    @Test
    void interruptedAcquireCountsAsRejected() throws Exception {
        ApiAdmission admission = new ApiAdmission(1, 60_000, metrics);
        assertThat(admission.tryEnter()).isTrue();

        Thread waiter = new Thread(() -> {
            boolean entered = admission.tryEnter();
            assertThat(entered).isFalse();
        });
        waiter.start();
        Thread.sleep(50);
        waiter.interrupt();
        waiter.join(2_000);

        assertThat(metrics.counter("fraud_api_rejected_total").count()).isEqualTo(1.0);
        admission.exit();
    }
}
