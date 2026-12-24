package com.acme.frauddetector.api;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import com.acme.frauddetector.decision.RecentDecisions;
import com.acme.frauddetector.domain.Decision;
import com.acme.frauddetector.domain.Transaction;
import com.acme.frauddetector.ingest.TransactionProcessor;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * Sync facade over the same pipeline the Kafka listener drives: one engine, two
 * transports, one audit chain (decisions still publish to fraud.decisions + alerts,
 * asynchronously — never in the response latency path). Replay semantics: duplicate
 * txnId returns the original decision while it is inside the RecentDecisions window;
 * beyond it, 409 points at the audit chain.
 */
@RestController
public class DecisionController {

    private final TransactionProcessor processor;
    private final RecentDecisions recent;
    private final ApiAdmission admission;
    private final Timer apiTimer;

    public DecisionController(TransactionProcessor processor, RecentDecisions recent,
                              ApiAdmission admission, MeterRegistry metrics) {
        this.processor = processor;
        this.recent = recent;
        this.admission = admission;
        this.apiTimer = Timer.builder("fraud_api_seconds")
                .description("admitted sync decision requests, including publish hand-off (async)")
                .register(metrics);
    }

    @PostMapping("/api/v1/decisions")
    public ResponseEntity<?> decide(@RequestBody(required = false) Transaction txn) {
        if (txn == null || isBlank(txn.txnId()) || isBlank(txn.accountId())) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "invalid-request",
                            "detail", "txnId and accountId are required"));
        }
        if (!admission.tryEnter()) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header("Retry-After", "1")
                    .body(Map.of("error", "overloaded", "txnId", txn.txnId()));
        }
        long t0 = System.nanoTime();
        try {
            Optional<Decision> fresh = processor.process(txn, System.currentTimeMillis());
            if (fresh.isPresent()) {
                Decision decision = fresh.get();
                return ResponseEntity.ok()
                        .header("X-Decision-Id", decision.decisionId())
                        .body(decision);
            }
            Decision replay = recent.get(txn.txnId());
            if (replay != null) {
                return ResponseEntity.ok()
                        .header("X-Decision-Id", replay.decisionId())
                        .header("X-Dedup-Replay", "true")
                        .body(replay);
            }
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("error", "duplicate",
                            "txnId", txn.txnId(),
                            "detail", "original decision outside the replay window; see the fraud.decisions audit chain"));
        } finally {
            apiTimer.record(System.nanoTime() - t0, TimeUnit.NANOSECONDS);
            admission.exit();
        }
    }

    @GetMapping("/api/v1/decisions/{txnId}")
    public ResponseEntity<?> lookup(@PathVariable String txnId) {
        Decision decision = recent.get(txnId);
        return decision == null
                ? ResponseEntity.status(HttpStatus.NOT_FOUND)
                        .body(Map.of("error", "not-found", "txnId", txnId))
                : ResponseEntity.ok(decision);
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
