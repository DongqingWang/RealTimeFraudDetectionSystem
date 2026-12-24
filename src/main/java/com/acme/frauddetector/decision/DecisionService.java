package com.acme.frauddetector.decision;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.acme.frauddetector.domain.Decision;
import com.acme.frauddetector.domain.Outcome;
import com.acme.frauddetector.domain.RuleHit;
import com.acme.frauddetector.domain.Transaction;
import com.acme.frauddetector.rules.RuleEvaluation;
import com.acme.frauddetector.rules.engine.RuleEngineProvider;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

@Service
public class DecisionService {

    private static final Logger log = LoggerFactory.getLogger(DecisionService.class);

    private final RuleEngineProvider ruleEngine;
    private final DecisionPublisher publisher;
    private final AlertNotifier alertNotifier;
    private final ExecutorService ruleExecutor;
    private final MeterRegistry metrics;
    private final Timer e2eLatency;
    private final Timer rulesStage;

    public DecisionService(RuleEngineProvider ruleEngine, DecisionPublisher publisher,
                           AlertNotifier alertNotifier, ExecutorService ruleExecutor,
                           MeterRegistry metrics) {
        this.ruleEngine = ruleEngine;
        this.publisher = publisher;
        this.alertNotifier = alertNotifier;
        this.ruleExecutor = ruleExecutor;
        this.metrics = metrics;
        this.e2eLatency = Timer.builder("fraud_e2e_latency")
                .description("producer timestamp to decision published")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(metrics);
        this.rulesStage = Timer.builder("fraud_pipeline_seconds")
                .tag("stage", "rules")
                .register(metrics);
    }

    public Decision decide(Transaction txn, long sourceTimestampMs, boolean correction, String correctionOf) {
        long rulesStart = System.nanoTime();
        RuleEvaluation evaluation = ruleEngine.current().evaluate(txn, ruleExecutor);
        long rulesNanos = System.nanoTime() - rulesStart;
        rulesStage.record(rulesNanos, TimeUnit.NANOSECONDS);
        for (RuleHit hit : evaluation.hits()) {
            Counter.builder("fraud_rule_hits_total")
                    .tag("rule", hit.ruleId())
                    .tag("version", hit.ruleVersion())
                    .tag("shadow", String.valueOf(hit.shadow()))
                    .register(metrics)
                    .increment();
        }
        long nowMs = System.currentTimeMillis();
        long e2eLatencyMs;
        String latencySource;
        if (sourceTimestampMs > 0) {
            e2eLatencyMs = Math.max(0, nowMs - sourceTimestampMs);
            latencySource = "record";
        } else {
            e2eLatencyMs = 0;
            latencySource = "ingest";
        }
        e2eLatency.record(e2eLatencyMs, TimeUnit.MILLISECONDS);
        Decision decision = new Decision(
                UUID.randomUUID().toString(),
                txn.txnId(),
                txn.accountId(),
                evaluation.outcome(),
                evaluation.score(),
                evaluation.hits(),
                ruleEngine.current().version(),
                rulesNanos / 1_000_000,
                e2eLatencyMs,
                latencySource,
                correction,
                correctionOf,
                Instant.ofEpochMilli(nowMs));
        publisher.publish(decision);
        if (decision.outcome() != Outcome.APPROVE) {
            alertNotifier.alert(decision);
        }
        log.info("decision txnId={} outcome={} score={} rules={} executed={} pruned={} correction={} latencyMs={} e2eLatencyMs={}",
                decision.txnId(), decision.outcome(), decision.score(),
                decision.matchedRules().stream().map(h -> h.ruleId() + ":" + h.ruleVersion()).toList(),
                evaluation.executedNodes(), evaluation.prunedNodes(), decision.correction(),
                decision.latencyMs(), decision.e2eLatencyMs());
        return decision;
    }
}
