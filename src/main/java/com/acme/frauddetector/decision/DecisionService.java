package com.acme.frauddetector.decision;

import java.util.UUID;
import java.util.concurrent.ExecutorService;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.acme.frauddetector.domain.Decision;
import com.acme.frauddetector.domain.Outcome;
import com.acme.frauddetector.domain.Transaction;
import com.acme.frauddetector.rules.RuleEvaluation;
import com.acme.frauddetector.rules.engine.RuleEngineProvider;

@Service
public class DecisionService {

    private static final Logger log = LoggerFactory.getLogger(DecisionService.class);

    private final RuleEngineProvider ruleEngine;
    private final DecisionPublisher publisher;
    private final AlertNotifier alertNotifier;
    private final ExecutorService ruleExecutor;

    public DecisionService(RuleEngineProvider ruleEngine, DecisionPublisher publisher,
                           AlertNotifier alertNotifier, ExecutorService ruleExecutor) {
        this.ruleEngine = ruleEngine;
        this.publisher = publisher;
        this.alertNotifier = alertNotifier;
        this.ruleExecutor = ruleExecutor;
    }

    public Decision decide(Transaction txn, long sourceTimestampMs, boolean correction, String correctionOf) {
        long startNanos = System.nanoTime();
        RuleEvaluation evaluation = ruleEngine.current().evaluate(txn, ruleExecutor);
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
        Decision decision = new Decision(
                UUID.randomUUID().toString(),
                txn.txnId(),
                txn.accountId(),
                evaluation.outcome(),
                evaluation.score(),
                evaluation.hits(),
                ruleEngine.current().version(),
                (System.nanoTime() - startNanos) / 1_000_000,
                e2eLatencyMs,
                latencySource,
                correction,
                correctionOf,
                java.time.Instant.ofEpochMilli(nowMs));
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
