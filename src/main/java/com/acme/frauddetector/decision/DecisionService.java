package com.acme.frauddetector.decision;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutorService;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.acme.frauddetector.domain.Decision;
import com.acme.frauddetector.domain.Transaction;
import com.acme.frauddetector.rules.RuleEvaluation;
import com.acme.frauddetector.rules.engine.RuleEngineProvider;

@Service
public class DecisionService {

    private static final Logger log = LoggerFactory.getLogger(DecisionService.class);

    private final RuleEngineProvider ruleEngine;
    private final DecisionPublisher publisher;
    private final ExecutorService ruleExecutor;

    public DecisionService(RuleEngineProvider ruleEngine, DecisionPublisher publisher,
                           ExecutorService ruleExecutor) {
        this.ruleEngine = ruleEngine;
        this.publisher = publisher;
        this.ruleExecutor = ruleExecutor;
    }

    public Decision decide(Transaction txn) {
        long startNanos = System.nanoTime();
        RuleEvaluation evaluation = ruleEngine.current().evaluate(txn, ruleExecutor);
        Decision decision = new Decision(
                UUID.randomUUID().toString(),
                txn.txnId(),
                txn.accountId(),
                evaluation.outcome(),
                evaluation.score(),
                evaluation.hits(),
                ruleEngine.current().version(),
                (System.nanoTime() - startNanos) / 1_000_000,
                Instant.now());
        publisher.publish(decision);
        log.info("decision txnId={} outcome={} score={} rules={} executed={} pruned={} latencyMs={}",
                decision.txnId(), decision.outcome(), decision.score(),
                decision.matchedRules().stream().map(h -> h.ruleId() + ":" + h.ruleVersion()).toList(),
                evaluation.executedNodes(), evaluation.prunedNodes(),
                decision.latencyMs());
        return decision;
    }
}
