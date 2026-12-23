package com.acme.frauddetector.decision;

import java.time.Instant;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.acme.frauddetector.domain.Decision;
import com.acme.frauddetector.domain.Transaction;
import com.acme.frauddetector.rules.RuleEvaluation;
import com.acme.frauddetector.rules.RuleSet;

@Service
public class DecisionService {

    private static final Logger log = LoggerFactory.getLogger(DecisionService.class);

    private final RuleSet ruleSet;
    private final DecisionPublisher publisher;

    public DecisionService(RuleSet ruleSet, DecisionPublisher publisher) {
        this.ruleSet = ruleSet;
        this.publisher = publisher;
    }

    public Decision decide(Transaction txn) {
        long startNanos = System.nanoTime();
        RuleEvaluation evaluation = ruleSet.evaluate(txn);
        Decision decision = new Decision(
                UUID.randomUUID().toString(),
                txn.txnId(),
                txn.accountId(),
                evaluation.outcome(),
                evaluation.score(),
                evaluation.hits(),
                ruleSet.version(),
                (System.nanoTime() - startNanos) / 1_000_000,
                Instant.now());
        publisher.publish(decision);
        log.info("decision txnId={} outcome={} score={} rules={} latencyMs={}",
                decision.txnId(), decision.outcome(), decision.score(),
                decision.matchedRules().stream().map(h -> h.ruleId() + ":" + h.ruleVersion()).toList(),
                decision.latencyMs());
        return decision;
    }
}
