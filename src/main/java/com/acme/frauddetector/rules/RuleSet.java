package com.acme.frauddetector.rules;

import java.util.List;
import java.util.Optional;

import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.domain.Outcome;
import com.acme.frauddetector.domain.RuleHit;
import com.acme.frauddetector.domain.Transaction;

@Component
public class RuleSet {

    private final List<Rule> rules;
    private final FraudProperties props;

    public RuleSet(List<Rule> rules, FraudProperties props) {
        this.rules = List.copyOf(rules);
        this.props = props;
    }

    public RuleEvaluation evaluate(Transaction txn) {
        List<RuleHit> hits = rules.stream()
                .map(rule -> rule.evaluate(txn))
                .flatMap(Optional::stream)
                .toList();
        int score = hits.stream().mapToInt(RuleHit::score).max().orElse(0);
        return new RuleEvaluation(outcomeFor(score), score, hits);
    }

    public String version() {
        return props.rules().ruleSetVersion();
    }

    private Outcome outcomeFor(int score) {
        if (score >= props.rules().blockScore()) {
            return Outcome.BLOCK;
        }
        if (score >= props.rules().reviewScore()) {
            return Outcome.REVIEW;
        }
        return Outcome.APPROVE;
    }
}
