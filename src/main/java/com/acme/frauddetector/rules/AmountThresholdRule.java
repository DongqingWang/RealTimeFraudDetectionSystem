package com.acme.frauddetector.rules;

import java.util.Optional;

import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.domain.RuleHit;
import com.acme.frauddetector.domain.Transaction;

@Component
public class AmountThresholdRule implements Rule {

    private static final int SCORE = 60;

    private final FraudProperties props;

    public AmountThresholdRule(FraudProperties props) {
        this.props = props;
    }

    @Override
    public String id() {
        return "R-AMOUNT-01";
    }

    @Override
    public String version() {
        return "1";
    }

    @Override
    public Optional<RuleHit> evaluate(Transaction txn) {
        long threshold = props.rules().amountThresholdMinor();
        if (txn.amountMinor() <= threshold) {
            return Optional.empty();
        }
        return Optional.of(new RuleHit(id(), version(), SCORE,
                "amountMinor=%d exceeds threshold=%d (%s)".formatted(txn.amountMinor(), threshold, txn.currency())));
    }
}
