package com.acme.frauddetector.rules;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.config.FraudProperties.Demo;
import com.acme.frauddetector.config.FraudProperties.Demo.Source;
import com.acme.frauddetector.config.FraudProperties.Rules;
import com.acme.frauddetector.config.FraudProperties.Topics;
import com.acme.frauddetector.domain.Outcome;
import com.acme.frauddetector.domain.Transaction;

import static org.assertj.core.api.Assertions.assertThat;

class RuleSetTest {

    private static final long THRESHOLD = 100_000L;

    private final FraudProperties props = new FraudProperties(
            new Topics("fraud.transactions", "fraud.decisions", 1, (short) 1),
            new Rules("rs-test", THRESHOLD, 40, 80, List.of("acct-watch-1")),
            new Demo(new Source(false, 0)));

    private final RuleSet ruleSet = new RuleSet(
            List.of(new AmountThresholdRule(props), new WatchlistRule(new Watchlist(props))), props);

    private static Transaction txn(long amountMinor, String accountId) {
        return new Transaction("txn-" + accountId + "-" + amountMinor, accountId, amountMinor,
                "USD", "merchant-1", "US", "card", Instant.now(), "tok_1");
    }

    @ParameterizedTest
    @CsvSource({
            "99999,  acct-001, APPROVE",
            "100000, acct-001, APPROVE",
            "100001, acct-001, REVIEW",
            "10,     acct-watch-1, BLOCK",
            "500000, acct-watch-1, BLOCK"
    })
    void outcomeFollowsScoreBands(long amountMinor, String accountId, Outcome expected) {
        assertThat(ruleSet.evaluate(txn(amountMinor, accountId)).outcome()).isEqualTo(expected);
    }

    @Test
    void thresholdIsStrictlyGreaterThan() {
        assertThat(ruleSet.evaluate(txn(THRESHOLD, "acct-001")).hits()).isEmpty();
        assertThat(ruleSet.evaluate(txn(THRESHOLD + 1, "acct-001")).hits())
                .singleElement()
                .satisfies(hit -> assertThat(hit.ruleId()).isEqualTo("R-AMOUNT-01"));
    }

    @Test
    void watchlistHitCarriesListVersionAsEvidence() {
        var evaluation = ruleSet.evaluate(txn(10, "acct-watch-1"));
        assertThat(evaluation.hits())
                .singleElement()
                .satisfies(hit -> {
                    assertThat(hit.ruleId()).isEqualTo("R-WATCHLIST-01");
                    assertThat(hit.evidence()).contains("wl-1");
                });
        assertThat(evaluation.score()).isEqualTo(90);
    }
}
