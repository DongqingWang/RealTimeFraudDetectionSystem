package com.acme.frauddetector.rules.engine;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.config.FraudProperties.Demo;
import com.acme.frauddetector.config.FraudProperties.Demo.Source;
import com.acme.frauddetector.config.FraudProperties.Rules;
import com.acme.frauddetector.config.FraudProperties.Topics;
import com.acme.frauddetector.domain.Transaction;
import com.acme.frauddetector.rules.Watchlist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NodeTypesTest {

    private static final FraudProperties PROPS = new FraudProperties(
            new Topics("t", "d", "a", 1, (short) 1),
            new Rules("classpath:rules-default.yaml", 30_000, 30_000, "classpath:watchlist-default.csv", 60_000, List.of("acct-watch-1")),
            new Demo(new Source(false, 0, 100_000)), new FraudProperties.Ingest(new FraudProperties.Ingest.Sqs(false, "fraud-transactions", "", "us-east-1", "test", "test")), new FraudProperties.Audit(false, 300000, "fraud-audit", "", "us-east-1", "test", "test"), new FraudProperties.Logging(new FraudProperties.Logging.Cloudwatch(false, 5000, "", "us-east-1", "/fraud/detector", "test", "test")));

    private static Transaction txn(long amount, String account) {
        return new Transaction("t-1", account, amount, "USD", "m", "US", "card", Instant.now(), "tok");
    }

    private static RuleSetSpec.NodeSpec threshold(long value) {
        return new RuleSetSpec.NodeSpec("amount", "threshold", 60, List.of(), false, false,
                Map.of("field", "amountMinor", "op", "gt", "value", value));
    }

    @Test
    void thresholdIsStrictlyGreaterThan() {
        CompiledNode node = new NodeTypes(new Watchlist(PROPS)).compile(threshold(100_000));
        assertThat(node.evaluate(txn(100_000, "a")).hit()).isEmpty();
        assertThat(node.evaluate(txn(100_001, "a")).hit()).isPresent();
    }

    @Test
    void watchlistHitCarriesListVersion() {
        CompiledNode node = new NodeTypes(new Watchlist(PROPS))
                .compile(new RuleSetSpec.NodeSpec("wl", "watchlist", 90, List.of(), false, false, Map.of()));
        assertThat(node.evaluate(txn(10, "acct-watch-1")).hit())
                .get()
                .satisfies(hit -> assertThat(hit.evidence()).contains("wl-1"));
        assertThat(node.evaluate(txn(10, "acct-other")).hit()).isEmpty();
    }

    @Test
    void unknownNodeTypeIsRejected() {
        assertThatThrownBy(() -> new NodeTypes(new Watchlist(PROPS))
                .compile(new RuleSetSpec.NodeSpec("x", "ml-model", 10, List.of(), false, false, Map.of())))
                .isInstanceOf(InvalidRuleConfigException.class)
                .hasMessageContaining("unknown node type");
    }
}
