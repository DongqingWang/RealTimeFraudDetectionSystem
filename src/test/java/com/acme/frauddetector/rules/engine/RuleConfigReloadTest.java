package com.acme.frauddetector.rules.engine;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.DefaultResourceLoader;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.config.FraudProperties.Demo;
import com.acme.frauddetector.config.FraudProperties.Demo.Source;
import com.acme.frauddetector.config.FraudProperties.Rules;
import com.acme.frauddetector.config.FraudProperties.Topics;
import com.acme.frauddetector.domain.Outcome;
import com.acme.frauddetector.domain.Transaction;
import com.acme.frauddetector.rules.Watchlist;

import static org.assertj.core.api.Assertions.assertThat;

class RuleConfigReloadTest {

    private static final String V1 = """
            ruleSetVersion: rs-a
            policy: { reviewScore: 40, blockScore: 80, combine: max }
            nodes:
              - { id: amount, type: threshold, score: 60, params: { field: amountMinor, op: gt, value: 100 } }
            """;

    private static final String V2 = """
            ruleSetVersion: rs-b
            policy: { reviewScore: 40, blockScore: 80, combine: max }
            nodes:
              - { id: amount, type: threshold, score: 60, params: { field: amountMinor, op: gt, value: 200 } }
            """;

    private static Transaction txn(long amount) {
        return new Transaction("t-1", "acct-1", amount, "USD", "m", "US", "card", Instant.now(), "tok");
    }

    private static RuleEngineProvider provider(Path configPath) {
        FraudProperties props = new FraudProperties(
                new Topics("t", "d", "a", 1, (short) 1),
                new Rules("file:" + configPath, 30_000, 30_000, "classpath:watchlist-default.csv", 60_000, List.of()),
                new Demo(new Source(false, 0, 100_000)), new FraudProperties.Ingest(new FraudProperties.Ingest.Sqs(false, "fraud-transactions", "", "us-east-1", "test", "test")), new FraudProperties.Audit(false, 300000, "fraud-audit", "", "us-east-1", "test", "test"), new FraudProperties.Logging(new FraudProperties.Logging.Cloudwatch(false, 5000, "", "us-east-1", "/fraud/detector", "test", "test")));
        RuleConfigSource source = new RuleConfigSource(new DefaultResourceLoader(), props);
        return new RuleEngineProvider(source, new NodeTypes(new Watchlist(props)), null);
    }

    @Test
    void configChangeTakesEffectWithoutRestartAndBadConfigKeepsPrevious(@TempDir Path dir) throws Exception {
        Path config = dir.resolve("rules.yaml");
        Files.writeString(config, V1);
        RuleEngineProvider provider = provider(config);
        assertThat(provider.current().version()).isEqualTo("rs-a");
        assertThat(provider.current().evaluate(txn(150), Runnable::run).outcome()).isEqualTo(Outcome.REVIEW);

        Files.writeString(config, V2);
        Thread.sleep(50);
        provider.refresh();
        assertThat(provider.current().version()).isEqualTo("rs-b");
        assertThat(provider.current().evaluate(txn(150), Runnable::run).outcome()).isEqualTo(Outcome.APPROVE);

        Files.writeString(config, "nodes: [");
        Thread.sleep(50);
        provider.refresh();
        assertThat(provider.current().version()).isEqualTo("rs-b");
        assertThat(provider.current().evaluate(txn(250), Runnable::run).outcome()).isEqualTo(Outcome.REVIEW);
    }
}
