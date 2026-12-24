package com.acme.frauddetector.rules;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.DefaultResourceLoader;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.config.FraudProperties.Demo;
import com.acme.frauddetector.config.FraudProperties.Demo.Source;
import com.acme.frauddetector.config.FraudProperties.Rules;
import com.acme.frauddetector.config.FraudProperties.Topics;

import static org.assertj.core.api.Assertions.assertThat;

class WatchlistReloadTest {

    private static WatchlistLoader loader(Path watchlistPath, Watchlist watchlist) {
        FraudProperties props = new FraudProperties(
                new Topics("t", "d", "a", 1, (short) 1),
                new Rules("classpath:rules-default.yaml", 30_000, 30_000,
                        "file:" + watchlistPath, 60_000, List.of()),
                new Demo(new Source(false, 0, 42)), new FraudProperties.Ingest(new FraudProperties.Ingest.Sqs(false, "fraud-transactions", "", "us-east-1", "test", "test")), new FraudProperties.Audit(false, 300000, "fraud-audit", "", "us-east-1", "test", "test"), new FraudProperties.Logging(new FraudProperties.Logging.Cloudwatch(false, 5000, "", "us-east-1", "/fraud/detector", "test", "test")));
        return new WatchlistLoader(new DefaultResourceLoader(), props, watchlist);
    }

    @Test
    void reloadSwapsVersionAndFailureKeepsPrevious(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("watch.csv");
        Files.writeString(file, "acct-a\nacct-b\n");
        Watchlist watchlist = new Watchlist(new FraudProperties(
                new Topics("t", "d", "a", 1, (short) 1),
                new Rules("classpath:rules-default.yaml", 30_000, 30_000,
                        "classpath:watchlist-default.csv", 60_000, List.of("acct-seed")),
                new Demo(new Source(false, 0, 42)), new FraudProperties.Ingest(new FraudProperties.Ingest.Sqs(false, "fraud-transactions", "", "us-east-1", "test", "test")), new FraudProperties.Audit(false, 300000, "fraud-audit", "", "us-east-1", "test", "test"), new FraudProperties.Logging(new FraudProperties.Logging.Cloudwatch(false, 5000, "", "us-east-1", "/fraud/detector", "test", "test"))));
        assertThat(watchlist.version()).isEqualTo("wl-1");

        WatchlistLoader loader = loader(file, watchlist);
        assertThat(loader.refresh()).isTrue();
        assertThat(watchlist.version()).startsWith("wl-").isNotEqualTo("wl-1");
        assertThat(watchlist.contains("acct-a")).isTrue();
        assertThat(watchlist.contains("acct-seed")).isFalse();

        assertThat(loader.refresh()).isFalse();

        Files.writeString(file, "acct-a\nacct-b\nacct-c\n");
        assertThat(loader.refresh()).isTrue();
        assertThat(watchlist.contains("acct-c")).isTrue();

        WatchlistLoader missing = loader(dir.resolve("nope.csv"), watchlist);
        String versionBefore = watchlist.version();
        assertThat(missing.refresh()).isFalse();
        assertThat(watchlist.version()).isEqualTo(versionBefore);
    }
}
