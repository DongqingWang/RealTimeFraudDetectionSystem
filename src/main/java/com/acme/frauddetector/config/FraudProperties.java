package com.acme.frauddetector.config;

import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "fraud")
public record FraudProperties(Topics topics, Rules rules, Demo demo) {

    public String dlqTopic() {
        return topics.transactions() + ".dlq";
    }

    public record Topics(String transactions, String decisions, String alerts,
                         int partitions, short replication) {
    }

    public record Rules(String configPath,
                        long reloadMs,
                        long latenessMs,
                        String watchlistPath,
                        long watchlistReloadMs,
                        List<String> watchlistAccounts) {
    }

    public record Demo(Source source) {
        public record Source(boolean enabled, int count, long seed) {
        }
    }
}
