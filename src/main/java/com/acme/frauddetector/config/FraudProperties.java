package com.acme.frauddetector.config;

import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "fraud")
public record FraudProperties(Topics topics, Rules rules, Demo demo) {

    public record Topics(String transactions, String decisions, int partitions, short replication) {
    }

    public record Rules(String ruleSetVersion,
                        long amountThresholdMinor,
                        int reviewScore,
                        int blockScore,
                        List<String> watchlistAccounts) {
    }

    public record Demo(Source source) {
        public record Source(boolean enabled, int count) {
        }
    }
}
