package com.acme.frauddetector.config;

import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "fraud")
public record FraudProperties(Topics topics, Rules rules, Demo demo, Ingest ingest, Audit audit,
                              Logging logging) {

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

    public record Ingest(Sqs sqs) {
        public record Sqs(boolean enabled, String queueName, String endpoint, String region,
                          String accessKey, String secretKey) {
        }
    }

    public record Audit(boolean enabled, long intervalMs, String bucket, String endpoint,
                        String region, String accessKey, String secretKey) {
    }

    public record Logging(Cloudwatch cloudwatch) {
        public record Cloudwatch(boolean enabled, long flushMs, String endpoint, String region,
                                 String group, String accessKey, String secretKey) {
        }
    }
}
