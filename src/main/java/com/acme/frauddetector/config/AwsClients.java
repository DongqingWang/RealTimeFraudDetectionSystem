package com.acme.frauddetector.config;

import java.net.URI;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.cloudwatchlogs.CloudWatchLogsClient;
import software.amazon.awssdk.services.s3.S3Client;

@Configuration
class AwsClients {

    @Bean
    @ConditionalOnProperty(name = "fraud.logging.cloudwatch.enabled", havingValue = "true")
    CloudWatchLogsClient cloudWatchLogsClient(FraudProperties props) {
        FraudProperties.Logging.Cloudwatch cfg = props.logging().cloudwatch();
        var builder = CloudWatchLogsClient.builder()
                .region(Region.of(cfg.region()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(cfg.accessKey(), cfg.secretKey())));
        if (!cfg.endpoint().isBlank()) {
            builder.endpointOverride(URI.create(cfg.endpoint()));
        }
        return builder.build();
    }

    @Bean
    @ConditionalOnProperty(name = "fraud.audit.enabled", havingValue = "true")
    S3Client s3Client(FraudProperties props) {
        FraudProperties.Audit cfg = props.audit();
        var builder = S3Client.builder()
                .region(Region.of(cfg.region()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(cfg.accessKey(), cfg.secretKey())));
        if (!cfg.endpoint().isBlank()) {
            builder.endpointOverride(URI.create(cfg.endpoint()))
                    // LocalStack (and most S3-compatible stores) need path-style;
                    // virtual-host would resolve bucket.localhost and 404
                    .forcePathStyle(true);
        }
        return builder.build();
    }
}
