package com.acme.frauddetector.health;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;

/**
 * Readiness = "this instance can be trusted with traffic right now":
 * broker reachable via AdminClient, consumer group STABLE with members, lag within
 * budget, and (when consumer metrics are bound) a fresh last-poll. A partitioned or
 * stuck consumer reports lag 0 trivially, so group state + poll freshness are the
 * guards. Liveness deliberately stays free of all of this — killing a lagging pod
 * removes a consumer and worsens everyone's lag.
 */
@Component("fraudLagReadiness")
public class LagReadinessIndicator implements HealthIndicator {

    private static final Logger log = LoggerFactory.getLogger(LagReadinessIndicator.class);
    private static final String LAST_POLL_GAUGE = "kafka.consumer.last.poll.seconds.ago";

    private final String groupId;
    private final long maxLag;
    private final long maxIdleSeconds;
    private final boolean kafkaIngestEnabled;
    private final AdminClient admin;
    private final ObjectProvider<MeterRegistry> meterRegistry;

    public LagReadinessIndicator(@Value("${spring.kafka.consumer.group-id}") String groupId,
                                 @Value("${fraud.health.max-lag:10000}") long maxLag,
                                 @Value("${fraud.health.max-idle-seconds:120}") long maxIdleSeconds,
                                 @Value("${fraud.ingest.kafka.enabled:true}") boolean kafkaIngestEnabled,
                                 @Value("${spring.kafka.bootstrap-servers}") String bootstrap,
                                 ObjectProvider<MeterRegistry> meterRegistry) {
        this.groupId = groupId;
        this.maxLag = maxLag;
        this.maxIdleSeconds = maxIdleSeconds;
        this.kafkaIngestEnabled = kafkaIngestEnabled;
        this.meterRegistry = meterRegistry;
        MeterRegistry registry = meterRegistry.getIfAvailable();
        if (registry != null) {
            io.micrometer.core.instrument.Gauge.builder("fraud_consumer_lag", this,
                            indicator -> (double) Math.max(0, indicator.currentLag()))
                    .description("consumer group lag; unreachable broker reports 0 here, readiness carries the detail")
                    .register(registry);
        }
        Properties adminProps = new Properties();
        adminProps.put("bootstrap.servers", bootstrap);
        adminProps.put("request.timeout.ms", "3000");
        adminProps.put("default.api.timeout.ms", "3000");
        this.admin = AdminClient.create(adminProps);
    }

    @Override
    public Health health() {
        if (!kafkaIngestEnabled) {
            // decision-api role: stream backlog must NOT pull sync-API pods out of the
            // Service — that would take the API down exactly when load peaks
            return Health.up().withDetail("reason", "kafka-listener-disabled").build();
        }
        long lag = currentLag();
        if (lag < 0) {
            return Health.down().withDetail("reason", "broker-unreachable").build();
        }
        if (lag > maxLag) {
            return Health.down().withDetail("reason", "lag")
                    .withDetail("lag", lag).withDetail("maxLag", maxLag).build();
        }
        Double stalePoll = lastPollSecondsAgo();
        if (stalePoll != null && stalePoll > maxIdleSeconds) {
            return Health.down()
                    .withDetail("reason", "poll-stale")
                    .withDetail("lastPollSecondsAgo", stalePoll).build();
        }
        return Health.up().withDetail("lag", lag).withDetail("group", groupId).build();
    }

    /** @return current consumer-group lag, or -1 when the broker/group is unreachable */
    public long currentLag() {
        try {
            ConsumerGroupDescription group = admin.describeConsumerGroups(List.of(groupId))
                    .describedGroups().get(groupId).get();
            if (group.state() != ConsumerGroupState.STABLE || group.members().isEmpty()) {
                return -1;
            }
            Map<TopicPartition, OffsetAndMetadata> committed = admin
                    .listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();
            if (committed.isEmpty()) {
                return 0;
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> end = admin.listOffsets(
                    committed.keySet().stream()
                            .collect(Collectors.toMap(tp -> tp, tp -> (OffsetSpec) OffsetSpec.latest())))
                    .all().get();
            long lag = 0;
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
                lag += Math.max(0, end.get(entry.getKey()).offset() - entry.getValue().offset());
            }
            return lag;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return -1;
        } catch (ExecutionException | RuntimeException e) {
            return -1;
        }
    }

    private Double lastPollSecondsAgo() {
        MeterRegistry registry = meterRegistry.getIfAvailable();
        if (registry == null) {
            return null;
        }
        return registry.find(LAST_POLL_GAUGE).gauges().stream()
                .mapToDouble(Gauge::value)
                .max()
                .stream().boxed().findFirst().orElse(null);
    }

    @PreDestroy
    void close() {
        admin.close(Duration.ofSeconds(2));
    }
}
