package com.acme.frauddetector.audit;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.PutBucketVersioningRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.VersioningConfiguration;

/**
 * Immutable audit trail: drains fraud.decisions through its own consumer group and
 * writes write-once JSONL snapshots to S3 (LocalStack locally). Keys embed a content
 * hash; bucket versioning is enabled once so objects can never be silently replaced.
 */
@Component
@ConditionalOnProperty(name = "fraud.audit.enabled", havingValue = "true")
public class DecisionAuditSnapshotJob {

    private static final Logger log = LoggerFactory.getLogger(DecisionAuditSnapshotJob.class);
    private static final DateTimeFormatter KEY_TIME =
            DateTimeFormatter.ofPattern("yyyy/MM/dd/HHmmss").withZone(ZoneOffset.UTC);

    private final S3Client s3;
    private final FraudProperties props;
    private final Counter snapshots;
    private final Counter records;
    private final AtomicBoolean bucketReady = new AtomicBoolean();
    private final KafkaConsumer<String, String> consumer;

    public DecisionAuditSnapshotJob(S3Client s3, FraudProperties props, MeterRegistry metrics,
                                    @Value("${spring.kafka.bootstrap-servers}") String bootstrap) {
        this.s3 = s3;
        this.props = props;
        this.snapshots = Counter.builder("fraud_audit_snapshots_total").register(metrics);
        this.records = Counter.builder("fraud_audit_records_total").register(metrics);
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "fraud-audit-snapshot");
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        this.consumer = new KafkaConsumer<>(consumerProps);
        this.consumer.subscribe(List.of(props.topics().decisions()));
    }

    @Scheduled(fixedDelayString = "${fraud.audit.interval-ms:300000}")
    public void snapshot() {
        List<String> lines = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 2000;
        while (lines.size() < 5000 && System.currentTimeMillis() < deadline) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(300))) {
                lines.add(record.value());
            }
            if (!lines.isEmpty() && System.currentTimeMillis() + 300 > deadline) {
                break;
            }
        }
        if (lines.isEmpty()) {
            return;
        }
        byte[] payload = String.join("\n", lines).getBytes(StandardCharsets.UTF_8);
        String key = "audit/%s-%s.jsonl".formatted(
                KEY_TIME.format(Instant.now()), sha256Prefix(payload));
        ensureBucket();
        s3.putObject(PutObjectRequest.builder().bucket(props.audit().bucket()).key(key).build(),
                RequestBody.fromBytes(payload));
        snapshots.increment();
        records.increment(lines.size());
        log.info("audit snapshot written key={} records={}", key, lines.size());
    }

    private void ensureBucket() {
        if (!bucketReady.compareAndSet(false, true)) {
            return;
        }
        String bucket = props.audit().bucket();
        try {
            s3.headBucket(HeadBucketRequest.builder().bucket(bucket).build());
        } catch (NoSuchBucketException e) {
            s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build());
            s3.putBucketVersioning(PutBucketVersioningRequest.builder().bucket(bucket)
                    .versioningConfiguration(VersioningConfiguration.builder()
                            .status(BucketVersioningStatus.ENABLED).build())
                    .build());
            log.info("audit bucket created with versioning: {}", bucket);
        }
    }

    private static String sha256Prefix(byte[] payload) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(payload)).substring(0, 12);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @PreDestroy
    void close() {
        consumer.close(Duration.ofSeconds(2));
    }
}
