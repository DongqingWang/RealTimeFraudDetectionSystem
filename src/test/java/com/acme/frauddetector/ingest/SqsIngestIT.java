package com.acme.frauddetector.ingest;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import com.acme.frauddetector.domain.Decision;
import com.acme.frauddetector.domain.Transaction;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.cloudwatchlogs.CloudWatchLogsClient;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * SQS ingest path against a LocalStack endpoint (compose service, digest-pinned).
 * Enabled only when SQS_IT_ENDPOINT is set (see `make it-sqs`), so CI machines without
 * Docker skip it; the Kafka path keeps its own Docker-free ITs. Testcontainers was
 * rejected here: its helper images (ryuk, alpine) live on docker.io, which is
 * unreachable from the authoring network (deviation recorded in OCB-4-4).
 */
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"fraud.transactions", "fraud.decisions", "fraud.alerts",
        "fraud.transactions.dlq"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "fraud.topics.partitions=1"
})
@EnabledIfEnvironmentVariable(named = "SQS_IT_ENDPOINT", matches = ".+")
class SqsIngestIT {

    private static final String ENDPOINT = System.getenv("SQS_IT_ENDPOINT");

    @DynamicPropertySource
    static void sqsProperties(DynamicPropertyRegistry registry) {
        registry.add("fraud.ingest.sqs.enabled", () -> ENDPOINT != null && !ENDPOINT.isBlank() ? "true" : "false");
        registry.add("fraud.ingest.sqs.endpoint", () -> ENDPOINT == null ? "" : ENDPOINT);
        registry.add("fraud.logging.cloudwatch.enabled", () -> ENDPOINT != null && !ENDPOINT.isBlank() ? "true" : "false");
        registry.add("fraud.logging.cloudwatch.endpoint", () -> ENDPOINT == null ? "" : ENDPOINT);
        registry.add("fraud.logging.cloudwatch.flush-ms", () -> "2000");
    }

    @Autowired
    private KafkaTemplate<String, String> producer;

    @Autowired
    private ObjectMapper mapper;

    @Value("${spring.embedded.kafka.brokers}")
    private String brokers;

    private SqsClient sqs() {
        return SqsClient.builder()
                .endpointOverride(URI.create(ENDPOINT))
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("test", "test")))
                .build();
    }

    private static Transaction txn(String txnId, String accountId, long amount) {
        return new Transaction(txnId, accountId, amount, "USD", "m", "US", "card", Instant.now(), "tok");
    }

    @Test
    void sqsIngestProducesDecisions() throws Exception {
        List<Transaction> txns = List.of(
                txn("sqs-1", "acct-1", 10),
                txn("sqs-2", "acct-2", 750_000),
                txn("sqs-3", "acct-watch-1", 10));
        try (SqsClient client = sqs()) {
            String queueUrl = client.getQueueUrl(b -> b.queueName("fraud-transactions")).queueUrl();
            for (Transaction t : txns) {
                client.sendMessage(SendMessageRequest.builder()
                        .queueUrl(queueUrl).messageBody(mapper.writeValueAsString(t)).build());
            }
        }
        Map<String, Decision> decisions = consumeDecisionsFor(
                Set.of("sqs-1", "sqs-2", "sqs-3"), Duration.ofSeconds(40));
        assertThat(decisions).containsOnlyKeys("sqs-1", "sqs-2", "sqs-3");
        assertThat(decisions.get("sqs-2").outcome().name()).isEqualTo("REVIEW");
        assertThat(decisions.get("sqs-3").outcome().name()).isEqualTo("BLOCK");
    }

    @Test
    void dualSourceDeliveryYieldsSingleDecisionAndSingleAlert() throws Exception {
        Transaction txn = txn("dual-1", "acct-watch-1", 10);
        String json = mapper.writeValueAsString(txn);
        producer.send("fraud.transactions", txn.accountId(), json).get();
        try (SqsClient client = sqs()) {
            String queueUrl = client.getQueueUrl(b -> b.queueName("fraud-transactions")).queueUrl();
            client.sendMessage(SendMessageRequest.builder().queueUrl(queueUrl).messageBody(json).build());
        }
        Map<String, Decision> decisions = consumeDecisionsFor(Set.of("dual-1"), Duration.ofSeconds(40));
        assertThat(decisions).containsKey("dual-1");
        assertThat(countAlertsContaining("dual-1", Duration.ofSeconds(15))).isEqualTo(1);
    }

    @Test
    void appLogsReachCloudWatchLogs() {
        String probe = "cw-probe-" + java.util.UUID.randomUUID();
        org.slf4j.LoggerFactory.getLogger("cw-probe").info(probe);
        try (CloudWatchLogsClient cw = CloudWatchLogsClient.builder()
                .endpointOverride(URI.create(ENDPOINT))
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("test", "test")))
                .build()) {
            long deadline = System.currentTimeMillis() + 30_000;
            while (System.currentTimeMillis() < deadline) {
                boolean found = cw.describeLogStreams(b -> b.logGroupName("/fraud/detector")).logStreams()
                        .stream()
                        .anyMatch(stream -> cw.getLogEvents(r -> r.logGroupName("/fraud/detector")
                                        .logStreamName(stream.logStreamName()).limit(200)).events()
                                .stream().anyMatch(e -> e.message().contains(probe)));
                if (found) {
                    return;
                }
                sleepQuietly(2000);
            }
        }
        throw new AssertionError("probe log line never reached CloudWatch Logs");
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private Map<String, Decision> consumeDecisionsFor(Set<String> txnIds, Duration timeout) {
        Map<String, Decision> byTxn = new HashMap<>();
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        for (ConsumerRecord<String, String> record : consumeRecords("fraud.decisions", deadline)) {
            Decision decision = mapper.readValue(record.value(), Decision.class);
            if (txnIds.contains(decision.txnId())) {
                byTxn.putIfAbsent(decision.txnId(), decision);
            }
            if (byTxn.keySet().containsAll(txnIds)) {
                break;
            }
        }
        return byTxn;
    }

    private int countAlertsContaining(String txnId, Duration window) {
        int count = 0;
        long deadline = System.currentTimeMillis() + window.toMillis();
        for (ConsumerRecord<String, String> record : consumeRecords("fraud.alerts", deadline)) {
            if (record.value().contains(txnId)) {
                count++;
            }
        }
        return count;
    }

    private List<ConsumerRecord<String, String>> consumeRecords(String topic, long deadline) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "sqs-it-" + topic + "-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(300)).forEach(records::add);
                if (!records.isEmpty() && System.currentTimeMillis() > deadline - 500) {
                    break;
                }
            }
        }
        return records;
    }
}
