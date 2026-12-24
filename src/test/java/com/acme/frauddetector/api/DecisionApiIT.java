package com.acme.frauddetector.api;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;

import com.acme.frauddetector.domain.Decision;
import com.acme.frauddetector.domain.Transaction;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Sync facade contract: inline decision + unchanged audit chain, idempotent replay,
 * cross-transport dedup, boundary validation, and admission shedding. Runs against
 * one pod (the test context), which is exactly the scope of the in-process dedup.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(partitions = 1, topics = {"fraud.transactions", "fraud.decisions", "fraud.alerts",
        "fraud.transactions.dlq"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "fraud.topics.partitions=1",
        "fraud.api.max-concurrent=3",
        "fraud.api.acquire-timeout-ms=10"
})
class DecisionApiIT {

    @LocalServerPort
    private int port;

    @Autowired
    private ObjectMapper mapper;

    @Autowired
    private KafkaTemplate<String, String> producer;

    @Autowired
    private ApiAdmission admission;

    @Value("${spring.embedded.kafka.brokers}")
    private String brokers;

    private final HttpClient http = HttpClient.newHttpClient();

    private HttpResponse<String> post(String body) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/decisions"))
                        .header("content-type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(Transaction txn) throws Exception {
        return post(mapper.writeValueAsString(txn));
    }

    private static Transaction txn(String txnId, String accountId, long amountMinor) {
        return new Transaction(txnId, accountId, amountMinor, "USD", "m-1", "US",
                "card", Instant.now(), "tok-" + txnId);
    }

    /** every decision on the topic matching txnId, collected for the given budget */
    private List<Map<?, ?>> decisionsFor(String txnId, Duration budget) throws Exception {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "api-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        List<Map<?, ?>> out = new ArrayList<>();
        long deadline = System.nanoTime() + budget.toNanos();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("fraud.decisions"));
            while (System.nanoTime() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    Map<?, ?> decision = mapper.readValue(record.value(), Map.class);
                    if (txnId.equals(decision.get("txnId"))) {
                        out.add(decision);
                    }
                }
            }
        }
        return out;
    }

    @Test
    void postReturnsDecisionInlineAndOnTheAuditChain() throws Exception {
        String txnId = "api-it-" + UUID.randomUUID();
        HttpResponse<String> response = post(txn(txnId, "acct-api-1", 750_000));

        assertThat(response.statusCode()).isEqualTo(200);
        Decision decision = mapper.readValue(response.body(), Decision.class);
        assertThat(decision.txnId()).isEqualTo(txnId);
        assertThat(decision.outcome().name()).isEqualTo("REVIEW");
        assertThat(decision.matchedRules()).isNotEmpty();
        assertThat(response.headers().firstValue("X-Decision-Id")).contains(decision.decisionId());

        List<Map<?, ?>> published = decisionsFor(txnId, Duration.ofSeconds(10));
        assertThat(published).hasSize(1);
        assertThat(published.get(0).get("decisionId")).isEqualTo(decision.decisionId());
    }

    @Test
    void replayIsIdempotentAndPublishesExactlyOnce() throws Exception {
        String txnId = "api-replay-" + UUID.randomUUID();
        HttpResponse<String> first = post(txn(txnId, "acct-api-2", 2_500));
        HttpResponse<String> second = post(txn(txnId, "acct-api-2", 2_500));

        assertThat(first.statusCode()).isEqualTo(200);
        assertThat(second.statusCode()).isEqualTo(200);
        Decision original = mapper.readValue(first.body(), Decision.class);
        Decision replay = mapper.readValue(second.body(), Decision.class);
        assertThat(replay.decisionId()).isEqualTo(original.decisionId());
        assertThat(second.headers().firstValue("X-Dedup-Replay")).contains("true");
        assertThat(first.headers().firstValue("X-Dedup-Replay")).isEmpty();

        assertThat(decisionsFor(txnId, Duration.ofSeconds(8))).hasSize(1);
    }

    @Test
    void sameTxnIdOverHttpAndKafkaYieldsExactlyOneDecision() throws Exception {
        String txnId = "api-dual-" + UUID.randomUUID();
        Transaction txn = txn(txnId, "acct-api-3", 750_000);

        assertThat(post(txn).statusCode()).isEqualTo(200);
        // the listener must suppress the Kafka copy via the shared dedup gate
        producer.send("fraud.transactions", txn.accountId(), mapper.writeValueAsString(txn)).get();

        assertThat(decisionsFor(txnId, Duration.ofSeconds(10))).hasSize(1);
    }

    @Test
    void malformedAndIncompleteRequestsAreRejectedAt400() throws Exception {
        assertThat(post("{not json").statusCode()).isEqualTo(400);
        assertThat(post("{\"amountMinor\":5}").statusCode()).isEqualTo(400);
        assertThat(post("{\"txnId\":\"x\"}").statusCode()).isEqualTo(400);
    }

    @Test
    void saturatedAdmissionShedsWith503AndRetryAfter() throws Exception {
        List<Boolean> drained = new ArrayList<>();
        try {
            for (int i = 0; i < 3; i++) {
                drained.add(admission.tryEnter());
            }
            assertThat(drained).containsOnly(true);

            HttpResponse<String> shed = post(txn("api-shed-" + UUID.randomUUID(), "acct-api-4", 100));
            assertThat(shed.statusCode()).isEqualTo(503);
            assertThat(shed.headers().firstValue("Retry-After")).contains("1");
        } finally {
            drained.forEach(ok -> {
                if (ok) {
                    admission.exit();
                }
            });
        }

        assertThat(post(txn("api-after-shed-" + UUID.randomUUID(), "acct-api-4", 100)).statusCode())
                .isEqualTo(200);
    }

    @Test
    void getLookupServesTheReplayWindow() throws Exception {
        String txnId = "api-get-" + UUID.randomUUID();
        Decision decision = mapper.readValue(post(txn(txnId, "acct-api-5", 1_000)).body(), Decision.class);

        HttpResponse<String> found = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/decisions/" + txnId))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(found.statusCode()).isEqualTo(200);
        assertThat(mapper.readValue(found.body(), Decision.class).decisionId())
                .isEqualTo(decision.decisionId());

        HttpResponse<String> missing = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/decisions/nope-" + UUID.randomUUID()))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(missing.statusCode()).isEqualTo(404);
    }
}
