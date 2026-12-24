package com.acme.frauddetector;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
import org.springframework.test.context.TestPropertySource;

import com.acme.frauddetector.domain.Decision;
import com.acme.frauddetector.domain.Outcome;
import com.acme.frauddetector.domain.Transaction;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"fraud.transactions", "fraud.decisions"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "fraud.topics.partitions=1"
})
class FraudDetectionFlowIT {

    @Autowired
    private KafkaTemplate<String, String> producer;

    @Autowired
    private ObjectMapper mapper;

    @Value("${fraud.topics.transactions}")
    private String transactionsTopic;

    @Value("${fraud.topics.decisions}")
    private String decisionsTopic;

    @Value("${spring.embedded.kafka.brokers}")
    private String brokers;

    @Test
    void everyTransactionReceivesExactlyOneDecisionWithExpectedOutcome() throws Exception {
        List<Transaction> txns = List.of(
                txn("it-1", "acct-001", 2_500),
                txn("it-2", "acct-002", 750_000),
                txn("it-3", "acct-watch-1", 1_000),
                txn("it-4", "acct-003", 99_999));
        for (Transaction t : txns) {
            producer.send(transactionsTopic, t.accountId(), mapper.writeValueAsString(t)).get();
        }

        Map<String, Decision> decisions = consumeDecisions(txns.size(), Duration.ofSeconds(30));

        assertThat(decisions).containsOnlyKeys("it-1", "it-2", "it-3", "it-4");
        assertThat(decisions.get("it-1").outcome()).isEqualTo(Outcome.APPROVE);
        assertThat(decisions.get("it-2").outcome()).isEqualTo(Outcome.REVIEW);
        assertThat(decisions.get("it-3").outcome()).isEqualTo(Outcome.BLOCK);
        assertThat(decisions.get("it-4").outcome()).isEqualTo(Outcome.APPROVE);
        assertThat(decisions.get("it-2").matchedRules()).isNotEmpty();
        assertThat(decisions.get("it-3").matchedRules()).isNotEmpty();
        assertThat(decisions.get("it-1").matchedRules()).isEmpty();
        assertThat(decisions.values())
                .allSatisfy(d -> assertThat(d.ruleSetVersion()).isEqualTo("rs-1"));
        assertThat(decisions.values())
                .allSatisfy(d -> {
                    assertThat(d.e2eLatencyMs()).isGreaterThanOrEqualTo(0);
                    assertThat(d.latencySource()).isEqualTo("record");
                });
    }

    private Map<String, Decision> consumeDecisions(int expected, Duration timeout) throws Exception {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                ConsumerConfig.GROUP_ID_CONFIG, "it-verifier",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        Map<String, Decision> received = new HashMap<>();
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of(decisionsTopic));
            while (received.size() < expected && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(300))) {
                    Decision decision = mapper.readValue(record.value(), Decision.class);
                    received.put(decision.txnId(), decision);
                }
            }
        }
        return received;
    }

    private static Transaction txn(String txnId, String accountId, long amountMinor) {
        return new Transaction(txnId, accountId, amountMinor, "USD", "merchant-1", "US",
                "card", Instant.now(), "tok_" + txnId);
    }
}
