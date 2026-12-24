package com.acme.frauddetector.ingest;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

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
import com.acme.frauddetector.domain.Transaction;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"fraud.transactions", "fraud.decisions", "fraud.alerts",
        "fraud.transactions.dlq"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "fraud.topics.partitions=1"
})
class MessageSemanticsIT {

    @Autowired
    private KafkaTemplate<String, String> producer;

    @Autowired
    private ObjectMapper mapper;

    @Value("${spring.embedded.kafka.brokers}")
    private String brokers;

    private static Transaction txn(String txnId, String accountId, long amount, Instant occurredAt) {
        return new Transaction(txnId, accountId, amount, "USD", "m", "US", "card", occurredAt, "tok");
    }

    private String json(Transaction t) {
        return mapper.writeValueAsString(t);
    }

    @Test
    void duplicatesPoisonAndLateEventsBehavePerContract() throws Exception {
        Instant now = Instant.now();
        Transaction a = txn("ms-a", "acct-1", 10, now);
        Transaction b = txn("ms-b", "acct-2", 20, now);
        Transaction c = txn("ms-c", "acct-1", 30, now.minusSeconds(600));
        Transaction d = txn("ms-d", "acct-watch-1", 40, now);

        producer.send("fraud.transactions", a.accountId(), json(a)).get();
        producer.send("fraud.transactions", a.accountId(), json(a)).get();          // duplicate
        producer.send("fraud.transactions", "acct-x", "{\"txnId\":\"ms-poison\"").get();  // poison
        producer.send("fraud.transactions", b.accountId(), json(b)).get();          // proves partition alive
        producer.send("fraud.transactions", c.accountId(), json(c)).get();          // late
        producer.send("fraud.transactions", d.accountId(), json(d)).get();          // watchlisted → alert

        Map<String, List<Decision>> decisions = consumeDecisions(4, Duration.ofSeconds(30));
        assertThat(decisions.keySet()).containsExactlyInAnyOrder("ms-a", "ms-b", "ms-c", "ms-d");
        assertThat(decisions.values()).allSatisfy(list -> assertThat(list).hasSize(1));

        Decision first = decisions.get("ms-a").get(0);
        assertThat(first.correction()).isFalse();
        Decision correction = decisions.get("ms-c").get(0);
        assertThat(correction.correction()).isTrue();
        assertThat(correction.correctionOf()).isEqualTo(first.decisionId());
        assertThat(decisions.values())
                .flatExtracting(list -> list)
                .allSatisfy(dec -> assertThat(dec.e2eLatencyMs()).isGreaterThanOrEqualTo(0));

        List<String> alerts = consumeRaw("fraud.alerts", 1, Duration.ofSeconds(15));
        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0)).contains("ms-d");

        List<ConsumerRecord<String, String>> dlq = consumeRecords("fraud.transactions.dlq", 1,
                Duration.ofSeconds(15));
        assertThat(dlq).hasSize(1);
        assertThat(dlq.get(0).headers()).anySatisfy(header ->
                assertThat(header.key()).contains("original-topic"));
    }

    private Map<String, List<Decision>> consumeDecisions(int uniqueExpected, Duration timeout) {
        Map<String, List<Decision>> byTxn = new HashMap<>();
        for (ConsumerRecord<String, String> record : consumeRecords("fraud.decisions", uniqueExpected, timeout)) {
            Decision decision = mapper.readValue(record.value(), Decision.class);
            byTxn.computeIfAbsent(decision.txnId(), k -> new ArrayList<>()).add(decision);
        }
        return byTxn;
    }

    private List<String> consumeRaw(String topic, int expected, Duration timeout) {
        return consumeRecords(topic, expected, timeout).stream().map(ConsumerRecord::value).toList();
    }

    private List<ConsumerRecord<String, String>> consumeRecords(String topic, int expected, Duration timeout) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ms-verify-" + topic);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (records.size() < expected && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(300)).forEach(records::add);
            }
        }
        return records;
    }
}
