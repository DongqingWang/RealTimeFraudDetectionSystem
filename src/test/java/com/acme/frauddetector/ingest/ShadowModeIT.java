package com.acme.frauddetector.ingest;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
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

@SpringBootTest(properties = "fraud.rules.config-path=classpath:rules-shadow.yaml")
@EmbeddedKafka(partitions = 1, topics = {"fraud.transactions", "fraud.decisions", "fraud.alerts",
        "fraud.transactions.dlq"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "fraud.topics.partitions=1"
})
class ShadowModeIT {

    @Autowired
    private KafkaTemplate<String, String> producer;

    @Autowired
    private ObjectMapper mapper;

    @Value("${spring.embedded.kafka.brokers}")
    private String brokers;

    @Test
    void shadowHitIsRecordedButDoesNotChangeOutcome() throws Exception {
        Transaction txn = new Transaction("sh-1", "acct-1", 10, "USD", "m", "US", "card",
                Instant.now(), "tok");
        producer.send("fraud.transactions", txn.accountId(), mapper.writeValueAsString(txn)).get();

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "shadow-verify");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        Decision decision = null;
        long deadline = System.currentTimeMillis() + 20_000;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("fraud.decisions"));
            while (decision == null && System.currentTimeMillis() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(300))) {
                    Decision candidate = mapper.readValue(record.value(), Decision.class);
                    if (candidate.txnId().equals("sh-1")) {
                        decision = candidate;
                    }
                }
            }
        }
        assertThat(decision).isNotNull();
        assertThat(decision.outcome()).isEqualTo(Outcome.APPROVE);
        assertThat(decision.ruleSetVersion()).isEqualTo("rs-shadow");
        assertThat(decision.matchedRules()).anySatisfy(hit -> {
            assertThat(hit.ruleId()).isEqualTo("shadowy");
            assertThat(hit.shadow()).isTrue();
        });
    }
}
