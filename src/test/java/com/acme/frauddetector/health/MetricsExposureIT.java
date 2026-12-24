package com.acme.frauddetector.health;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;

import com.acme.frauddetector.domain.Transaction;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(partitions = 1, topics = {"fraud.transactions", "fraud.decisions", "fraud.alerts",
        "fraud.transactions.dlq"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "fraud.topics.partitions=1"
})
class MetricsExposureIT {

    @LocalServerPort
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    private Map<?, ?> getJson(String path) throws Exception {
        HttpResponse<String> response = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return new ObjectMapper().readValue(response.body(), Map.class);
    }

    @Autowired
    private KafkaTemplate<String, String> producer;

    @Autowired
    private ObjectMapper mapper;

    @Test
    void allFraudMetricsAreExposedOverActuator() throws Exception {
        Transaction txn = new Transaction("mx-1", "acct-watch-1", 500_000, "USD", "m", "US",
                "card", Instant.now(), "tok");
        producer.send("fraud.transactions", txn.accountId(), mapper.writeValueAsString(txn)).get();

        List<String> names = null;
        for (int i = 0; i < 40; i++) {
            Map<?, ?> body = getJson("/actuator/metrics");
            names = ((List<?>) body.get("names")).stream().map(String::valueOf).toList();
            if (names.contains("fraud_e2e_latency") && names.contains("fraud_rule_hits_total")) {
                break;
            }
            Thread.sleep(500);
        }
        assertThat(names).contains(
                "fraud_e2e_latency",
                "fraud_pipeline_seconds",
                "fraud_rule_hits_total",
                "fraud_alerts_total",
                "fraud_dedup_total",
                "fraud_late_total",
                "fraud_dlq_total",
                "fraud_decision_publish_failures_total",
                "fraud_publish_slow_total",
                "fraud_consumer_lag",
                "fraud_consumer_watchdog_restarts_total",
                "fraud_rules_reload_total");

        Map<?, ?> e2e = getJson("/actuator/metrics/fraud_e2e_latency");
        assertThat(e2e.get("measurements")).isNotNull();
        // percentiles live on the Prometheus endpoint, not in the actuator JSON
        HttpResponse<String> prom = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/prometheus")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(prom.statusCode()).isEqualTo(200);
        assertThat(prom.body()).contains("fraud_e2e_latency_seconds{quantile=\"0.95\"");
    }
}
