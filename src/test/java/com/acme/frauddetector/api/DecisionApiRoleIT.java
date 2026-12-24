package com.acme.frauddetector.api;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;

import com.acme.frauddetector.domain.Transaction;
import com.acme.frauddetector.health.ConsumerWatchdog;
import com.acme.frauddetector.health.LagReadinessIndicator;
import com.acme.frauddetector.ingest.TransactionListener;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * decision-api role: fraud.ingest.kafka.enabled=false must boot without the listener
 * and watchdog, keep readiness UP regardless of stream lag (the lag indicator
 * short-circuits), and still serve sync decisions — publishing to the audit chain.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(partitions = 1, topics = {"fraud.transactions", "fraud.decisions", "fraud.alerts",
        "fraud.transactions.dlq"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "fraud.topics.partitions=1",
        "fraud.ingest.kafka.enabled=false"
})
class DecisionApiRoleIT {

    @LocalServerPort
    private int port;

    @Autowired
    private ApplicationContext context;

    @Autowired
    private ObjectMapper mapper;

    @Autowired
    private LagReadinessIndicator lagReadiness;

    private final HttpClient http = HttpClient.newHttpClient();

    @Test
    void listenerAndWatchdogAreAbsentButApiWorks() throws Exception {
        assertThat(context.getBeanNamesForType(TransactionListener.class)).isEmpty();
        assertThat(context.getBeanNamesForType(ConsumerWatchdog.class)).isEmpty();

        // the indicator short-circuits UP for the api role: stream lag must not be able
        // to pull sync-API pods out of the Service at peak load
        org.springframework.boot.health.contributor.Health health = lagReadiness.health();
        assertThat(health.getStatus()).isEqualTo(org.springframework.boot.health.contributor.Status.UP);
        assertThat(health.getDetails()).containsEntry("reason", "kafka-listener-disabled");

        HttpResponse<String> readiness = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health/readiness"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(readiness.statusCode()).isEqualTo(200);
        assertThat(readiness.body()).contains("UP");

        Transaction txn = new Transaction("api-role-" + Instant.now().toEpochMilli(), "acct-watch-1",
                750_000, "USD", "m-1", "US", "card", Instant.now(), "tok");
        HttpResponse<String> decision = http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/decisions"))
                        .header("content-type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(txn))).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(decision.statusCode()).isEqualTo(200);
        assertThat(decision.body()).contains("BLOCK").contains(txn.txnId());
    }
}
