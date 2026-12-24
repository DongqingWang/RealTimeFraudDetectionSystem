package com.acme.frauddetector.decision;

import java.time.Instant;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;

import com.acme.frauddetector.domain.Transaction;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"fraud.transactions", "fraud.decisions", "fraud.alerts",
        "fraud.transactions.dlq"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "fraud.topics.partitions=1"
})
class DecisionLoggingIT {

    @Autowired
    private DecisionService decisionService;

    @Test
    void fraudulentDecisionEmitsStructuredAlertLogAndApproveDoesNot() {
        Logger logger = (Logger) LoggerFactory.getLogger(KafkaAlertNotifier.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            decisionService.decide(txn("log-block", "acct-watch-1", 10), System.currentTimeMillis(),
                    false, null);
            assertThat(appender.list).hasSize(1);
            ILoggingEvent event = appender.list.get(0);
            assertThat(event.getMarkerList()).anySatisfy(marker -> assertThat(marker.getName()).isEqualTo("FRAUD_ALERT"));
            assertThat(event.getFormattedMessage()).contains("log-block").contains("BLOCK").contains("watchlist");

            decisionService.decide(txn("log-approve", "acct-9", 10), System.currentTimeMillis(),
                    false, null);
            assertThat(appender.list).hasSize(1);
        } finally {
            logger.detachAppender(appender);
        }
    }

    private static Transaction txn(String txnId, String accountId, long amount) {
        return new Transaction(txnId, accountId, amount, "USD", "m", "US", "card", Instant.now(), "tok");
    }
}
