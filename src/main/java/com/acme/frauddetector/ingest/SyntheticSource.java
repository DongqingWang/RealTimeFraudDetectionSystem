package com.acme.frauddetector.ingest;

import java.time.Instant;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.domain.Transaction;
import tools.jackson.databind.ObjectMapper;

@Component
public class SyntheticSource implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(SyntheticSource.class);

    private final FraudProperties props;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;

    public SyntheticSource(FraudProperties props, KafkaTemplate<String, String> kafka, ObjectMapper mapper) {
        this.props = props;
        this.kafka = kafka;
        this.mapper = mapper;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        if (!props.demo().source().enabled()) {
            return;
        }
        int count = props.demo().source().count();
        long threshold = props.demo().source().overThresholdMinor();
        for (int i = 0; i < count; i++) {
            boolean overThreshold = i % 5 == 4;
            boolean watchlisted = i % 7 == 3;
            Transaction txn = new Transaction(
                    "demo-%04d".formatted(i),
                    watchlisted ? "acct-watch-1" : "acct-%03d".formatted(i % 7),
                    overThreshold ? threshold * 3 : 2_500,
                    "USD",
                    "merchant-%02d".formatted(i % 3),
                    "US",
                    "card",
                    Instant.now(),
                    "tok_demo_%04d".formatted(i));
            kafka.send(props.topics().transactions(), txn.accountId(), mapper.writeValueAsString(txn)).get();
        }
        log.info("published {} synthetic transactions (every 5th over threshold, every 7th watchlisted)", count);
    }
}
