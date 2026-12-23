package com.acme.frauddetector.decision;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.domain.Decision;
import tools.jackson.databind.ObjectMapper;

@Component
public class DecisionPublisher {

    private static final Logger log = LoggerFactory.getLogger(DecisionPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final String topic;

    public DecisionPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper, FraudProperties props) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.topic = props.topics().decisions();
    }

    public void publish(Decision decision) {
        // keyed by accountId so downstream consumers see one account's decisions in order
        kafka.send(topic, decision.accountId(), mapper.writeValueAsString(decision))
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("decision publish failed txnId={} topic={}", decision.txnId(), topic, ex);
                    }
                });
    }
}
