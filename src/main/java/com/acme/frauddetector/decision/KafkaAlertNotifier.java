package com.acme.frauddetector.decision;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.domain.Decision;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.ObjectMapper;

/**
 * The "notify (log, alert)" requirement: REVIEW/BLOCK decisions fan out to the
 * fraud.alerts topic (case-intake handoff), a counter for alerting systems, and a
 * WARN log line carrying the FRAUD_ALERT marker.
 */
@Component
public class KafkaAlertNotifier implements AlertNotifier {

    private static final Logger log = LoggerFactory.getLogger(KafkaAlertNotifier.class);
    private static final Marker FRAUD_ALERT = MarkerFactory.getMarker("FRAUD_ALERT");

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final String topic;
    private final MeterRegistry metrics;

    public KafkaAlertNotifier(KafkaTemplate<String, String> kafka, ObjectMapper mapper,
                              FraudProperties props, MeterRegistry metrics) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.topic = props.topics().alerts();
        this.metrics = metrics;
    }

    @Override
    public void alert(Decision decision) {
        String rule = decision.matchedRules().isEmpty()
                ? "none"
                : decision.matchedRules().get(0).ruleId();
        Counter.builder("fraud_alerts_total")
                .tag("outcome", decision.outcome().name())
                .tag("rule", rule)
                .register(metrics)
                .increment();
        kafka.send(topic, decision.accountId(), mapper.writeValueAsString(decision));
        log.warn(FRAUD_ALERT, "fraud alert txnId={} outcome={} score={} rules={}",
                decision.txnId(), decision.outcome(), decision.score(),
                decision.matchedRules().stream().map(h -> h.ruleId()).toList());
    }
}
