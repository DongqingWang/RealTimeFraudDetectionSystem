package com.acme.frauddetector.config;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.util.backoff.FixedBackOff;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Bounded retry then DLQ: a poison record must never stall its partition.
 * The recoverer stamps original topic/partition/offset and exception headers.
 */
@Configuration
class KafkaErrorHandling {

    @Bean
    CommonErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template, FraudProperties props,
                                         MeterRegistry metrics) {
        Counter dlqCounter = Counter.builder("fraud_dlq_total")
                .description("records exhausted retries and published to the DLQ")
                .register(metrics);
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (ConsumerRecord<?, ?> record, Exception ex) ->
                        new TopicPartition(props.dlqTopic(), record.partition())) {
            @Override
            public void accept(ConsumerRecord<?, ?> record, Exception exception) {
                dlqCounter.increment();
                super.accept(record, exception);
            }
        };
        return new DefaultErrorHandler(recoverer, new FixedBackOff(500, 2));
    }
}
