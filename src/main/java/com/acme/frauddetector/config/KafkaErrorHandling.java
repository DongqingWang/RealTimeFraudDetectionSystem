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

/**
 * Bounded retry then DLQ: a poison record must never stall its partition.
 * The recoverer stamps original topic/partition/offset and exception headers.
 */
@Configuration
class KafkaErrorHandling {

    @Bean
    CommonErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template, FraudProperties props) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (ConsumerRecord<?, ?> record, Exception ex) ->
                        new TopicPartition(props.dlqTopic(), record.partition()));
        return new DefaultErrorHandler(recoverer, new FixedBackOff(500, 2));
    }
}
