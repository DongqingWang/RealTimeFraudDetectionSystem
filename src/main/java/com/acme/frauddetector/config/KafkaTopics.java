package com.acme.frauddetector.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import com.acme.frauddetector.config.FraudProperties.Topics;

@Configuration
class KafkaTopics {

    @Bean
    NewTopic transactionsTopic(FraudProperties props) {
        Topics t = props.topics();
        return TopicBuilder.name(t.transactions()).partitions(t.partitions()).replicas(t.replication()).build();
    }

    @Bean
    NewTopic decisionsTopic(FraudProperties props) {
        Topics t = props.topics();
        return TopicBuilder.name(t.decisions()).partitions(t.partitions()).replicas(t.replication()).build();
    }

    @Bean
    NewTopic alertsTopic(FraudProperties props) {
        Topics t = props.topics();
        return TopicBuilder.name(t.alerts()).partitions(t.partitions()).replicas(t.replication()).build();
    }

    @Bean
    NewTopic transactionsDlqTopic(FraudProperties props) {
        Topics t = props.topics();
        return TopicBuilder.name(props.dlqTopic()).partitions(t.partitions()).replicas(t.replication()).build();
    }
}
