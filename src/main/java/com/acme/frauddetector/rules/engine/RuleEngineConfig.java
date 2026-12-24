package com.acme.frauddetector.rules.engine;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
class RuleEngineConfig {

    @Bean(destroyMethod = "close")
    ExecutorService ruleExecutor() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }
}
