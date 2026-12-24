package com.acme.frauddetector.ingest;

import java.time.Duration;

import org.springframework.stereotype.Component;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

/** accountId → most recent decisionId, used to anchor corrections (correctionOf). */
@Component
public class AccountIndex {

    private final Cache<String, String> latest = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofHours(24))
            .maximumSize(2_000_000)
            .build();

    public String latestDecisionId(String accountId) {
        return latest.getIfPresent(accountId);
    }

    public void record(String accountId, String decisionId) {
        latest.put(accountId, decisionId);
    }
}
