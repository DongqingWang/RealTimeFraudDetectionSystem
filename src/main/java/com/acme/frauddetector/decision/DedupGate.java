package com.acme.frauddetector.decision;

import java.time.Duration;

import org.springframework.stereotype.Component;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

/**
 * txnId → first decisionId. reserve/bind split keeps the gate ahead of rule
 * evaluation, publishing and alerting, so a duplicate can produce neither a second
 * decision nor a second alert. Durable dedup is deliberately out of scope: decision
 * records are the audit trail and the restart window is a documented limit.
 */
@Component
public class DedupGate {

    private final Cache<String, String> seen = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofHours(24))
            .maximumSize(5_000_000)
            .build();

    public String reserve(String txnId) {
        return seen.asMap().putIfAbsent(txnId, "pending");
    }

    public void bind(String txnId, String decisionId) {
        seen.put(txnId, decisionId);
    }
}
