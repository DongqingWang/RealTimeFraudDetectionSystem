package com.acme.frauddetector.decision;

import java.time.Duration;

import org.springframework.stereotype.Component;

import com.acme.frauddetector.domain.Decision;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

/**
 * txnId → full Decision, bounded replay window for idempotent sync responses and
 * GET lookups. Written by TransactionProcessor for every decision regardless of
 * transport. Per-pod by design: a replay that lands on another replica can miss
 * (documented limitation; production fix is sticky routing or a shared store).
 */
@Component
public class RecentDecisions {

    private final Cache<String, Decision> cache = Caffeine.newBuilder()
            .maximumSize(50_000)
            .expireAfterWrite(Duration.ofHours(1))
            .build();

    public void put(Decision decision) {
        cache.put(decision.txnId(), decision);
    }

    public Decision get(String txnId) {
        return cache.getIfPresent(txnId);
    }
}
