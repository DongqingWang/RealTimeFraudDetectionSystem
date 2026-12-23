package com.acme.frauddetector.rules;

import java.time.Instant;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;

@Component
public class Watchlist {

    public record Snapshot(Set<String> accounts, String version, Instant loadedAt) {
    }

    // AtomicReference so the read path (per-transaction, hot) never blocks on a reload (commit 2)
    private final AtomicReference<Snapshot> current;

    public Watchlist(FraudProperties props) {
        this.current = new AtomicReference<>(new Snapshot(
                Set.copyOf(props.rules().watchlistAccounts()), "wl-1", Instant.now()));
    }

    public boolean contains(String accountId) {
        return current.get().accounts().contains(accountId);
    }

    public String version() {
        return current.get().version();
    }

    public void replace(Set<String> accounts, String version) {
        current.set(new Snapshot(Set.copyOf(accounts), version, Instant.now()));
    }
}
