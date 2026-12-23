package com.acme.frauddetector.rules;

import java.util.Optional;

import org.springframework.stereotype.Component;

import com.acme.frauddetector.domain.RuleHit;
import com.acme.frauddetector.domain.Transaction;

@Component
public class WatchlistRule implements Rule {

    private static final int SCORE = 90;

    private final Watchlist watchlist;

    public WatchlistRule(Watchlist watchlist) {
        this.watchlist = watchlist;
    }

    @Override
    public String id() {
        return "R-WATCHLIST-01";
    }

    @Override
    public String version() {
        return "1";
    }

    @Override
    public Optional<RuleHit> evaluate(Transaction txn) {
        if (!watchlist.contains(txn.accountId())) {
            return Optional.empty();
        }
        return Optional.of(new RuleHit(id(), version(), SCORE,
                "account %s present on watchlist %s".formatted(txn.accountId(), watchlist.version())));
    }
}
