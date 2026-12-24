package com.acme.frauddetector.rules;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Set;
import java.util.TreeSet;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ResourceLoader;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;

import jakarta.annotation.PostConstruct;

/**
 * Reloads the watchlist from an external source (file / ConfigMap mount). A failed
 * reload keeps the previous snapshot at WARN — degrading to an empty list would fail
 * open, which is forbidden.
 */
@Component
public class WatchlistLoader {

    private static final Logger log = LoggerFactory.getLogger(WatchlistLoader.class);

    private final ResourceLoader resourceLoader;
    private final FraudProperties props;
    private final Watchlist watchlist;

    public WatchlistLoader(ResourceLoader resourceLoader, FraudProperties props, Watchlist watchlist) {
        this.resourceLoader = resourceLoader;
        this.props = props;
        this.watchlist = watchlist;
    }

    @PostConstruct
    void initialLoad() {
        refresh();
    }

    @Scheduled(fixedDelayString = "${fraud.rules.watchlist-reload-ms:60000}")
    public boolean refresh() {
        String location = props.rules().watchlistPath();
        try (InputStream in = resourceLoader.getResource(location).getInputStream()) {
            String content = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            Set<String> accounts = new TreeSet<>();
            for (String line : content.split("\r?\n")) {
                String trimmed = line.trim();
                if (!trimmed.isEmpty() && !trimmed.startsWith("#")) {
                    accounts.add(trimmed);
                }
            }
            String version = "wl-" + HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(content.getBytes(StandardCharsets.UTF_8)))
                    .substring(0, 8);
            if (version.equals(watchlist.version())) {
                return false;
            }
            watchlist.replace(accounts, version);
            log.info("watchlist reloaded version={} accounts={} from {}", version, accounts.size(), location);
            return true;
        } catch (Exception e) {
            log.warn("watchlist reload failed from {}, keeping version={}: {}",
                    location, watchlist.version(), e.toString());
            return false;
        }
    }
}
