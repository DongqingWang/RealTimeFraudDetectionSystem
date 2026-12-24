package com.acme.frauddetector.rules.engine;

import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Hot reload: parse+compile a fresh immutable engine, then swap the reference.
 * Readers never block and in-flight evaluations keep the engine they started with.
 * A bad config keeps the previous engine — failing open to "no rules" is forbidden.
 */
@Component
public class RuleEngineProvider {

    private static final Logger log = LoggerFactory.getLogger(RuleEngineProvider.class);

    private final AtomicReference<CompiledRuleSet> current = new AtomicReference<>();
    private final RuleConfigSource source;
    private final NodeTypes nodeTypes;
    @Nullable
    private final Counter reloadSuccess;
    @Nullable
    private final Counter reloadFailure;

    public RuleEngineProvider(RuleConfigSource source, NodeTypes nodeTypes,
                              @Nullable MeterRegistry meterRegistry) {
        this.source = source;
        this.nodeTypes = nodeTypes;
        if (meterRegistry != null) {
            this.reloadSuccess = Counter.builder("fraud_rules_reload_total")
                    .tag("result", "success").register(meterRegistry);
            this.reloadFailure = Counter.builder("fraud_rules_reload_total")
                    .tag("result", "failure").register(meterRegistry);
        } else {
            this.reloadSuccess = null;
            this.reloadFailure = null;
        }
        if (!reload()) {
            throw new IllegalStateException("initial rules config invalid: " + source.location());
        }
    }

    @Scheduled(fixedDelayString = "${fraud.rules.reload-ms:30000}")
    public void refresh() {
        if (source.revisionChanged()) {
            reload();
        }
    }

    public boolean reload() {
        String previous = current.get() == null ? "<none>" : current.get().version();
        try {
            CompiledRuleSet compiled = CompiledRuleSet.compile(source.load(), nodeTypes);
            current.set(compiled);
            if (reloadSuccess != null) {
                reloadSuccess.increment();
            }
            log.info("rules engine loaded version={} nodes={} (was {})",
                    compiled.version(), compiled.waveSizes(), previous);
            return true;
        } catch (RuntimeException e) {
            if (reloadFailure != null) {
                reloadFailure.increment();
            }
            log.warn("rules reload rejected, keeping version={}: {}", previous, e.toString());
            return false;
        }
    }

    public CompiledRuleSet current() {
        return current.get();
    }
}
