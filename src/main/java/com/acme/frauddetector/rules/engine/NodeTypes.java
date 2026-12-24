package com.acme.frauddetector.rules.engine;

import java.util.HashMap;
import java.util.Map;
import java.util.function.ToLongFunction;

import org.springframework.stereotype.Component;

import com.acme.frauddetector.domain.RuleHit;
import com.acme.frauddetector.domain.Transaction;
import com.acme.frauddetector.rules.Watchlist;

@Component
public class NodeTypes {

    private static final Map<String, ToLongFunction<Transaction>> FIELDS =
            Map.of("amountMinor", Transaction::amountMinor);

    private final Map<String, NodeFactory> registry = new HashMap<>();
    private final Watchlist watchlist;

    public NodeTypes(Watchlist watchlist) {
        this.watchlist = watchlist;
        registry.put("threshold", this::threshold);
        registry.put("watchlist", this::watchlistNode);
        registry.put("constant", this::constant);
    }

    /** test/extension hook: semantic node types (velocity, geo…) register here */
    public void register(String type, NodeFactory factory) {
        registry.put(type, factory);
    }

    public CompiledNode compile(RuleSetSpec.NodeSpec spec) {
        NodeFactory factory = registry.get(spec.type());
        if (factory == null) {
            throw new InvalidRuleConfigException(
                    "unknown node type '%s' (node %s)".formatted(spec.type(), spec.id()));
        }
        return factory.create(spec);
    }

    private CompiledNode threshold(RuleSetSpec.NodeSpec spec) {
        String field = stringParam(spec, "field");
        ToLongFunction<Transaction> accessor = FIELDS.get(field);
        if (accessor == null) {
            throw new InvalidRuleConfigException(
                    "node %s: unsupported threshold field '%s'".formatted(spec.id(), field));
        }
        String op = stringParam(spec, "op");
        long value = ((Number) spec.paramsOrEmpty().get("value")).longValue();
        return new CompiledNode.SimpleNode(spec.id(), txn -> {
            long actual = accessor.applyAsLong(txn);
            boolean hit = switch (op) {
                case "gt" -> actual > value;
                case "gte" -> actual >= value;
                case "lt" -> actual < value;
                case "lte" -> actual <= value;
                case "eq" -> actual == value;
                default -> throw new InvalidRuleConfigException(
                        "node %s: unsupported op '%s'".formatted(spec.id(), op));
            };
            if (!hit) {
                return CompiledNode.NodeResult.none();
            }
            return CompiledNode.NodeResult.hit(new RuleHit(spec.id(), "cfg", spec.score(),
                    "%s %s %d (actual=%d)".formatted(field, op, value, actual), spec.shadow()),
                    spec.pruneOnHit());
        });
    }

    private CompiledNode watchlistNode(RuleSetSpec.NodeSpec spec) {
        return new CompiledNode.SimpleNode(spec.id(), txn -> {
            if (!watchlist.contains(txn.accountId())) {
                return CompiledNode.NodeResult.none();
            }
            return CompiledNode.NodeResult.hit(new RuleHit(spec.id(), watchlist.version(),
                    spec.score(),
                    "account %s present on watchlist %s".formatted(txn.accountId(), watchlist.version()),
                    spec.shadow()), spec.pruneOnHit());
        });
    }

    private CompiledNode constant(RuleSetSpec.NodeSpec spec) {
        boolean hit = Boolean.parseBoolean(String.valueOf(spec.paramsOrEmpty().getOrDefault("hit", "false")));
        return new CompiledNode.SimpleNode(spec.id(), txn -> hit
                ? CompiledNode.NodeResult.hit(new RuleHit(spec.id(), "cfg", spec.score(),
                        "constant hit", spec.shadow()), spec.pruneOnHit())
                : CompiledNode.NodeResult.none());
    }

    private static String stringParam(RuleSetSpec.NodeSpec spec, String key) {
        Object value = spec.paramsOrEmpty().get(key);
        if (value == null) {
            throw new InvalidRuleConfigException(
                    "node %s: missing param '%s'".formatted(spec.id(), key));
        }
        return String.valueOf(value);
    }

    @FunctionalInterface
    public interface NodeFactory {
        CompiledNode create(RuleSetSpec.NodeSpec spec);
    }
}
