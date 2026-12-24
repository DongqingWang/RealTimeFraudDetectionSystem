package com.acme.frauddetector.rules.engine;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.yaml.snakeyaml.Yaml;

/**
 * snakeyaml (already on the classpath via spring-boot-starter) to spec; strict on
 * unknown keys that would silently change semantics, lenient on optional ones.
 */
public final class RuleConfigParser {

    private RuleConfigParser() {
    }

    @SuppressWarnings("unchecked")
    public static RuleSetSpec parse(InputStream in) {
        Object root = new Yaml().load(in);
        if (!(root instanceof Map<?, ?> map)) {
            throw new InvalidRuleConfigException("rules config root must be a mapping");
        }
        Map<String, Object> cfg = (Map<String, Object>) map;
        String version = requireString(cfg, "ruleSetVersion");
        RuleSetSpec.PolicySpec policy = parsePolicy((Map<String, Object>) cfg.get("policy"));
        List<RuleSetSpec.NodeSpec> nodes = parseNodes((List<Object>) cfg.get("nodes"));
        Set<String> ids = new HashSet<>();
        for (RuleSetSpec.NodeSpec node : nodes) {
            if (!ids.add(node.id())) {
                throw new InvalidRuleConfigException("duplicate node id " + node.id());
            }
        }
        for (RuleSetSpec.NodeSpec node : nodes) {
            for (String dep : node.dependsOnOrEmpty()) {
                if (!ids.contains(dep)) {
                    throw new InvalidRuleConfigException(
                            "node %s depends on unknown node %s".formatted(node.id(), dep));
                }
            }
        }
        return new RuleSetSpec(version, policy, nodes);
    }

    private static RuleSetSpec.PolicySpec parsePolicy(Map<String, Object> policy) {
        if (policy == null) {
            return new RuleSetSpec.PolicySpec(40, 80, "max");
        }
        return new RuleSetSpec.PolicySpec(
                intOr(policy.get("reviewScore"), 40),
                intOr(policy.get("blockScore"), 80),
                policy.get("combine") == null ? "max" : String.valueOf(policy.get("combine")));
    }

    @SuppressWarnings("unchecked")
    private static List<RuleSetSpec.NodeSpec> parseNodes(List<Object> raw) {
        if (raw == null || raw.isEmpty()) {
            throw new InvalidRuleConfigException("rules config must declare at least one node");
        }
        List<RuleSetSpec.NodeSpec> nodes = new ArrayList<>();
        for (Object item : raw) {
            Map<String, Object> n = (Map<String, Object>) item;
            nodes.add(new RuleSetSpec.NodeSpec(
                    requireString(n, "id"),
                    requireString(n, "type"),
                    intOr(n.get("score"), 0),
                    (List<String>) n.get("dependsOn"),
                    Boolean.TRUE.equals(n.get("shadow")),
                    Boolean.TRUE.equals(n.get("pruneOnHit")),
                    (Map<String, Object>) n.get("params")));
        }
        return List.copyOf(nodes);
    }

    private static String requireString(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value == null || String.valueOf(value).isBlank()) {
            throw new InvalidRuleConfigException("missing required key " + key);
        }
        return String.valueOf(value);
    }

    private static int intOr(Object value, int fallback) {
        return value == null ? fallback : ((Number) value).intValue();
    }
}
