package com.acme.frauddetector.rules.engine;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import com.acme.frauddetector.domain.Outcome;
import com.acme.frauddetector.domain.RuleHit;
import com.acme.frauddetector.domain.Transaction;
import com.acme.frauddetector.rules.RuleEvaluation;

/**
 * Immutable compiled DAG: waves of independent nodes run concurrently, dependencies
 * serialize, pruneOnHit cuts the descendant subtree. Aggregation follows declaration
 * order so matchedRules is deterministic for identical inputs.
 */
public final class CompiledRuleSet {

    private final RuleSetSpec spec;
    private final List<List<CompiledNode>> waves;
    private final Map<String, Set<String>> descendants;
    private final Map<String, CompiledNode> byId;

    private CompiledRuleSet(RuleSetSpec spec, List<List<CompiledNode>> waves,
                            Map<String, Set<String>> descendants, Map<String, CompiledNode> byId) {
        this.spec = spec;
        this.waves = waves;
        this.descendants = descendants;
        this.byId = byId;
    }

    public static CompiledRuleSet compile(RuleSetSpec spec, NodeTypes types) {
        Map<String, CompiledNode> byId = new LinkedHashMap<>();
        Map<String, List<String>> dependents = new HashMap<>();
        Map<String, Integer> indegree = new HashMap<>();
        for (RuleSetSpec.NodeSpec node : spec.nodes()) {
            byId.put(node.id(), types.compile(node));
            indegree.put(node.id(), node.dependsOnOrEmpty().size());
            for (String dep : node.dependsOnOrEmpty()) {
                dependents.computeIfAbsent(dep, k -> new ArrayList<>()).add(node.id());
            }
        }
        List<List<CompiledNode>> waves = new ArrayList<>();
        Deque<String> ready = new ArrayDeque<>();
        spec.nodes().stream()
                .filter(n -> n.dependsOnOrEmpty().isEmpty())
                .forEach(n -> ready.add(n.id()));
        int processed = 0;
        while (!ready.isEmpty()) {
            List<CompiledNode> wave = new ArrayList<>();
            List<String> nextReady = new ArrayList<>();
            while (!ready.isEmpty()) {
                String id = ready.poll();
                wave.add(byId.get(id));
                processed++;
                for (String child : dependents.getOrDefault(id, List.of())) {
                    int left = indegree.merge(child, -1, Integer::sum);
                    if (left == 0) {
                        nextReady.add(child);
                    }
                }
            }
            waves.add(List.copyOf(wave));
            ready.addAll(nextReady);
        }
        if (processed != spec.nodes().size()) {
            throw new InvalidRuleConfigException("rule graph contains a cycle");
        }
        return new CompiledRuleSet(spec, List.copyOf(waves), computeDescendants(spec), Map.copyOf(byId));
    }

    private static Map<String, Set<String>> computeDescendants(RuleSetSpec spec) {
        Map<String, List<String>> dependents = new HashMap<>();
        for (RuleSetSpec.NodeSpec node : spec.nodes()) {
            for (String dep : node.dependsOnOrEmpty()) {
                dependents.computeIfAbsent(dep, k -> new ArrayList<>()).add(node.id());
            }
        }
        Map<String, Set<String>> out = new HashMap<>();
        for (RuleSetSpec.NodeSpec node : spec.nodes()) {
            Set<String> seen = new HashSet<>();
            Deque<String> stack = new ArrayDeque<>(dependents.getOrDefault(node.id(), List.of()));
            while (!stack.isEmpty()) {
                String id = stack.pop();
                if (seen.add(id)) {
                    stack.addAll(dependents.getOrDefault(id, List.of()));
                }
            }
            out.put(node.id(), seen);
        }
        return out;
    }

    public String version() {
        return spec.ruleSetVersion();
    }

    public List<Integer> waveSizes() {
        return waves.stream().map(List::size).toList();
    }

    public RuleEvaluation evaluate(Transaction txn, Executor executor) {
        Map<String, CompiledNode.NodeResult> results = new HashMap<>();
        Set<String> pruned = new HashSet<>();
        List<String> executed = new ArrayList<>();
        for (List<CompiledNode> wave : waves) {
            List<CompiledNode> active = wave.stream()
                    .filter(node -> !pruned.contains(node.id()))
                    .toList();
            Map<String, CompletableFuture<CompiledNode.NodeResult>> futures = new LinkedHashMap<>();
            for (CompiledNode node : active) {
                futures.put(node.id(), CompletableFuture.supplyAsync(() -> node.evaluate(txn), executor));
            }
            for (Map.Entry<String, CompletableFuture<CompiledNode.NodeResult>> entry : futures.entrySet()) {
                CompiledNode.NodeResult result = entry.getValue().join();
                results.put(entry.getKey(), result);
                executed.add(entry.getKey());
                if (result.hit().isPresent() && result.pruneRequested()) {
                    pruned.addAll(descendants.getOrDefault(entry.getKey(), Set.of()));
                }
            }
        }
        List<RuleHit> hits = spec.nodes().stream()
                .map(node -> results.get(node.id()))
                .filter(Objects::nonNull)
                .flatMap(result -> result.hit().stream())
                .toList();
        int score = spec.policy().combineOrMax().equals("sum")
                ? hits.stream().filter(h -> !h.shadow()).mapToInt(RuleHit::score).sum()
                : hits.stream().filter(h -> !h.shadow()).mapToInt(RuleHit::score).max().orElse(0);
        return new RuleEvaluation(outcomeFor(score), score, hits,
                List.copyOf(executed), List.copyOf(pruned.stream().sorted().toList()));
    }

    private Outcome outcomeFor(int score) {
        if (score >= spec.policy().blockScore()) {
            return Outcome.BLOCK;
        }
        if (score >= spec.policy().reviewScore()) {
            return Outcome.REVIEW;
        }
        return Outcome.APPROVE;
    }
}
