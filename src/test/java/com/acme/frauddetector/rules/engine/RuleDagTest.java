package com.acme.frauddetector.rules.engine;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.config.FraudProperties.Rules;
import com.acme.frauddetector.config.FraudProperties.Topics;
import com.acme.frauddetector.domain.Outcome;
import com.acme.frauddetector.domain.Transaction;
import com.acme.frauddetector.rules.RuleEvaluation;
import com.acme.frauddetector.rules.Watchlist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RuleDagTest {

    private static final Executor DIRECT = Runnable::run;

    private static FraudProperties props() {
        return new FraudProperties(
                new Topics("t", "d", "a", 1, (short) 1),
                new Rules("classpath:rules-default.yaml", 30_000, 30_000, "classpath:watchlist-default.csv", 60_000, List.of("acct-watch-1")), new FraudProperties.Ingest(new FraudProperties.Ingest.Sqs(false, "fraud-transactions", "", "us-east-1", "test", "test")), new FraudProperties.Audit(false, 300000, "fraud-audit", "", "us-east-1", "test", "test"), new FraudProperties.Logging(new FraudProperties.Logging.Cloudwatch(false, 5000, "", "us-east-1", "/fraud/detector", "test", "test")));
    }

    private static NodeTypes nodeTypes() {
        return new NodeTypes(new Watchlist(props()));
    }

    private static RuleSetSpec.NodeSpec node(String id, String type, int score,
                                             List<String> deps, boolean shadow, boolean prune,
                                             Map<String, Object> params) {
        return new RuleSetSpec.NodeSpec(id, type, score, deps, shadow, prune, params);
    }

    private static Transaction txn(long amount, String account) {
        return new Transaction("t-1", account, amount, "USD", "m", "US", "card",
                Instant.now(), "tok");
    }

    @Test
    void cycleIsRejectedAtCompileTime() {
        RuleSetSpec spec = new RuleSetSpec("rs-x", new RuleSetSpec.PolicySpec(40, 80, "max"), List.of(
                node("a", "constant", 10, List.of("b"), false, false, Map.of("hit", "true")),
                node("b", "constant", 10, List.of("a"), false, false, Map.of("hit", "true"))));
        assertThatThrownBy(() -> CompiledRuleSet.compile(spec, nodeTypes()))
                .isInstanceOf(InvalidRuleConfigException.class)
                .hasMessageContaining("cycle");
    }

    private static void registerSlow(NodeTypes types) {
        types.register("slow", spec -> new CompiledNode.SimpleNode(spec.id(), txn -> {
            try {
                Thread.sleep(150);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return CompiledNode.NodeResult.none();
        }));
    }

    @Test
    void independentNodesRunInParallelWave() throws Exception {
        NodeTypes types = nodeTypes();
        registerSlow(types);
        RuleSetSpec spec = new RuleSetSpec("rs-p", new RuleSetSpec.PolicySpec(40, 80, "max"), List.of(
                node("s1", "slow", 0, List.of(), false, false, Map.of()),
                node("s2", "slow", 0, List.of(), false, false, Map.of())));
        CompiledRuleSet engine = CompiledRuleSet.compile(spec, types);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime();
            engine.evaluate(txn(10, "acct-1"), executor);
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            assertThat(elapsedMs).isLessThan(300);
        }
    }

    @Test
    void dependentNodesSerialize() throws Exception {
        NodeTypes types = nodeTypes();
        registerSlow(types);
        RuleSetSpec spec = new RuleSetSpec("rs-s", new RuleSetSpec.PolicySpec(40, 80, "max"), List.of(
                node("s1", "slow", 0, List.of(), false, false, Map.of()),
                node("s2", "slow", 0, List.of("s1"), false, false, Map.of())));
        CompiledRuleSet engine = CompiledRuleSet.compile(spec, types);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime();
            engine.evaluate(txn(10, "acct-1"), executor);
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            assertThat(elapsedMs).isGreaterThanOrEqualTo(300);
        }
    }

    @Test
    void pruneOnHitSkipsDescendantSubtree() {
        AtomicInteger childRuns = new AtomicInteger();
        NodeTypes types = nodeTypes();
        types.register("counting", spec -> new CompiledNode.SimpleNode(spec.id(), txn -> {
            childRuns.incrementAndGet();
            return CompiledNode.NodeResult.none();
        }));
        RuleSetSpec spec = new RuleSetSpec("rs-pr", new RuleSetSpec.PolicySpec(40, 80, "max"), List.of(
                node("gate", "constant", 90, List.of(), false, true, Map.of("hit", "true")),
                node("expensive", "counting", 10, List.of("gate"), false, false, Map.of())));
        RuleEvaluation evaluation = CompiledRuleSet.compile(spec, types).evaluate(txn(10, "a"), DIRECT);
        assertThat(childRuns).hasValue(0);
        assertThat(evaluation.executedNodes()).containsExactly("gate");
        assertThat(evaluation.prunedNodes()).containsExactly("expensive");
    }

    @Test
    void combineStrategyChangesOutcome() {
        RuleSetSpec spec = new RuleSetSpec("rs-c", new RuleSetSpec.PolicySpec(40, 80, "sum"), List.of(
                node("a", "constant", 60, List.of(), false, false, Map.of("hit", "true")),
                node("b", "constant", 60, List.of(), false, false, Map.of("hit", "true"))));
        RuleEvaluation sum = CompiledRuleSet.compile(spec, nodeTypes()).evaluate(txn(10, "a"), DIRECT);
        assertThat(sum.outcome()).isEqualTo(Outcome.BLOCK);

        RuleSetSpec maxSpec = new RuleSetSpec("rs-c", new RuleSetSpec.PolicySpec(40, 80, "max"), spec.nodes());
        RuleEvaluation max = CompiledRuleSet.compile(maxSpec, nodeTypes()).evaluate(txn(10, "a"), DIRECT);
        assertThat(max.outcome()).isEqualTo(Outcome.REVIEW);
    }

    @Test
    void shadowHitsAreRecordedButNotScored() {
        RuleSetSpec spec = new RuleSetSpec("rs-sh", new RuleSetSpec.PolicySpec(40, 80, "max"), List.of(
                node("s", "constant", 90, List.of(), true, false, Map.of("hit", "true"))));
        RuleEvaluation evaluation = CompiledRuleSet.compile(spec, nodeTypes()).evaluate(txn(10, "a"), DIRECT);
        assertThat(evaluation.outcome()).isEqualTo(Outcome.APPROVE);
        assertThat(evaluation.hits()).singleElement().satisfies(hit -> assertThat(hit.shadow()).isTrue());
    }

    @Test
    void scoreBandsAreInclusiveExactlyAtTheThresholds() {
        // the money-critical line: 39/40 and 79/80 must not round the same way.
        // policy is (review 40, block 80) with >= semantics, asserted at the edge,
        // not just in the middle of a band
        for (int[] band : new int[][]{{39, 0}, {40, 1}, {79, 1}, {80, 2}}) {
            RuleSetSpec spec = new RuleSetSpec("rs-band", new RuleSetSpec.PolicySpec(40, 80, "max"), List.of(
                    node("n", "constant", band[0], List.of(), false, false, Map.of("hit", "true"))));
            Outcome expected = switch (band[1]) {
                case 0 -> Outcome.APPROVE;
                case 1 -> Outcome.REVIEW;
                default -> Outcome.BLOCK;
            };
            RuleEvaluation evaluation = CompiledRuleSet.compile(spec, nodeTypes()).evaluate(txn(10, "a"), DIRECT);
            assertThat(evaluation.outcome())
                    .as("score %d with policy(40,80)", band[0])
                    .isEqualTo(expected);
        }
    }

    @Test
    void multipleHitsAreAllRecordedWithEvidenceAndTheMaxDecides() {
        // the real fraud shape: amount AND watchlist fire on one transaction;
        // every hit must be visible for explainability, aggregation decides once
        RuleSetSpec spec = new RuleSetSpec("rs-combo", new RuleSetSpec.PolicySpec(40, 80, "max"), List.of(
                node("amount", "constant", 60, List.of(), false, false, Map.of("hit", "true")),
                node("watchlist", "constant", 90, List.of(), false, false, Map.of("hit", "true"))));
        RuleEvaluation evaluation = CompiledRuleSet.compile(spec, nodeTypes()).evaluate(txn(750_000, "acct-watch-1"), DIRECT);
        assertThat(evaluation.outcome()).isEqualTo(Outcome.BLOCK);
        assertThat(evaluation.score()).isEqualTo(90);
        assertThat(evaluation.hits()).extracting("ruleId", "score")
                .containsExactly(org.assertj.core.groups.Tuple.tuple("amount", 60),
                        org.assertj.core.groups.Tuple.tuple("watchlist", 90));
        assertThat(evaluation.hits()).allSatisfy(hit -> assertThat(hit.evidence()).isNotBlank());
        assertThat(evaluation.executedNodes()).containsExactly("amount", "watchlist");
        assertThat(evaluation.prunedNodes()).isEmpty();
    }
}
