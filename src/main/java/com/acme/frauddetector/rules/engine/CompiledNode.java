package com.acme.frauddetector.rules.engine;

import java.util.Optional;
import java.util.function.Function;

import com.acme.frauddetector.domain.RuleHit;
import com.acme.frauddetector.domain.Transaction;

public interface CompiledNode {

    String id();

    NodeResult evaluate(Transaction txn);

    record SimpleNode(String id, Function<Transaction, NodeResult> fn) implements CompiledNode {
        @Override
        public NodeResult evaluate(Transaction txn) {
            return fn.apply(txn);
        }
    }

    record NodeResult(Optional<RuleHit> hit, boolean pruneRequested) {

        public static NodeResult none() {
            return new NodeResult(Optional.empty(), false);
        }

        public static NodeResult hit(RuleHit ruleHit, boolean pruneOnHit) {
            return new NodeResult(Optional.of(ruleHit), pruneOnHit);
        }
    }
}
