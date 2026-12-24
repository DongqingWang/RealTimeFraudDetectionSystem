package com.acme.frauddetector.rules.engine;

import java.util.List;
import java.util.Map;

public record RuleSetSpec(String ruleSetVersion, PolicySpec policy, List<NodeSpec> nodes) {

    public record PolicySpec(int reviewScore, int blockScore, String combine) {
        public String combineOrMax() {
            return combine == null || combine.isBlank() ? "max" : combine;
        }
    }

    public record NodeSpec(String id,
                           String type,
                           int score,
                           List<String> dependsOn,
                           boolean shadow,
                           boolean pruneOnHit,
                           Map<String, Object> params) {
        public List<String> dependsOnOrEmpty() {
            return dependsOn == null ? List.of() : List.copyOf(dependsOn);
        }

        public Map<String, Object> paramsOrEmpty() {
            return params == null ? Map.of() : params;
        }
    }
}
