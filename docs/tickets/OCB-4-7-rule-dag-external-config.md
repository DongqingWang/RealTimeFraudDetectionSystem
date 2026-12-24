# OCB-4-7 — Declarative rule engine: DAG orchestration + external hot-reloadable config

**Status:** IN PROGRESS · **Commit:** — · **Depends on:** OCB-4-1 · **Before:** OCB-4-2
(semantic nodes like velocity grow on top of this engine)

## Objective
Let rules be **declared, ordered and changed outside the code**: a DAG of rule nodes
(parallel where independent, serial where dependent, short-circuit where expensive)
compiled from an external YAML config that hot-reloads without restart.

## Binding design decisions
1. **Graph model**: `rules.yaml` → `RuleSetSpec{ruleSetVersion, policy, nodes[]}`;
   node = `{id, type, score, dependsOn[], shadow, pruneOnHit, params{}}`.
   Edges come only from `dependsOn`; independent nodes form parallel waves.
2. **Execution**: Kahn topological sort into waves; each wave runs concurrently on a
   virtual-thread executor; results aggregated in **declaration order** so
   `matchedRules` is stable. Cycles ⇒ config rejected at compile time.
3. **Short-circuit**: `pruneOnHit: true` + a hit prunes the strict descendant subtree
   (expensive checks skipped). Decisions record `executedNodes` and `prunedNodes` so
   "which rules actually ran" stays auditable.
4. **Shadow**: node-level `shadow: true` ⇒ hit is recorded in `matchedRules` with
   `shadow=true` but excluded from scoring. (Supersedes the property-based
   `shadow-rule-ids` idea in OCB-4-2; that ticket now only adds stateful nodes.)
5. **Combine & bands**: `policy.combine` ∈ {max, sum}; `policy.reviewScore/blockScore`.
6. **External config / globalconfig**: `fraud.rules.config-path` accepts
   `classpath:` (default `rules-default.yaml`), `file:` or any Spring Resource —
   a mounted ConfigMap is therefore a zero-code change. Reload polls the resource
   revision every `fraud.rules.reload-ms` (default 30s); a new config is parsed and
   **compiled into a fresh immutable engine, then swapped via AtomicReference** —
   readers never block, in-flight evaluations keep the old engine.
7. **Bad config never degrades service**: parse/compile failure keeps the previous
   engine, logs WARN with the reason, increments `fraud_rules_reload_total{result=failure}`.
8. Node types are a registry (`threshold`, `watchlist`, `constant` now; `velocity`,
   `geo-velocity` etc. register in OCB-4-2+). Unknown type ⇒ config rejected.
9. `threshold` params are whitelisted: `field ∈ {amountMinor}`, `op ∈ {gt,gte,lt,lte,eq}`,
   `value` long. No expression language in v1 — deliberate (explainability, audit).

## Acceptance criteria
- [ ] Cycle in `dependsOn` ⇒ `InvalidRuleConfigException` at compile (`RuleDagTest`).
- [ ] Two independent 150 ms nodes evaluate in < 300 ms; chained ones take ≥ 300 ms
      (`RuleDagTest.parallelWaveActuallyConcurrent`, `...serialDependencyRespected`).
- [ ] `pruneOnHit` hit ⇒ descendant node never executes (`RuleDagTest.pruneSkipsSubtree`).
- [ ] `combine: sum` vs `max` changes outcome per bands (`RuleDagTest`).
- [ ] Rewrite the config file → next `reload()` swaps version and outcomes without
      restart; invalid YAML keeps previous version and bumps failure counter
      (`RuleConfigReloadTest`).
- [ ] `FraudDetectionFlowIT` and `DataGenStreamIT` unchanged and green against
      `rules-default.yaml` (rs-1 semantics preserved).
- [ ] README documents the YAML schema, `RULES_CONFIG_PATH`, reload period, shadow/prune.

## Verification
```
mvn clean verify
```

## Definition of done
BOARD + architecture §2/§4 updated ("as of" sha); README config section rewritten for
external rules; old hard-coded Rule/RuleSet classes deleted (no dead path left).

## Known traps
- Virtual-thread executor must be closed on shutdown (bean destroyMethod).
- `classpath:` resources have no revision ⇒ reload is a no-op there; document that
   hot reload requires a file/ConfigMap source.
- Aggregation order must be declaration order, not completion order, or matchedRules
  becomes nondeterministic and explanations drift between identical transactions.
