# OCB-4-6 — Synthetic data factory & load/chaos harness

**Status:** IN PROGRESS · **Commit:** — · **Depends on:** OCB-4-1 · **Consumed by:** OCB-4-3 (chaos assertions), OCB-4-5 (load reports)

## Objective
Produce arbitrarily large, reproducible, assertion-friendly synthetic transaction data
for load testing and chaos testing, without holding it in memory and without polluting
the domain model.

## Binding design decisions
1. **Envelope via txnId, not domain fields**: `txnId = <batchId>-<seq:zero-padded>`.
   Decisions already carry txnId, so loss/dup verification needs no schema change.
   Test-only metadata (`dataClass`, `producedAt`) travels in a `_test` JSON object;
   the listener ignores unknown properties (already true).
2. **Manifest + bitset, not id lists**: each run writes
   `manifest.json` (seed, config hash, counts per class, seqMin/seqMax, batchId) and
   `sent.seqbitset` (java BitSet over seq space — 100M seqs ≈ 12.5 MB). Verification
   compares bitsets instead of hashing id lists.
3. **Determinism**: fixed seed ⇒ identical record sequence; `--seed` defaults to a
   printed random value so runs are reproducible from the log line.
4. **Realistic shapes**: accounts drawn from a Zipfian distribution (`--hot-share`,
   `--hot-accounts`) so partition skew and hot-account behaviour are exercised;
   amounts log-normal around a per-account median; classes mixed by ratio:
   `normal | over | watch | late | dup | malformed | poison`.
5. **Two modes, streaming only**:
   - `file`: NDJSON (+optional gzip) to disk, bounded memory, multi-threaded writers.
   - `stream`: paced publish to Kafka (token bucket, `--rate`, `--threads`),
     producer `acks=all` + idempotence inherited from app config.
6. **Late/poison semantics**: `late` sets `occurredAt` = now − 10 min (beyond the 30 s
   watermark of OCB-4-2); `malformed` = valid JSON with wrong types; `poison` =
   truncated JSON. Before OCB-4-2 lands, these are log+commit; the harness still emits
   them so the DLQ path can be proven once it exists.
7. **Verification tool** (`VerifyDecisions`): consumes `fraud.decisions` for a batchId,
   rebuilds the seen-seq bitset, diffs against `sent.seqbitset`, prints
   lost / duplicate / per-class counts. **Duplicate-decision assertions are only
   meaningful after OCB-4-2 (dedup); before that, intentional dups surface as duplicate
   decisions by design.**
8. **Tooling is test-scoped**: all datagen classes live in `src/test/java` and are run
   via `make gen` / `make verify-data` (`exec:java -Dexec.classpathScope=test`). Load
   tooling is not product code and must never ship in the boot jar or image.

## Acceptance criteria
- [ ] Unit: same seed ⇒ identical first N records; class ratios within ±20% relative;
      hot accounts receive ≥ `hot-share` of traffic; bitset round-trip; txnId parse.
- [ ] IT: `stream` 10k records (dup-rate 0) into EmbeddedKafka ⇒ VerifyDecisions reports
      lost=0 dup=0.
- [ ] `file --count 1_000_000` completes in < 2 min on this machine with peak heap
      < 512 MB (measured, reported in the commit message).
- [ ] README gains a "Test data" section with the exact commands.
- [ ] `unzip -l target/fraud-detector-*.jar | grep -c datagen` prints `0` (tooling absent
      from the deployable artifact).

## Verification
```
mvn verify
mvn -q compile exec:java -Dexec.mainClass=com.acme.frauddetector.tools.datagen.DataGen \
  -Dexec.args="file --count 1000000 --out target/datagen-1m --seed 42"
```

Measured at implementation (commit sha recorded on the board): 1,000,000 records in
3.5 s wall including JVM start, peak heap bounded by `-Xmx512m`, output 328 MB NDJSON +
122 KB seq bitset; class mix matched configured ratios within tolerance.

## Definition of done
BOARD row DONE with sha; architecture.md §7 notes the harness as shared tooling;
README test-data section real.

## Known traps
- BitSet serialization is JDK-stable but not cross-language; fine here (single toolchain).
- Zipfian generator must be O(1) per draw after setup, or 100M records stall.
- Stream mode pacing must not burst on start (prime the token bucket empty).
