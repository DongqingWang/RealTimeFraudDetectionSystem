# Board — OCB-4 Real-Time Fraud Detection System

Tracking for the staged delivery. Each ticket file is a self-contained work order for a
coding agent: objective, binding design decisions, acceptance criteria, verification.

| Ticket | Scope | Status | Commit | Verified by |
|---|---|---|---|---|
| [OCB-4-1](OCB-4-1-walking-skeleton.md) | Walking skeleton: ingest → rules → decisions | **DONE** | `ee4f0bb` | `mvn verify` (7 unit + 1 EmbeddedKafka IT) |
| [OCB-4-2](OCB-4-2-message-semantics.md) | Dedup, retry+DLQ, watermark & corrections, watchlist reload + shadow | TODO | — | — |
| [OCB-4-3](OCB-4-3-infra-and-resilience.md) | compose/kind/LocalStack, probes, PDB, KEDA, chaos assertions | TODO | — | — |
| [OCB-4-4](OCB-4-4-loadtest-metrics-docs.md) | Load test, metrics, docs polish, demo | TODO | — | — |

## Rules of the board

1. One ticket = one commit. Commit message references the ticket id.
2. A ticket is DONE only when its verification commands pass and the commit sha is
   recorded here and in `docs/architecture.md` ("as of").
3. Binding design decisions inside a ticket are not open for re-litigation by the
   implementing agent; deviations must be written back into the ticket with a reason.
4. Nothing may claim an unmeasured number (throughput, latency) in any doc.
