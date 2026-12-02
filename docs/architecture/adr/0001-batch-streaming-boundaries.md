# ADR 0001: Keep batch analytics and streaming experiments explicitly separate

- **Status:** Accepted as a documentation and evidence rule for this portfolio branch
- **Date:** 2026-12-02
- **Scope:** Twitch Analytics Lakehouse batch, local replay, and Kafka-to-Databricks pilot
- **Evidence:** branch trees, Spark/Delta code, Kafka modules, validation reports, and pilot evidence

## Context

The repository has multiple milestone branches and multiple populations: a historical CSV batch, local Kafka replays that feed a SQLite monitor, and a bounded Databricks Kafka/Delta pilot. Their metrics and validation records are not interchangeable. The default branch is an initial snapshot and does not contain the advanced implementation.

## Decision

Document and diagram the three execution paths separately. Identify the repository branch baseline in the README. Report each count with its source population, branch, run context, and limitations. Treat the Databricks Kafka pilot as experimental and bounded to 1,000 rows. Do not call it a verified streaming integration unless transport offsets and source coverage are independently reconciled.

## Alternatives considered

The branch history does not show one formal options review for all paths. This ADR records current choices without attributing them to an earlier team meeting:

- Presenting the whole repository as one production real-time pipeline.
- Treating a local Kafka ACK as proof of Delta persistence.
- Treating a successful downstream row-count reconciliation as proof of Kafka offset coverage.
- Merging all milestone branches into `main` as part of documentation work.

## Consequences and trade-offs

Readers can distinguish what runs locally, what was batch processed in Databricks, and what the remote Kafka pilot report records. The project description is more qualified and requires links to branch-specific evidence. The separate branch line means this documentation cannot be merged into the current initial `main` without also deciding how the underlying implementation branches should be integrated.

## Validation evidence

- The integrated validation document records 48 passing modular checks and one omitted Docker-dependent check; it does not validate the whole real-data stack.
- Pilot evidence records 27 contract checks and 4 Spark-fixture checks as PASS.
- The real local Kafka smoke was recorded as failed before publish because the existing broker was unhealthy.
- A remote Databricks evidence report records 1,000 rows with persisted Silver/Gold checks PASS but marks offset audit not verifiable.
- No tests or external services were run for this ADR.
