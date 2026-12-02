# Twitch Analytics Lakehouse

**Historical Lakehouse engineering with a separate Kafka replay and stream-processing laboratory.** This academic team project uses Spark, PySpark, Databricks, Delta Lake, Kafka, and local monitoring components.

![Twitch Analytics Lakehouse portfolio cover](assets/portfolio/cover.svg)

[Download the 2× high-resolution LinkedIn cover](assets/portfolio/cover-linkedin-2x.png)

## Verified project results

| Component and run | Recorded result | Evidence boundary |
|---|---:|---|
| Historical batch Lakehouse | 3,051,733 interactions; 162,625 streamers; 95,887,110 estimated minutes | Team-reported Databricks run for a specific historical source. The estimated duration is not watch time. |
| Batch data quality | 0 rejected and 0 duplicate business keys under the applied rules | Historical run; not a new execution of this release branch. |
| Local Kafka/Spark monitor | 100-event replay passed producer, Spark, SQLite and UI reconciliation in the I4 report | Local historical replay, separate from Delta batch. |
| Integrated CI | 48 tests passed; one Docker-dependent I4 test was skipped | GitHub Actions run for the dated `desarollo` revision; not a fresh run here. |
| Databricks Kafka pilot | Separate experimental report: 1,000 rows with persisted Bronze/Silver/Gold reconciliation checks | See the [pilot branch report](https://github.com/Diland-sketch/twitch-analytics-lakehouse/blob/codex/kafka-databricks-bronze-pilot/docs/evidence/kafka_b7_r001_remote.json). Offset audit is marked **not verifiable**. |

These are distinct runs and populations. They are not combined as one end-to-end execution. The approximately 124M-row archive has not been reported as processed.

## Problem and solution

The case study explores how to model historical interaction data for analytics while preserving lineage, data-quality decisions, and clear boundaries between batch and streaming systems. A Spark/Delta Medallion path supports batch analysis. Separate local replay components use Kafka and Spark Structured Streaming, with SQLite-backed monitoring and a FastAPI/React interface. A Databricks Kafka-to-Delta pilot is kept as a bounded experiment with its own evidence.

## Architecture

The [architecture guide](docs/architecture/overview.md) documents module and evidence boundaries.

### Validated historically: batch Lakehouse

```mermaid
flowchart TD
  A["Historical Twitch CSV"] --> B["Spark / PySpark batch"]
  B --> C["Delta Bronze"]
  C --> D["Silver: classify and validate"]
  D --> E["Silver rejects"]
  D --> F["Gold streamer metrics"]
  F --> G["Databricks SQL / explicit export"]
```

### Local replay: Kafka and Spark Structured Streaming

```mermaid
flowchart TD
  A["Historical CSV replay"] --> B["Python producer"]
  B --> C["Kafka topic"]
  C --> D["Spark Structured Streaming"]
  D --> E["SQLite WAL sink"]
  E --> F["Streamlit monitor"]
  E --> G["FastAPI snapshot API"]
  G --> H["React interface"]
```

### Experimental: Kafka-to-Databricks pilot

The pilot lives on a separate branch and is not part of this release baseline.

```mermaid
flowchart TD
  A["Bounded historical block"] --> B["Kafka producer and topic"]
  B --> C["Databricks Spark / Lakeflow evaluation"]
  C --> D["Isolated experimental Delta tables"]
  D --> E["Persisted reconciliation report"]
```

The pilot report records 1,000 data rows and 14 reconciliation controls, while its transport offset audit remains **not verifiable**. It does not prove production delivery guarantees, a full Kafka replay, or processing of the complete archive.

## Technologies and engineering capabilities

| Capability | Technologies and implementation |
|---|---|
| Historical analytics | Apache Spark, PySpark, Databricks, Delta Lake |
| Batch transformations | Bronze/Silver/Gold, explicit typing, classification, quality checks, aggregation |
| Event replay | Apache Kafka, Python producer/consumer, explicit historical replay |
| Stream processing | Spark Structured Streaming, checkpoints, run IDs, event identity |
| Local monitoring | SQLite WAL, Streamlit, FastAPI, React, TypeScript, WebSocket |
| Experimental integration | Databricks Kafka reader/Lakeflow evaluation, isolated targets and reconciliation evidence |

## Engineering decisions

- Keep batch Delta analytics separate from the local SQLite replay monitor because they have different data paths, storage, and run evidence.
- Preserve event, source, transport, and business identities as separate concepts; a producer acknowledgement does not prove Delta persistence.
- Use run IDs and checkpoints to make local replay and duplicate handling inspectable.
- Keep the Databricks pilot on its own experimental branch until transport lineage and release criteria are verified.
- Treat `estimated_minutes` as an interval-derived metric, not actual watch time.

See [ADR 0001: batch and streaming boundaries](docs/architecture/adr/0001-batch-streaming-boundaries.md).

## Reproduce and validate

This `docs/portfolio-professionalization` branch is based on the experimental `codex/kafka-databricks-bronze-pilot` line and includes its separate 1,000-row pilot assets. For the candidate release baseline that excludes pilot and full-archive experiments, see [`release/portfolio-v1`](https://github.com/Diland-sketch/twitch-analytics-lakehouse/tree/release/portfolio-v1) and the [release branch audit](https://github.com/Diland-sketch/twitch-analytics-lakehouse/blob/release/portfolio-v1/docs/release/branch-audit.md). Start with the [submission and reproducibility dossier](docs/entrega_final/README.md), [installation guide](docs/entrega_final/07_manual_instalacion.md), and component-specific guides for [Kafka](kafka/README.md), the [local monitor](live_monitor/README.md), and the [React experience](audience_experience/README.md).

The team’s dated integration report records 48 passing tests and one omitted Docker-dependent test. The release candidate also records a controlled local replay, read-only API/UI checks, and separate manual Databricks acceptance steps. Those are historical branch reports; they have not been rerun for this documentation release.

For the branch inventory, safety review, and proposed PR order, see the [release branch audit](https://github.com/Diland-sketch/twitch-analytics-lakehouse/blob/release/portfolio-v1/docs/release/branch-audit.md). For the experimental cloud pilot, see the [pilot guide](https://github.com/Diland-sketch/twitch-analytics-lakehouse/blob/codex/kafka-databricks-bronze-pilot/docs/kafka_medallion_pilot.md) and [versioned report](https://github.com/Diland-sketch/twitch-analytics-lakehouse/blob/codex/kafka-databricks-bronze-pilot/docs/evidence/kafka_b7_r001_remote.json). These reports depend on the team’s Databricks workspace and authorization; they are not reproducible from this branch alone.

## Limitations and roadmap

- No live Twitch API ingestion or current viewer measurement is implemented.
- The full approximately 124M interaction archive is not reported as processed.
- The local Kafka/Spark monitor persists to SQLite and is a replay demonstration, not the Databricks Delta path.
- The bounded Databricks pilot does not verify transport offsets/partitions and is not a production integration.
- The final candidate report records that a legitimate local Gold export was unavailable for one release check and that combined Databricks dashboard acceptance remained manual.
- Dataset redistribution and reuse must follow the source archive’s applicable terms; raw data and local state are not included.

## Team and attribution

Academic project developed by the team across milestone branches. This portfolio documentation preserves the work from Diland López, Anghela Gómez, Iván Güette, and other team contributions recorded in the repository. The public default branch `main` remains an initial snapshot; this release line is based on the consolidated candidate, while the Databricks pilot remains a separately reviewed experiment.

See [PORTFOLIO.md](PORTFOLIO.md) for LinkedIn-ready descriptions, results, contribution boundaries, and interview prompts.
