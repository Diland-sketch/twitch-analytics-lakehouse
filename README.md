# Twitch Analytics Lakehouse

An academic data engineering project that combines a Databricks Lakehouse for historical batch analytics with separate Kafka replay experiments. The repository includes Spark/PySpark and Delta Lake pipelines, local Kafka and Spark Structured Streaming components, and a FastAPI/React experience.

> **Repository status:** the public default branch `main` is only an initial README snapshot. This documentation branch is based on `codex/kafka-databricks-bronze-pilot`, which contains the advanced project work audited here. Review that branch lineage before proposing any pull request to `main`.

![Twitch Analytics Lakehouse portfolio cover](assets/portfolio/cover.svg)

## Project boundaries

This project processes historical Twitch interaction records. It does **not** connect to the live Twitch API or measure current live viewers.

| Path | Technology | What the evidence supports |
|---|---|---|
| Historical Lakehouse | Databricks Free Edition, Spark/PySpark, Delta Lake | Bronze/Silver/Gold batch processing documented for a 3,051,733-row historical subset; team evidence and prior validations are dated |
| Local Kafka replay | Docker, Kafka, Python producer/consumer | Historical CSV replay into Kafka has documented local implementations; the earlier ten-row I2 proof is separate from later streaming experiments |
| Local live monitor | Spark Structured Streaming, SQLite, Streamlit | I4 is documented as a local replay demonstration; it is not Delta-backed |
| Databricks Kafka pilot | Spark Structured Streaming / Lakeflow evaluation, Delta | A versioned Databricks report records a 1,000-row Bronze/Silver/Gold pilot; transport offsets are marked **not verifiable**, and this is not evidence of a full-scale or fully audited Kafka-to-Lakehouse stream |
| Audience experience | FastAPI, React, WebSocket | Local interface over the I4 monitor, separate from the Databricks batch outputs |

The older batch results must not be combined with the 1,000-row pilot as though they were one run. Counts refer to distinct populations and revisions.

## Architecture

[Detailed architecture and flow diagrams](docs/architecture/overview.md) separate the historical batch, local streaming replay, and experimental Databricks Kafka path.

```mermaid
flowchart TD
  A["Historical CSV snapshot"] --> B["Databricks Spark batch pipeline"]
  B --> C["Delta Bronze"]
  C --> D["Delta Silver and rejects"]
  D --> E["Delta Gold analytics"]
  E --> F["Audited export / dashboard"]
  G["Historical replay producer"] --> H["Kafka topic"]
  H --> I["Local Spark Structured Streaming"]
  I --> J["SQLite sink and local monitor"]
  H --> K["Experimental Databricks Kafka pilot"]
  K --> L["Isolated experimental Delta tables"]
```

The Kafka-to-Databricks path is experimental and bounded to a 1,000-row pilot. The recorded pilot report lacks verifiable transport-offset evidence. It must not be represented as a production stream or as a verified replay from Kafka offsets to Delta.

## Documented results

The team reports the following results for the historical batch dataset `100k_a.csv`:

| Result | Value | Qualification |
|---|---:|---|
| Bronze/Silver records | 3,051,733 | Historical run, documented by the team |
| Gold streamers | 162,625 | Historical run |
| Estimated minutes | 95,887,110 | Derived metric, not measured watch time |
| Rejected / duplicate records | 0 / 0 | Under the rules applied in that run |
| Bronze Delta files / size | 2 / 43,938,329 bytes | Historical workspace evidence |

The project also contains a versioned Databricks pilot report for 1,000 rows with persisted Silver and Gold reconciliation checks marked PASS. That report states that Kafka offsets/partitions were absent from the evidence. It therefore supports a limited data-processing pilot, not an independently verifiable Kafka transport audit.

The dataset's larger archive is approximately 124 million interactions. This repository does not claim that the full archive was processed.

## How to run

There are multiple branches and execution paths, so first check out the branch containing the component you want:

- Lakehouse batch and local replay/UI: the consolidated `desarollo` line and its I1–I5 documentation.
- Experimental Databricks Kafka pilot: `codex/kafka-databricks-bronze-pilot`.
- This portfolio documentation branch is based on the experimental pilot line.

Use the component-specific instructions before running it:

- [Submission and reproducibility dossier](docs/entrega_final/README.md)
- [Kafka local integration](kafka/README.md)
- [Local Spark monitor](live_monitor/README.md)
- [React audience experience](audience_experience/README.md)
- [Kafka-to-Databricks pilot and limitations](docs/kafka_databricks_pilot.md)
- [Lakeflow Kafka evaluation](docs/kafka_native_evaluation.md)

The application uses local datasets and may create persistent Kafka, Spark, SQLite, checkpoint, or Delta state. Do not delete or overwrite those paths when reproducing a run. Do not commit raw CSV files, credentials, logs, SQLite databases, checkpoints, or real output snapshots.

## Engineering decisions

- Separate historical batch analytics from event replay and streaming experiments.
- Keep Kafka, Spark, SQLite, and Databricks evidence scoped to the path actually tested.
- Treat the Lakeflow Connect path and direct Spark Kafka reader as alternatives; do not run both writers against the same output/checkpoint.
- Use new experimental Delta targets and explicit write guards for pilots.
- Keep row identity, event identity, transport identity, and business keys distinct.
- Use bounded pilots before attempting larger data volumes.
- Report estimated minutes as a derived measure and interactions as observed chat connections, not viewers.

See [ADR 0001](docs/architecture/adr/0001-batch-streaming-boundaries.md) and the detailed [technical decisions](docs/decisiones.md).

## Tests and validation

Validation is recorded by branch and component, rather than collapsed into one claim:

- The integrated I1/I3/I4/I5 GitHub Actions run on 21 November 2026 reports 48 passing checks and one intentionally omitted Docker-dependent I4 Spark check. It did not run the full real-data stack.
- The Kafka Databricks pilot records 27 local contract checks and 4 Spark fixture checks as PASS. Its real local Kafka smoke failed before publishing because the existing broker was unhealthy; the report says it was not restarted or modified.
- A separate remote Databricks report records a 1,000-row experimental pipeline with 14 persisted checks as PASS. Its offset audit is explicitly `NO VERIFICABLE`.

This documentation update did not rerun tests, launch containers, publish Kafka messages, access Databricks, or regenerate results. See [integrated validation](docs/validacion_integrada.md) and [local pilot evidence](docs/evidence/kafka_pilot_local_validation.json) and [remote pilot evidence](docs/evidence/kafka_b7_r001_remote.json).

## Limitations

- Historical CSV processing is not current Twitch activity.
- No repository evidence establishes processing of the approximately 124 million-row full archive.
- The Databricks pilot is limited to 1,000 rows and lacks independently verifiable Kafka offset/partition evidence.
- Local replay, local SQLite monitoring, Databricks batch, and the remote pilot are distinct paths and runs.
- The 95.9M minutes measure is estimated from timestamp differences; it is not observed watch time.
- Zero rejects and duplicates means only that no rows violated the specific rules used in the cited run.
- Some dashboard and end-to-end infrastructure checks remain pending; consult the dossier and branch-specific validation docs.
- No production operations, delivery guarantees, or outage recovery beyond the documented experiments should be implied.

## Team and portfolio material

Academic project — Universidad Popular del Cesar. See the historical contribution notes in the repository documents. The GitHub history contains work by multiple contributors; this README does not imply sole authorship.

See [PORTFOLIO.md](PORTFOLIO.md) for Spanish and English professional summaries, CV bullets, contribution limits, evidence, and interview prompts.

## Dataset

The dataset is the public Twitch interactions corpus used in the project. The raw files are not stored here. Follow the dataset's original terms and attribution when obtaining or reusing it.
