# Architecture overview — release candidate

## Scope and evidence

This branch starts from `codex/release-candidate-sustentacion-20261122` and contains the consolidated local batch and replay/UI line. The diagrams distinguish its historically reported implementations from the Kafka-to-Databricks pilot on `codex/kafka-databricks-bronze-pilot`. They do not imply that the pilot is part of this branch.

## 1. Historical batch Lakehouse

```mermaid
flowchart TD
  A["Historical Twitch CSV"] --> B["Databricks Spark / PySpark"]
  B --> C["Bronze Delta: raw records and lineage"]
  C --> D["Silver: typed and classified"]
  D --> E["Rejects"]
  D --> F["Gold: streamer metrics"]
  F --> G["SQL and explicit aggregate export"]
```

The team reports 3,051,733 records for a historical run. Gold contains streamer metrics; a separate Databricks dashboard/export acceptance step remained manual in the candidate report.

## 2. Local Kafka replay and monitor

```mermaid
flowchart TD
  A["Historical CSV"] --> B["Python replay producer"]
  B --> C["Local Kafka topic"]
  C --> D["Spark Structured Streaming"]
  D --> E["SQLite WAL sink"]
  E --> F["Streamlit monitor"]
  E --> G["FastAPI snapshot API"]
  G --> H["React interface"]
```

The I4/I5 documentation records a 100-row historical replay and UI/API evidence. This path is separate from the batch Delta tables. It is a local replay laboratory, not a live Twitch feed.

## 3. Databricks Kafka pilot (separate branch)

```mermaid
flowchart TD
  A["Bounded historical CSV block"] --> B["Kafka producer / topic"]
  B --> C["Databricks Spark Kafka reader"]
  C --> D["Isolated experimental Bronze Delta"]
  D --> E["Source audit and classification"]
  E --> F["Experimental Silver / rejects"]
  F --> G["Experimental Gold"]
  G --> H["Persisted reconciliation report"]
```

The [pilot evidence](https://github.com/Diland-sketch/twitch-analytics-lakehouse/blob/codex/kafka-databricks-bronze-pilot/docs/evidence/kafka_b7_r001_remote.json) records 1,000 rows and 14 reconciliation checks. It explicitly marks offset audit as `NO VERIFICABLE`; it cannot establish which Kafka partitions and offsets were consumed. The diagram describes the experiment’s bounded intended path and is not a claim of verified transport lineage.

## Component and evidence matrix

| Component | Branch lineage | Evidence | Boundary |
|---|---|---|---|
| I1 batch Medallion | `feat/i1-spark-medallion`, included in `desarollo` and candidate | Historical 3,051,733-row report; dated tests | Not the full 124M archive |
| I2 local Kafka | `feat/i2-kafka-integration`, incorporated into I4 line | Producer/consumer and local broker documentation | Early ten-row proof does not demonstrate Databricks integration |
| I3 analytics | `feat/i3-analytics-dashboard`, consolidated line | Dated local Spark test report and SQL; dashboard acceptance remained pending | Databricks AI/BI workspace result was not confirmed by this candidate |
| I4 stream monitor | `feat/i4-twitch-live-monitor` | 100-event replay evidence; Docker-dependent test status is separately reported | SQLite sink, not Delta |
| I5 audience UI | `feat/i5-react-live-experience` | API/UI test and browser reports | Reads local I4 monitor data |
| Kafka-to-Databricks pilot | `codex/kafka-databricks-bronze-pilot` | Separate remote 1,000-row report | Offsets not verifiable; not included in this release branch |
| Full archive experiments | `experimental/full-dataset-124m`, `codex/twitch-scale-50m` | Preparation and prefix reports | Not evidence that 124M or 50M were processed end to end |

## Data identity and quality

The implementations distinguish source hash and row ordinal, event identity, Kafka transport identity, run ID, and normalized business key. A producer acknowledgement only establishes a broker response; downstream reconciliation does not prove which transport offsets were consumed. Claims should identify the source population, run, persistence target, and evidence artifact.

## Operational and security boundaries

- Local Kafka and monitor commands act on persistent volumes, checkpoints, and SQLite state. Follow the component runbooks and do not clear them as a generic troubleshooting step.
- Candidate workflow checks are distinct from Databricks workspace actions; the documented workflows do not deploy cloud resources automatically.
- The pilot declares experimental workspace targets and serverless/continuous Lakeflow resources in its branch artifacts. Deployment is an operator action and could create external resources; do not deploy without reviewing workspace, cost, permissions, and destination.
- Keep tokens, service credentials, local CSVs, checkpoints, databases, and raw event logs out of Git.
- Do not expose local Kafka publicly to bridge network restrictions.
