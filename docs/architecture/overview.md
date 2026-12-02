# Architecture overview

## Scope and source lineage

This documentation branch is based on `codex/kafka-databricks-bronze-pilot`, which contains Lakehouse, local replay, UI, and experimental Kafka-to-Databricks work. Other branches hold related milestones. The default `main` branch is not the implementation baseline.

The diagrams below separate three paths that have different source populations, runtimes, and evidence.

## Historical batch Lakehouse

```mermaid
flowchart TD
  A["Historical Twitch CSV"] --> B["Databricks Spark / PySpark"]
  B --> C["Bronze Delta: raw records and lineage"]
  C --> D["Silver: typed, classified, quality checked"]
  D --> E["Rejects / quarantine"]
  D --> F["Gold: streamer metrics"]
  F --> G["Databricks SQL and dashboard"]
  F --> H["Explicit aggregated snapshot export"]
```

The team reports a 3,051,733-row batch result for `100k_a.csv`, with 162,625 streamers and 95,887,110 estimated minutes. These are historical results, not a new run of this branch. The estimate is based on the project's interval rule and does not represent watch time.

## Local Kafka replay and monitoring

```mermaid
flowchart TD
  A["Local historical CSV"] --> B["Python replay producer"]
  B --> C["Kafka topic"]
  C --> D["Spark Structured Streaming"]
  D --> E["SQLite WAL sink"]
  E --> F["Streamlit monitor"]
  E --> G["FastAPI snapshot API"]
  G --> H["React interface"]
```

I4/I5 documentation describes a local replay laboratory. Kafka messages come from historical data. SQLite and the local UI are not the Databricks Delta Lakehouse. The I2 ten-row Kafka check, I4 100-row replay, and user-reported 1,000-event restart check are separate runs and should keep their own evidence and dates.

## Experimental Databricks Kafka pilot

```mermaid
flowchart TD
  A["Historical CSV block: 1,000 rows"] --> B["Manifest and stable source IDs"]
  B --> C["Kafka producer / topic"]
  C --> D["Spark Structured Streaming or Lakeflow evaluation"]
  D --> E["Isolated experimental Bronze Delta"]
  E --> F["Source audit and classification"]
  F --> G["Experimental Silver and rejects"]
  G --> H["Experimental Gold and reconciliation"]
  H --> I["Persisted pilot report"]
```

The code contains a Spark Kafka reader, a bounded pilot contract, write guards, and Lakeflow evaluation artifacts. A versioned Databricks report records 1,000 Bronze, 1,000 Silver, and 1,000 Gold interactions with persisted checks marked PASS. That report also states `offset_audit_status: NO VERIFICABLE` and that Kafka offsets/partitions were absent. It supports a bounded downstream reconciliation pilot, not an independently verified Kafka transport-to-Delta delivery guarantee.

## Evidence matrix

| Component | Evidence in repository | Boundary |
|---|---|---|
| I1 batch | Dated team results and Databricks execution notes | Historical subset; not full archive |
| Local I2 Kafka | Local broker, producer/consumer docs, ten-row run | Does not demonstrate Spark/Databricks integration |
| I4/I5 | Component validation docs and an integrated CI run | CI did not execute the whole real-data Docker stack |
| Kafka native / Spark pilot | Local fixtures and a versioned 1,000-row Databricks report | Transport offsets not independently verified |
| 124M historical archive | Preparation/experiment documentation | Not evidence that the archive was processed |

## Data identities and quality

The pilot distinguishes source hash and row ordinal, event identity, transport identity (cluster/topic/partition/offset), load ID, and normalized business key. These IDs answer different questions. A successful Kafka producer ACK does not prove Delta persistence; a downstream row-count match does not prove which offsets were consumed. The evidence must preserve both source coverage and transport lineage.

## Operational and security boundaries

- Use new pilot targets and checkpoints; do not overwrite I1 tables or reuse checkpoint state across sources or topics.
- Keep credentials in approved secret configuration; do not print or commit them.
- Do not expose a local Kafka broker to the public internet to bridge a Databricks network restriction.
- Keep raw CSV files, real exported JSON, SQLite state, offsets, checkpoints, and logs out of Git unless explicitly reviewed for privacy and licensing.
- Direct Spark Kafka and Lakeflow Connect are alternatives with different failure semantics; do not deploy both to the same destination.
- The current documentation does not establish production deployment, 24/7 operation, or full outage recovery.
