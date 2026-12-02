# Portfolio brief — Twitch Analytics Lakehouse

## Project title

**Twitch Analytics Lakehouse — Historical Batch Analytics and Kafka Replay**

## Short technical description

Academic data engineering case study combining a Spark/PySpark and Delta Lake batch warehouse with separate Kafka/Spark Structured Streaming replay and local monitoring components. A bounded Kafka-to-Databricks pilot is documented on a separate experimental branch.

## Descripción para LinkedIn (español)

Participé con mi equipo en la construcción de un Lakehouse académico para analizar interacciones históricas de Twitch con Spark, Databricks y Delta Lake en capas Bronze, Silver y Gold. El resultado batch reportado procesa 3.051.733 registros y calcula métricas por streamer. También contribuimos a una ruta independiente de replay con Kafka y Spark Structured Streaming, monitorizada mediante SQLite, FastAPI y React. Un piloto separado evaluó Kafka hacia Delta sobre 1.000 filas, con controles persistidos y offsets no verificables.

## LinkedIn description (English)

Contributed with an academic team to a Lakehouse for historical Twitch interaction analytics using Spark, Databricks, and Delta Lake across Bronze, Silver, and Gold. The reported batch run processed 3,051,733 records and produced streamer-level metrics. We also built a separate Kafka and Spark Structured Streaming replay path monitored through SQLite, FastAPI, and React. A separate 1,000-row pilot evaluated Kafka-to-Delta processing with persisted checks; transport offsets were not verifiable.

## CV bullets

- Contributed to a Databricks Spark/PySpark Medallion pipeline for historical Twitch interactions, with Delta Bronze, quality-checked Silver, and aggregated Gold outputs.
- Built and validated components of a local Kafka replay and Spark Structured Streaming monitor using SQLite, Streamlit, FastAPI, and React.
- Documented a separate 1,000-row Databricks pilot with persisted reconciliation checks, keeping transport-offset limitations explicit.

## Technologies

Apache Spark, PySpark, Databricks Free Edition, Delta Lake, Apache Kafka, Spark Structured Streaming, Python, Docker Compose, SQLite, FastAPI, React, TypeScript.

## Competencies demonstrated

Medallion architecture, batch data engineering, streaming replay, event identity, data-quality checks, persistence reconciliation, local observability, test evidence, technical documentation, branch and release management.

## Evidence-backed results

- Historical batch report: 3,051,733 interactions, 162,625 streamers, and 95,887,110 estimated minutes. The metric is derived from intervals and is not observed watch time.
- Local replay report: 100 historical events reconciled across Kafka, Spark Structured Streaming, SQLite, and the monitor UI.
- Integrated CI report for a dated revision: 48 tests passed; one Docker-dependent I4 test was skipped.
- Separate Databricks pilot report: 1,000 rows with 14 persisted reconciliation controls marked PASS; offset audit is not verifiable.
- The 124M archive has not been reported as processed.

## Contribution boundaries

Team project with contributions spread across milestone branches. Diland López, Anghela Gómez, and Iván Güette are among the contributors recorded in the repository. Tie individual implementation claims to specific commits or task records; do not present the full team result as individual employment experience.

## Architecture and evidence

- [Architecture guide](docs/architecture/overview.md)
- [Integrated validation report](docs/validacion_integrada.md)
- [Release candidate dossier](docs/entrega_final/CIERRE_20261122.md)
- [Experimental pilot evidence on its own branch](https://github.com/Diland-sketch/twitch-analytics-lakehouse/blob/codex/kafka-databricks-bronze-pilot/docs/evidence/kafka_b7_r001_remote.json)

## Interview prompts

1. Why are source identity, Kafka transport offsets, and business keys separate?
2. What does producer acknowledgement establish, and what remains unknown without offset audit?
3. Why keep local SQLite monitoring separate from the Delta Lakehouse?
4. How would you prove source coverage across Kafka offsets and persisted Delta records?
5. Why are estimated minutes not equivalent to viewer watch time?
6. What validation would be required before a production streaming claim?
