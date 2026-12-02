# Portfolio brief — Twitch Analytics Lakehouse

## Project title

**Twitch Analytics Lakehouse — Historical Batch Analytics and Kafka Replay Experiments**

## Short technical description

Academic data platform using Spark/PySpark, Databricks, and Delta Lake to process a historical Twitch interaction dataset through Bronze, Silver, and Gold. Separate branches contain local Kafka replay and monitoring with Spark Structured Streaming, SQLite, FastAPI, and React, plus an experimental 1,000-row Kafka-to-Databricks pilot.

## Descripción para LinkedIn (español)

Desarrollé en equipo un Lakehouse académico para analizar un conjunto histórico de interacciones de Twitch con Spark, Databricks y Delta Lake, organizado en capas Bronze, Silver y Gold. También trabajamos en una ruta separada de replay con Kafka y Spark Structured Streaming, y en un piloto acotado que evalúa el procesamiento hacia Delta. La documentación diferencia resultados por rama y ejecución: el piloto remoto registra 1.000 filas con conciliaciones persistidas, pero no permite verificar los offsets de Kafka ni afirmar una integración productiva en tiempo real.

## LinkedIn description (English)

Built, with an academic team, a Lakehouse for historical Twitch interaction data using Spark, Databricks, and Delta Lake across Bronze, Silver, and Gold. The project also includes a separate Kafka and Spark Structured Streaming replay path and a bounded pilot for processing into Delta. Documentation scopes results by branch and run: the remote pilot report records 1,000 rows with persisted reconciliations, but Kafka offsets were not verifiable and no production real-time integration is claimed.

## CV bullets

- Built a Spark/PySpark Medallion pipeline in Databricks for a historical Twitch interaction dataset, with Delta Bronze, quality-checked Silver, and aggregated Gold outputs.
- Contributed to Kafka replay and stream-processing experiments, including explicit source IDs, data-quality checks, and distinct local SQLite and Databricks paths.
- Documented a bounded 1,000-row Databricks Kafka pilot with persisted Silver/Gold reconciliation; the evidence does not verify Kafka offsets or full-dataset processing.

## Technologies

Apache Spark, PySpark, Databricks Free Edition, Delta Lake, Apache Kafka, Spark Structured Streaming, Python, Docker Compose, SQLite, FastAPI, React, TypeScript.

## Evidence-backed results

- Historical batch run reported 3,051,733 interactions, 162,625 streamers, and 95,887,110 estimated minutes. These are team-reported metrics for a specific dataset/run.
- A separate remote pilot report records 1,000 Bronze/Silver rows, 1,000 Gold interactions, and persisted checks marked PASS.
- Pilot evidence marks offset audit as not verifiable.
- The 124M-row dataset archive was not reported as processed.

See the [architecture guide](docs/architecture/overview.md), [integrated test report](docs/validacion_integrada.md), [remote pilot evidence](docs/evidence/kafka_b7_r001_remote.json), and [local pilot evidence](docs/evidence/kafka_pilot_local_validation.json).

## Contribution and branch boundaries

The GitHub repository has multiple contributors and milestone branches. This documentation branch is based on `codex/kafka-databricks-bronze-pilot`; the public `main` branch remains an initial snapshot. Claims about individual ownership should be tied to specific commits or tasks. Do not present the full team's project as individual employment experience.

## Interview prompts

1. Why separate event identity, transport identity, and business key?
2. What does Kafka producer acknowledgement establish, and what does it not establish?
3. How would you prove source coverage across Kafka offsets and persisted Delta rows?
4. Why keep local SQLite monitoring separate from Databricks Delta analytics?
5. How should invalid historical events and replays be handled idempotently?
6. Why are estimated minutes not the same as viewer watch time?
7. What evidence would be required before claiming full-dataset processing or production streaming?
