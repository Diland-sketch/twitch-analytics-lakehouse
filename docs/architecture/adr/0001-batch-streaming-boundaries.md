# ADR 0001: Keep batch analytics and replay monitoring as separate paths

- **Status:** Documents the current architecture in the release candidate
- **Date:** 2026-12-02 (retrospective documentation)
- **Scope:** I1 batch Lakehouse, I2/I4 Kafka replay, I5 monitoring UI
- **Evidence:** Current branch source tree, component runbooks, and dated validation reports

## Context

The repository contains two implemented data paths with different inputs, persistence systems, and operational goals. The batch path processes historical CSV data with Spark and Delta Lake. The local replay path publishes historical events to Kafka, processes them with Spark Structured Streaming, and persists monitor state in SQLite for Streamlit and API/UI reads. Treating them as one deployed system would overstate the connections between their outputs.

## Decision

Document and operate the historical Delta batch pipeline and local Kafka/Structured Streaming monitor as separate paths. Keep the shared project narrative clear about which run, dataset, branch, and sink backs each metric. Describe the Kafka-to-Databricks experiment as a separate pilot on its own branch until its transport lineage and release criteria are reviewed.

## Alternatives considered

The repository does not record a single formal decision meeting. These alternatives are identified retrospectively from the existing components and documentation:

- A single diagram and result set that presents batch Delta and local SQLite replay as one end-to-end execution.
- Replacing the local monitor with the Databricks pilot, despite the pilot’s independent scope and unverified offsets.
- Removing the streaming components from the portfolio because their cloud integration is incomplete.

## Rationale

The separation preserves the team’s implemented batch and streaming work while keeping their evidence boundaries visible. It avoids equating producer acknowledgements or downstream counts with verified transport offsets and prevents SQLite monitor metrics from being attributed to the Delta tables.

## Consequences and trade-offs

The architecture has multiple paths to explain and reproduce. Reports must retain branch, dataset, run, and sink context. The portfolio can demonstrate both batch engineering and stream processing, but cannot claim a unified production Lakehouse stream. The pilot needs additional transport-offset evidence before stronger integration claims are justified.

## Validation evidence and limitations

The repository contains dated batch, replay, and UI reports; this ADR adds no new execution result. The full approximately 124M-row archive is not reported as processed, and the Databricks pilot marks offset audit as not verifiable.
