# Twitch release branch audit and integration plan

**Snapshot date:** 2026-12-02. This document is a branch and evidence inventory, not a merge approval.

## Branch matrix

| Branch | Tip | Relationship / scope | Tests and evidence | Proposed treatment |
|---|---|---|---|---|
| `main` | `9e22dc7` | Initial README snapshot; 0 ahead baseline | No meaningful implementation evidence in this branch | Keep as historical starting point until release path is reviewed |
| `desarollo` | `dfb31e5` | Consolidated I1–I5 development line; 37 commits ahead of main | Dated CI report: 48 passing, one Docker-dependent I4 test omitted | Candidate integration destination after existing milestone PR review |
| `feat/i1-spark-medallion` | `7e663f3` | Batch Bronze/Silver/Gold implementation; five commits ahead of main | Historical Databricks result and Spark tests | Preserve commits through its existing ancestry |
| `feat/i2-kafka-integration` | `37d85f0` | Local Kafka producer/consumer contribution | Early local replay evidence | Preserve as I4 lineage; existing PR #1 targets I1 |
| `feat/i3-analytics-dashboard` | `11dbc81` | Gold analytics and dashboard SQL | 22 local Spark tests reported; live Databricks dashboard acceptance remained pending | Keep dashboard completion distinct from implemented SQL |
| `feat/i4-twitch-live-monitor` | `5afba7e` | Local Kafka → Spark Structured Streaming → SQLite → Streamlit | 100-event E2E reported; 11 container tests, with branch-specific host omissions noted | Preserve as separate local streaming component |
| `feat/i5-react-live-experience` | `6d2a65b` | FastAPI/React UI over I4 snapshots | API/UI tests and 100-event browser evidence reported | Preserve I4 dependency and ancestry |
| `codex/release-candidate-sustentacion-20261122` | `d517494` | Four commits beyond desarollo; release checks and local read-only/UI hardening | Candidate report records 80 local tests across components and a successful 100-event run; Gold/Databricks acceptance still pending | Baseline for this independent release branch |
| `experimental/full-dataset-124m` | `d3a5358` | Seven commits ahead of desarollo; full-archive experiments | Prefix/preparation evidence only; not 124M end-to-end processing | Keep as experiment; do not fold into v1 |
| `codex/kafka-databricks-bronze-pilot` | `754f0dc` | Twelve commits ahead of desarollo and four behind the candidate; experimental integration | Local contracts/fixtures and a separate 1,000-row remote Delta report; 14 reconciliation checks, offsets not verifiable | Review as independent optional pilot after v1; do not describe as production |
| `docs/portfolio-professionalization` | `826f93b` | Initially 55 commits ahead of main (pilot + six docs commits); the PNG asset and two README review commits bring the current docs branch to 58 ahead | README, architecture, ADR, portfolio summary, SVG and 2× PNG | Keep documentation isolated from code integration |
| `codex/twitch-scale-50m` | `3fc1a6a` | Seventeen commits beyond desarollo; 50M preparation/scale path | Reports validate 50M prepared fragments; remote 50M processing not completed | Do not integrate until data rights, cost and output controls are reviewed |
| `docs/validacion-streaming` | `cd0caa3` | One docs commit ahead and 30 behind desarollo | Separate streaming guide/evidence summary | Mine for useful docs; do not merge as a replacement for current runbooks |

Existing PRs remain open and target different milestone branches: #1 I2→I1, #2 I3→I1, #3 I4→I2, #4 I5→I4, #5 streaming docs→I4, #6 release candidate→desarollo, #7 pilot→experimental, and #8 scale→pilot. This branch does not retarget or duplicate them.

## Component classification

| Category | Relevant branches / files | Evidence and acceptance boundary |
|---|---|---|
| Consolidated batch implementation | I1, I3, `desarollo`, release candidate; `twitch_lakehouse/`, notebooks 00–10 | Historical 3.05M run; dashboard and final Gold export acceptance remain separate |
| Kafka local | I2; `kafka/` | Producer/consumer and local topic replay; early run is not Spark integration |
| Spark Structured Streaming | I4; `live_monitor/` | Local replay into SQLite, with checkpoints/run identity; not Delta-backed |
| Monitor / API / frontend | I4/I5; `live_monitor/`, `audience_experience/` | Streamlit and React views over local SQLite snapshots |
| Full dataset experiments | `experimental/full-dataset-124m` | Preparation/prefix experiments; do not claim all archive rows processed |
| Kafka–Databricks pilot | `codex/kafka-databricks-bronze-pilot`; `kafka_ingest/`, notebooks 21–25, pilot bundle | 1,000 remote rows and persisted reconciliation report; offset audit is not verifiable |
| Portfolio documentation | `docs/portfolio-professionalization` | Based on pilot, adds six documentation commits plus later PNG asset commit |
| Config/workflows | `.github/workflows/`, `bundles/`, `deploy/`, Compose files | Tests are branch-filtered; external resource declarations require operator action |
| Scale workflow | `codex/twitch-scale-50m`, `bulk-scale.yml` | Local test workflow; large input preparation may incur data movement/storage costs |

## Workflow, secrets, data, and operational review

- The release candidate's integrated CI runs local tests and fixtures on push/PR to `desarollo`, with a manual dispatch option. It does not deploy Databricks resources.
- The full-dataset and Kafka pilot workflows are scoped to their experimental branches and exercise compile/unit/fixture checks. They do not submit remote jobs from Actions.
- The 50M workflow runs local checks; the PowerShell production-scale runner can initiate Kafka publishing and requires a separate human-operated path.
- The Kafka-native Lakeflow bundle contains a serverless, continuous, preview pipeline declaration against a workspace catalog/schema. Merely storing the bundle does not create resources; deploying it can.
- The pilot job JSON uses placeholders and a secret-scope name, not a literal credential. No live token/credential was found in the reviewed release/pilot configuration snapshot.
- Keep source archives, local SQLite/Delta data, checkpoints, and generated logs out of Git. Confirm dataset redistribution terms before publishing extracts. Avoid committing absolute personal paths.
- Existing Compose services bind local UI ports to loopback; no public Kafka exposure is required.
- Do not run deployment, bulk ingestion, remote job, or destructive cleanup workflows as part of review.

## Incremental integration plan

1. Review the existing milestone PRs and their current bases with the contributing team. Preserve each branch’s commits and authorship; do not squash or rebase shared lines.
2. Resolve the existing candidate PR #6 into `desarollo` first, including its explicit manual Gold/Databricks acceptance checklist. This release branch is based on that exact candidate commit.
3. After #6 and component PR states are resolved, open one consolidated code PR from the agreed `desarollo` release tip to `main`. Keep data-intensive experiments out of that PR.
4. Review the 1,000-row pilot PR #7 on its current experimental base, inspect workspace isolation and offsets, and merge only into `experimental/full-dataset-124m` if accepted. Reconcile any shared `desarollo` commits before considering an optional follow-up from the pilot into a later release.
5. Keep the 50M scale PR #8 separate and exclude it from v1 until source rights, cost, compute scope, and proof-of-processing are accepted.
6. Publish the portfolio documentation only after the implementation base and its evidence are reconciled. This branch is a prepared release workspace, not a merge authorization.

No PR is opened from this branch yet: the existing #6 already proposes the same candidate code line into `desarollo`, and an additional PR would duplicate that integration step.
