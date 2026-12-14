[Simplified Chinese](README.md) | [English](README.en.md)

# CRT | Spark Streaming-Batch Unified Data Warehouse Data Quality Gate Diagnosis Agent

**A batch-stream unified data warehouse for social-media user behavior, paired with a read-only diagnostic Agent built on a data trust chain and an external-warehouse adapter layer.**

**For external warehouse adaptation, see `crt-agent-adapter/README.md`.**

The Generator simulates causal business behavior, Kafka carries user events, Delta provides the final batch-side facts, Gate determines whether those facts can be trusted, and the CRT Agent explains failures, identifies missing evidence, and performs bounded additional checks.

![Java](https://img.shields.io/badge/Java-11-orange?logo=openjdk&logoColor=white)
![Scala](https://img.shields.io/badge/Scala-2.12.18-red?logo=scala&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2.1-00A8E1)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-4.1.0-231F20?logo=apachekafka&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.10.5-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Trino](https://img.shields.io/badge/Trino-475-DD00A1?logo=trino&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Stack-DC382D?logo=redis&logoColor=white)
![SeaweedFS](https://img.shields.io/badge/Storage-SeaweedFS-4B8BBE)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![LangGraph](https://img.shields.io/badge/LangGraph-0.6.11-1C3C3C)
![Cube Core](https://img.shields.io/badge/Cube_Core-1.8.34-6A35FF)
![DuckDB](https://img.shields.io/badge/DuckDB-1.5.6-FFF000?logo=duckdb&logoColor=black)
![Docker Compose](https://img.shields.io/badge/Docker_Compose-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-yellow.svg)

## Data Trust and Quality Gate Diagnosis

CRT separates facts, trust, and interpretation:

```text
Business facts       Generator + groundtruth       What originally happened
Warehouse facts      Delta DIM / DWD / DWS         What the warehouse calculated
Data trust           Gate + trust artifacts        Whether the result can be used
Agent interpretation Evidence + Facts + LLM        Why, what is missing, what to check next
```

The CRT Agent cannot override the first three layers. It does not recompute Gates, modify Delta data, rerun Airflow, or present lineage or LLM speculation as a confirmed root cause.

## End-to-End Overview

```text
Generator
   │
   ├─ content_events ─────► Kafka ─────► ODS/events
   │                                      ├─ streaming approximation
   │                                      └─ batch DIM/DWD/DWS
   │
   └─ content_groundtruth ► Kafka ─────► ODS/groundtruth
                                          └─ attribution reconciliation

DWS + Verify
   │
   ▼
Nine Gate rules
   ├─ run_manifest
   ├─ partition_status
   └─ gate-report.json / markdown
   │
   ▼
CRT Agent
   ├─ EvidenceBundle
   ├─ SemanticContext
   ├─ FactSheet
   ├─ Skill + Sufficiency
   ├─ Cube/DuckDB Probe
   ├─ LLM Claims
   └─ Validated Report
```

## Focus: CRT Agent

CRT Agent is an independent read-only diagnostic service. By default, one complete Gate run is treated as one Case.

```text
START
  │
  ▼
create_case
  ▼
collect_evidence
  ▼
prepare_semantic_context
  ▼
build_fact_sheet
  ▼
resolve_skills
  ▼
assess_sufficiency
  │
  ├─ facts_only / stop ───────────────┐
  │                                   │
  ├─ analysis_ready → run_analysis    │
  │                    → validate     │
  │                                   │
  └─ needs_probe → run_probes         │
                   → rebuild facts    │
                   → reassess         │
                                      ▼
                                render_report
                                      ▼
                                persist_result
                                      ▼
                                     END
```

Key Agent constraints:

- Gate, Runtime, Lineage, Semantic, Probe, and History evidence enter a single `EvidenceBundle`;
- every Fact must reference concrete Evidence;
- raw Probe results are observations, not root causes; completed Probes are converted into citable facts;
- the LLM generates only candidate explanations and read-only check recommendations;
- query generation, sample assessment, and Claim generation use provider JSON mode and strict response contracts;
- mechanical validation checks references, dataset permissions, and forbidden actions;
- a facts-only report is retained when the LLM fails;
- Markdown uses business language and terminology explanations, while machine references remain in JSON;
- every node has a PostgreSQL checkpoint;
- `run / pause / resume / cancel` are supported;
- open-ended Text2SQL is not allowed.

### Controlled Cube Probe

```text
Diagnostic evidence gap
  → Probe Capability
  → LLM generates Cube Query JSON
  → Cube validates members and compiles SQL
  → DuckDB queries Delta through SeaweedFS
  → sample schema check
  → LLM semantic assessment of the sample
  → human approval
  → final read-only query
  → PROBE Evidence
  → deterministic Probe facts and distributions
  → FactSheet / Claims
```

The LLM never accesses physical SQL, table paths, or the DuckDB execution interface. Cube owns semantic members and access policy. DuckDB only executes the compiled query.

After a Probe returns, code calculates row counts, user/session/content coverage, and time distributions instead of leaving data-derived statistics to the model.

## Quick Start

Prerequisites: Docker Compose, JDK 11, Maven, Python 3.11, and `uv`.

### 1. Prepare Local Configuration and Runtime Dependencies

```bash
cd /path/to/Community_Real_Time
cp infra/seaweedfs/s3.example.json infra/seaweedfs/s3.json
mvn -s RealTime/settings.xml \
  -f infra/jars/pom.xml \
  -B dependency:copy-dependencies \
  -DoutputDirectory="$PWD/infra/jars"
```

### 2. Run the Complete Observation Pipeline

```bash
TARGET_DT=auto \
DAYS=3 \
PROFILE=observation-normal \
infra/scripts/run_observation.sh
```

The script builds the warehouse and Generator, restores Kafka, Redis, SeaweedFS, and Airflow, then runs the stream, Generator, batch layer, Verify, Gate, and observation artifacts.

Spark observation endpoints:

```text
Batch live UI          http://localhost:4040
Stream live UI         http://localhost:4041
Completed-task history http://localhost:18080
```

The History Server starts with the base environment. Event logs from batch jobs, stream jobs, and spark-shell are retained for seven days.

Start Trino after data has landed when a SQL query surface is needed:

```bash
bash infra/trino/up.sh
```

Start Cube when controlled Probes are needed:

```bash
docker compose \
  --profile cube \
  -f infra/docker-compose.yml \
  up -d --build cube
```

### 3. Configure and Run the Agent

```bash
cd crt-agent
cp .env.example .env
uv sync --extra llm
uv run alembic upgrade head
uv run crt-agent semantic import
```

Fill in SeaweedFS credentials and the required LLM provider in `.env`. For offline operation, keep `CRT_AGENT_LLM_PROVIDER=none`; the Agent still produces a facts-only report.

Run a complete diagnosis:

```bash
uv run crt-agent run \
  --run-id run-example \
  --gate-run-id gate-d81d625bd400 \
  --dt 2026-11-20 \
  --pipeline-run-id pipeline-xxx \
  --generator-manifest-path ../RealTime/data_files/run_manifest/observation-xxx.json \
  --airflow-dag-id crt_daily_batch \
  --airflow-run-id manual__2026-11-20
```

Common runtime-context options:

```text
--spark-application-id      Spark application; repeatable
--generator-manifest-path   Generator run manifest
--include-airflow-task-logs Collect bounded failed-task logs
--stream-window-json        Streaming event-time windows
--focus-finding-id          Analyze only a specified Gate Finding
```

### 4. Inspect, Pause, Resume, and Cancel

```bash
uv run crt-agent status <run_id>
uv run crt-agent inspect <run_id>
uv run crt-agent pause <run_id>
uv run crt-agent resume <run_id>
uv run crt-agent cancel <run_id>
```

`run_id` is the persistent primary key. A run waiting for approval must be continued with `resume` from its existing checkpoint; do not invoke the same `run` command again. Use a new `run_id` to restart from scratch.

Reports are written to `crt-agent/local/reports/<run_id>/` and are local artifacts ignored by Git.

### 5. Cube Probe Acceptance

```bash
uv run crt-agent cube-meta
uv run crt-agent cube-query ../infra/cube/examples/consume_pairing_orphans.json
```

After a Probe reaches human approval:

```bash
uv run crt-agent resume <run_id> \
  --probe-decision approve \
  --reason "sample matches diagnostic intent"
```

Other decisions:

```text
--probe-decision reject
--probe-decision regenerate
```

## Core Data and Validation

```text
ODS
  events / groundtruth

DIM
  user / item / edge

DWD
  exposure / click / consume / interaction
  relation / publish / session

DWS
  funnel_hourly / channel_hourly / content_daily
  author_daily / relation_daily / session_daily
  user_daily / quality_daily / position_daily
  retention_daily / cold_start_daily

Verify
  attribution / heat

Gate
  DR input readiness
  IV internal invariants and cross-layer conservation
  RC independent-source reconciliation
```

Current nine Gate v2 rules:

```text
DR-1-01  Target-day ODS is non-empty
IV-1-01  Exposure-batch expansion is conserved
IV-1-02  Click/interaction source chains are closed
IV-1-03  enter/leave consumption records are paired
IV-1-04  DWD business keys resolve to dimensions
IV-2-01  DWS funnel counts match DWD facts
IV-2-03  Author exposure counts are conserved
RC-2-01  Attribution matches groundtruth
RC-2-02  Stream and batch heat reconcile at the same anchor
```

## Repository Layout

```text
RealTime/      User-behavior Generator
src/           Spark batch/stream warehouse and Gate
infra/         Docker, Airflow, Trino, Cube, observation
lineage/       planned / observed lineage
crt-agent/     Python LangGraph diagnostic Agent
```

Primary Agent entry points:

```text
crt-agent/src/crt_agent/contracts/
crt-agent/src/crt_agent/evidence/
crt-agent/src/crt_agent/facts/
crt-agent/src/crt_agent/analysis/
crt-agent/src/crt_agent/workflow/
crt-agent/src/crt_agent/service/
```

## Example Output

- A preliminary tested example is available at `runs/case-88d46b55bab54036/reports/run-20261210-probe-v11/report.json` and `runs/case-88d46b55bab54036/reports/run-20261210-probe-v11/report.md`.

## Current Boundaries

- This is not an industry-standard implementation; many design tradeoffs may not be universally appropriate and are intended only as a reference architecture;
- the stream uses `foreachBatch` and has no Spark watermark;
- distributed deployment must be configured separately;
- a micro-batch boundary is not a complete event-time window;
- ODS retains Kafka replay duplicates; DWD deduplicates by `event_id`;
- non-zero V-02 differences may come from late data and changing input windows;
- Cube is a Probe query surface, not the source of truth for the main pipeline;
- only one Probe round is currently supported; `regenerate` stops the current query and does not rewrite it automatically;
- LLM explanations require human assessment of semantic quality.

## Known or Unresolved Issues

- This project uses OpenLineage-spark_2.12 1.55.0 for lineage construction. It is highly likely to encounter an error similar to the following during runtime: `26/12/14 03:11:59 ERROR ContextFactory: Query execution is null: can't emit event for executionId 30`. This issue has also been referenced in the official OpenLineage issues. The known fallback approach is as follows: when `SparkListenerSQLExecutionEnd` is triggered, the `qe` carried by the End event will be read via reflection, which is then used to generate the COMPLETE event along with its inputs and outputs. There is no clear test result yet to confirm whether this fallback mechanism works as expected in the project;
- A report may distinguish between Gate-run artifact integrity `complete` and the full EvidenceBundle status `partial`. This means Gate, Probe, and Facts are correct while runtime lineage evidence is incomplete;
- LLM behavior and provider-specific support differ. Output modes and provider capabilities require validation. The initial example referenced by this README used `deepseek-flash`.

## Validation

```bash
cd crt-agent
./scripts/check.sh
```

This covers unit tests, Ruff, mypy, and LangMigrate checks.

## License

This project is licensed under the [MIT License](LICENSE).
