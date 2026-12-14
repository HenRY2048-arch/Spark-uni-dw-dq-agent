[Simplified Chinese](README.md) | [English](README.en.md)

# CRT | Spark Streaming-Batch Unified Data Warehouse Data Quality Gate Diagnosis Agent

**A read-only diagnostic Agent built on a data trust chain, with an external-warehouse adapter layer.**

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
   ├─ Historical Case Memory (optional read-only tool)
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

- Gate, Runtime, Lineage, Semantic, Probe, and History evidence interfaces enter
  a single `EvidenceBundle`; reviewed historical cases are a separate
  SQLite/FTS5 memory tool and never become current Evidence;
- every Fact must reference concrete Evidence;
- raw Probe results are observations, not root causes; completed Probes are converted into citable facts;
- the LLM generates only candidate explanations and read-only check recommendations;
- a facts-only report is retained when the LLM fails;
- Markdown uses business language and terminology explanations, while machine references remain in JSON;
- every node has a PostgreSQL checkpoint;
- `run / pause / resume / cancel` are supported;
- an optional `search_history_cases` tool is available only inside `run_analysis`.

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
RUN_NAME="observation-normal-$(date +%Y%m%d-%H%M%S)"

TARGET_DT=auto \
DAYS=3 \
PROFILE=observation-normal \
RUN_NAME="$RUN_NAME" \
infra/scripts/run_observation.sh
```

The script builds the warehouse and Generator, restores Kafka, Redis, SeaweedFS, and Airflow, then runs the stream, Generator, batch layer, Verify, Gate, and observation artifacts.

Record these values from every run; the Agent uses them to bind one consistent set of
warehouse evidence:

```text
[observation] pipeline_run_id=<pipeline UUID>
[observation] resolved target_dt=<complete event day>
[GateApp] runId=gate-<id>
```

`RUN_NAME` is embedded in the Generator manifest filename. Use a new value for each
execution so input, Gate results, and lineage can be correlated later.

Spark task observation:

```text
Batch live UI          http://localhost:4040
Stream live UI         http://localhost:4041
Completed-task history http://localhost:18080
```

Start Trino after data has landed when a SQL query surface is needed:

```bash
bash infra/trino/up.sh
```

Start Cube:

```bash
docker compose \
  --profile cube \
  -f infra/docker-compose.yml \
  up -d --build cube
```

### 3. Configure and Run the Agent

#### 3.1 Initial setup

Run Agent commands from `crt-agent/`. Its `.env`, Skills, report directory, and
relative lineage paths are resolved from that working directory.

```bash
cd crt-agent
test -f .env || cp .env.example .env
uv sync --extra llm
uv run alembic upgrade head
uv run crt-agent semantic import
```

Configure SeaweedFS credentials, PostgreSQL/Trino/Airflow endpoints, and the LLM
provider in `.env`. With `CRT_AGENT_LLM_PROVIDER=none`, the Agent still produces a
facts-only report, but it creates no LLM Claims and cannot use the history tool.

Check the effective non-secret configuration and Gate semantics:

```bash
uv run crt-agent --help
uv run crt-agent run --help
uv run crt-agent config
uv run crt-agent semantic status
```

`semantic status` should list all nine active Gates. Normally,
`alembic upgrade head` and `semantic import` are needed only during initial setup,
after pulling migrations, or after changing the semantic catalog.

#### 3.2 Identifier meanings

| Identifier | Meaning | Source |
|---|---|---|
| `dt` | Complete event day being evaluated | `resolved target_dt` from the observation run, or `ops/run_manifest.dt` |
| Gate run ID | One GateApp execution, formatted as `gate-<12-char-id>` | GateApp output, `LATEST GATE run_id=...`, or `gate-report.json` |
| pipeline run ID | UUID linking Stream, Batch, Verify, Gate, and lineage | `run_observation.sh` output or `lineage/observed/pipeline_run_id=...` |
| Agent run ID | Persistent primary key for one Agent diagnosis | Chosen by you; generated automatically when `--run-id` is omitted |

They are not interchangeable:

```text
2026-12-15                            dt; not a timestamp
gate-628c7c07e2c6                     Gate execution identifier
ac3609b0-58e8-48ac-8663-2ee1015145f2  pipeline execution identifier
diagnose-20261215-01                  Agent diagnosis identifier chosen by the user
```

`--gate-run-id` is required. Always provide `--pipeline-run-id`; when omitted, the
CLI falls back to the Gate run ID, which normally cannot locate the observed lineage
for the actual pipeline.

When running Batch, Verify, and Gate manually instead of using the one-shot script,
fix one pipeline ID in the same shell. Otherwise each `run_warehouse.sh` invocation
may generate a different UUID:

```bash
export CRT_PIPELINE_RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
echo "$CRT_PIPELINE_RUN_ID"
```

#### 3.3 Recover upstream run context (skip to 3.4 to run the Agent)

Prefer the values printed at the end of the complete observation run. If that output
is no longer available, recover them as follows.

Recent pipeline runs:

```bash
cd /path/to/Community_Real_Time

find lineage/observed \
  -mindepth 1 -maxdepth 1 -type d -name 'pipeline_run_id=*' \
  -printf '%T@ %f\n' |
  sort -nr |
  head -5
```

The UUID is the text after `pipeline_run_id=`.

Recent Gate run and `dt`:

```bash
infra/scripts/run_shell.sh /opt/crt/infra/scripts/observe_warehouse.scala
```

Use the values from `LATEST GATE run_id=...` and `PARTITION STATUS dt=...`. You can
also query them from Trino/DBeaver:

```sql
SELECT run_id, dt, max(ts) AS latest_ts
FROM delta_lake.ops.run_manifest
GROUP BY run_id, dt
ORDER BY latest_ts DESC
LIMIT 10;
```

Spark application IDs associated with that pipeline:

```bash
PIPELINE_RUN_ID=ac3609b0-58e8-48ac-8663-2ee1015145f2

grep -hEo \
  '"spark_application_id"[[:space:]]*:[[:space:]]*"[^"]+"' \
  "lineage/observed/pipeline_run_id=$PIPELINE_RUN_ID/components"/*/status.json |
  sed -E 's/.*"([^"]+)"$/\1/'
```

Latest Generator manifest:

```bash
find RealTime/data_files/run_manifest \
  -maxdepth 1 -type f -name '*.json' \
  -printf '%T@ %p\n' |
  sort -nr |
  head -5
```

If you retained `RUN_NAME` from step 2, find it directly:

```bash
find RealTime/data_files/run_manifest -name "${RUN_NAME}*.json"
```

#### 3.4 Run one Agent diagnosis

The minimal command is shown below. `AGENT_RUN_ID` is your own persistent run key;
do not invoke `run` again with an existing ID. Use a new ID for a fresh diagnosis.

```bash
cd crt-agent

AGENT_RUN_ID="diagnose-$(date +%Y%m%d-%H%M%S)"

uv run crt-agent run \
  --run-id "$AGENT_RUN_ID" \
  --gate-run-id gate-<id> \
  --dt 2026-12-15 \
  --pipeline-run-id <pipeline-uuid>
```

#### 3.5 Option descriptions

```text
--run-id
  Agent diagnosis key. Auto-generated when omitted; an explicit value is easier to retain.

--gate-run-id
  Required. GateApp execution ID (gate-*), not a Gate rule ID.

--dt
  Required. Complete event day for the partition and Gate, formatted YYYY-MM-DD.

--pipeline-run-id
  UUID shared by Stream, Batch, Verify, Gate, and their observed-lineage files.

--generator-manifest-path
  Generator input manifest. Omitting it leaves Generator evidence missing or partial.

--spark-application-id
  Spark application ID; repeatable. Collect these from the pipeline's status.json files.

--airflow-dag-id / --airflow-run-id
  Only when the batch was actually scheduled by Airflow; not needed for manual run_warehouse.sh or other schedulers.

--include-airflow-task-logs
  Collect bounded failed-task logs; normally used with the Airflow identifiers above.

--stream-window-json
  Optional event-time/processing-time window JSON; no extra window assertion when omitted.

--focus-finding-id
  Optional Gate rule ID such as IV-1-03; repeatable to narrow analysis to selected Gates.

--requested-by
  Requester recorded in AgentCase; defaults to cli.
```

### 4. Inspect, Pause, Resume, and Cancel

```bash
uv run crt-agent status <run_id>
uv run crt-agent inspect <run_id>
uv run crt-agent pause <run_id>
uv run crt-agent resume <run_id>
uv run crt-agent cancel <run_id>
```

`run_id` is the Agent's own persistent primary key, not the Gate run ID. Continue a
run waiting for approval with `resume`; do not invoke `run` again with the same ID.
Use a new `run_id` for a fresh diagnosis.

When `--run-id` is omitted from `run`, the result JSON contains the generated value.
You can also inspect recent report directory names:

```bash
find local/reports \
  -mindepth 1 -maxdepth 1 -type d \
  -printf '%T@ %f\n' |
  sort -nr |
  head -10
```

Command purposes:

```text
status   Read-only run status from PostgreSQL
inspect  Show run, evidence index, and report metadata
pause    Request a pause after the current node completes
resume   Continue from the same checkpoint
cancel   Request cancellation after the current node completes
```

Reports are written to `crt-agent/local/reports/<run_id>/report.json` and
`report.md`; they are local artifacts ignored by Git.

Historical case management:

```bash
uv run crt-agent memory list
uv run crt-agent memory review <history_case_id> \
  --status reviewed \
  --reviewer henry \
  --summary "Human review conclusion"
uv run crt-agent memory search "orphan consume" --gate-id IV-1-03
uv run crt-agent memory usage <run_id>
```

A successful new Agent run automatically creates a candidate. Old reports can be
projected explicitly:

```bash
uv run crt-agent memory sync local/reports
```

`memory usage` returns every history-tool call made by one Agent run. An empty
array means no call was recorded, either because the LLM did not call the tool
or because the run never reached analysis; `returned_count=0` means it called
the tool but no compatible case was found.

`memory sync` restores each report's EvidenceBundle by `bundle_id` from
SeaweedFS, so object storage must be available before old reports can be
reprojected.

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

- Local run artifacts are written to
  `crt-agent/local/reports/<run_id>/report.json` and `report.md`; they are ignored
  by Git. Machine-readable evidence remains authoritative in SeaweedFS bundles
  and PostgreSQL indexes.

## Current Boundaries

- This is not an industry-standard implementation; many design tradeoffs may not be universally appropriate and are intended only as a reference architecture;
- the stream uses `foreachBatch` and has no Spark watermark;
- distributed deployment must be configured separately;
- a micro-batch boundary is not a complete event-time window;
- ODS retains Kafka replay duplicates; DWD deduplicates by `event_id`;
- non-zero V-02 differences may come from late data and changing input windows;
- Cube is a Probe query surface, not the source of truth for the main pipeline;
- only one Probe round is currently supported; `regenerate` stops the current query and does not rewrite it automatically;
- historical cases are retrievable only after human review; a candidate produced by the current run cannot be reused by that same run;
- the native history tool is currently supported by the OpenAI/DeepSeek-compatible adapter;
- LLM explanations require human assessment of semantic quality.

## Known or Unresolved Issues

- This project uses OpenLineage Spark 1.55.0. A short SQL execution can finish and
  be removed from Spark's `SQLExecution` map before the listener processes START,
  producing `ContextFactory: Query execution is null`. Version 1.55.0 includes
  the End-event `qe` fallback. Real run artifacts contain complete-without-start
  groups, while their COMPLETE events still carry inputs/outputs, confirming that
  the fallback path worked. The log may still repeat and does not mean the Spark
  execution failed;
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
