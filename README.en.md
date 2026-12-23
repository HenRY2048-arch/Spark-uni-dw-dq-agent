[Simplified Chinese](README.md) | [English](README.en.md)

# CRT | Spark Streaming-Batch Unified Data Warehouse Data Quality Gate Diagnosis Agent

**A read-only downstream Agent consumes warehouse-side evidence and data-quality gate results built with Spark DataFrames; when needed, it generates Probes whose controlled SQL queries run only after human approval to support diagnosis.**

**For external warehouse adaptation, see `crt-agent-adapter/README.md`.**

![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2.1-00A8E1)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-4.1.0-231F20?logo=apachekafka&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.10.5-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Trino](https://img.shields.io/badge/Trino-475-DD00A1?logo=trino&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Stack-DC382D?logo=redis&logoColor=white)
![SeaweedFS](https://img.shields.io/badge/Storage-SeaweedFS-4B8BBE)
![Cube Core](https://img.shields.io/badge/Cube_Core-1.8.34-6A35FF)
![DuckDB](https://img.shields.io/badge/DuckDB-1.5.6-FFF000?logo=duckdb&logoColor=black)
![License](https://img.shields.io/badge/License-MIT-yellow.svg)

## Test Results

`Gate-only` refers to the LLM output mode that reads only the Data Quality Gate result.
`Full Agent` refers to the LLM output mode that reads the Data Quality Gate result, the complete/partial evidence bundle, and controlled SQL query results when needed.
Each of the four scenarios was run once from a clean baseline.

### Overview

| Case | Injection | Gate Result | Probe | Gate-only Summary | Full Agent Summary |
|---|---|---|---|---|---|
| Data anomaly corruption/drop | `drop=295`, `invalid_json=111`, `missing_field=100`, `invalid_enum=126`, `wrong_type=132` | `blocked` | Approved `cube.consume_pairing_orphans` | Multiple blocked checks may jointly explain the attribution recall of 0.941 | After approving Probe, 63 unpaired consume records were observed; missing ingress, key mismatch, and processing filter cannot be distinguished |
| Duplicate data replay | `duplicate=957` | `pass` | Not triggered | All 9 checks passed; no supported fault found | Passed; notes that the stopped Spark-shell may leave actual-lineage coverage incomplete |
| Severe event-time disorder | `chaos_out_of_order_events=2929` | `blocked` (`IV-1-03`, `orphan=129`) | Approved `cube.consume_pairing_orphans` | The 129 orphans may come from unmatched consume associations | Samples are spread across 11 hours; combined with 2,929 injected out-of-order events, proposes the candidate explanation that enter events arrived later than leave events |

### LLM Outputs

LLM statements and recommendations below are preserved verbatim in Chinese.

| Case | Output Type | Gate-only LLM | Full Agent LLM |
|---|---|---|---|
| Data anomaly corruption/drop | `Assessment` | Gate overall=blocked：IV-1-02有103条点击/互动无法回查曝光批次；IV-1-03 orphan=63且dwd_consume=741≠matched=724；IV-1-04有5个不可解析DISTINCT业务键；RC-2-01 matched=232/255、missing=15、recall≈0.941，均未达阈值。<br><br>DWS层IV-2-01/IV-2-03通过：曝光8068、点击945、消费741、互动215均与DWD计数一致，作者曝光加总8068=DWD曝光；RC-2-02为pass_with_limitations，max_rel_diff=0.5、null行=0而阈值rel_diff<=1e-9。 | 本次数据可信检查执行完整：目标日事件可读、曝光展开、漏斗总量和作者曝光汇总均通过；但点击互动回溯、内容消费配对、业务维度解析和归因对账存在阻断项，热度对账仅带限制通过，因此下游结果不能视为无限制可信。<br>Limitation: 这是对权威检核结果的汇总评估，不是根因确认；对任务实际读取和写出数据的记录仍不完整，无法据此排除链路读取覆盖问题。<br><br>已批准的只读抽查显示，63条“未配对消费记录”（用户离开内容时，没有找到同一用户在同一会话中更早进入该内容的记录）分布在12个时段，涉及53个用户、60个会话、55个内容；最集中时段有10条。该样本只说明现象，不能单独解释原因。<br>Limitation: 仅代表受控样本，不能外推到全量或据此判断迟到、缺失或键不一致；该检查已完成，不宜重复执行。 |
| Data anomaly corruption/drop | `Hypothesis` | DWD层的103条不可回查曝光批次链接、63条orphan消费和5个不可解析业务键，可能共同导致verify/attribution仅matched=232/255、missing=15、recall≈0.941，未达match≥0.99；报告未给出这些计数间的行级重叠。 | 部分未配对消费记录可能来自进入记录未在目标日可用、同一用户会话内容的键不一致，或处理过程未保留可配对记录；现有事实尚不能在三者间区分。<br>Limitation: 尚未获得可区分输入缺口、键不一致或处理过滤的进一步证据；不能推断上游业务为何产生异常数据。 |
| Duplicate data replay | `Assessment` | Gate 报告整体状态为 pass，未发现可支持的故障判断：9 项检查全部通过，曝光展开 8433=Σitems，funnel 与 DWD 数量一致，归因 recall=1.0 且 missing=0，热度相对差异为 0。 | 九项数据可信检查均通过：曝光展开、点击互动溯源、消费配对、维度解析、漏斗与作者汇总守恒，以及归因和热度对账均有通过结果，未发现链路内部数量或解析异常。<br>Limitation: 通过检查仅表示未发现对应运行正确性异常，不等于确认根因。<br><br>流批作业、校验、Gate 和 shell 的 Spark 应用均完成；实际血缘（本次任务实际读取和写出了哪些数据）覆盖 ODS 到 DWD、DWS、语义层及 verify，支持链路正常产出的解释。<br>Limitation: 运行完成状态只支持产出过程，不单独证明所有未记录路径均不存在。 |
| Duplicate data replay | `Hypothesis` | — | 现有事实不足以确认已停生产端未覆盖的输入输出不影响链路，完整血缘覆盖仍可能有缺口；证据包部分完整与 shell 生产端已停相符。<br>Limitation: 缺少该生产端的实际输入输出记录，不能据此推断数据异常或作业失败。 |
| Severe event-time disorder | `Assessment` | 本次 Gate run 总体为 blocked，唯一 blocked 项是 IV-1-03：leave=770、matched=641、orphan=129、dwd_consume=641，未满足 orphan=0 且 dwd_consume=matched 的阈值。<br><br>除 IV-1-03 外其余 Gate 均通过：曝光、点击、消费、互动在 DWS 漏斗中与 DWD 对齐，作者曝光加总与 DWD 一致，归因召回为 1.0 且 missing=0。 | 权威判定：本次数据可信检查运行完整，九项检查中仅内容消费配对检查未通过；770 条离开内容记录中 641 条找到更早的进入记录，129 条为未配对消费记录（离开内容时在同会话找不到更早进入该内容的记录），消费明细 641 条与匹配数一致，其余曝光、点击、互动、聚合守恒与对账检查均通过。<br>Limitation: Gate 结果是权威结论，仅说明检查项通过与阻断，不等同于具体成因确认。<br><br>已完成的只读抽样显示，129 条未配对记录分散在 11 个小时、涉及 109 个用户与 91 个内容，最集中时段仅 15 条；各 Spark 作业均为完成状态、维度解析检查通过。这削弱了集中在日界截断或单一键集中错配的解释，但样本只给汇总分布，仍无法区分进入缺失、乱序或配对键差异。<br>Limitation: 抽样只覆盖未配对记录汇总分布，不含逐条配对键与时间顺序；作业完成不等于数据内容正确。 |
| Severe event-time disorder | `Hypothesis` | 129 条 orphan 可能来自 leave 记录与可用曝光/消费批次之间的关联未命中，而已匹配的 641 条消费正常进入下游；该未命中单独触发了阻断。 | 候选解释之一：生成端运行记录显示本次注入 2929 条乱序事件，与未配对记录在 11 个小时内较均匀分布、覆盖大量用户和会话的特征相容，即进入事件存在但时间晚于离开事件；另一种可能是对应进入事件未落湖或被过滤。现有证据无法区分。<br>Limitation: 乱序注入与未配对分布在时间范围上相容，但未建立逐条对应关系；不能据此排除进入事件缺失或配对键差异。 |

### Full Agent Check Recommendations

| Case | Check Recommendations |
|---|---|
| Data anomaly corruption/drop | `inspect_record`: 只读抽查明细记录（门禁 IV-1-02）：抽查无法回查曝光批次的点击和互动记录，核对用户、会话、批次三类业务键是否与曝光记录一致，以判断是关联键不一致还是曝光引用缺失。<br><br>`inspect_record`: 只读抽查明细记录（门禁 IV-1-04）：抽查无法匹配内容维或用户维的业务键，确认是不存在的键值还是维表覆盖缺口，为维度解析阻断提供可核对样本。<br><br>`inspect_event_chain`: 只读追踪事件链（门禁 RC-2-01）：追踪真值中有而数仓未接住的归因转化，沿事件链核对渠道与来源内容的关联记录，判断是事件链缺失还是关联遗漏。 |
| Duplicate data replay | `inspect_lineage`: 只读检查实际血缘（数据 ods.events；组件 Spark-shell）：只读核对已停生产端覆盖的输入输出范围，判断实际血缘缺口是否影响 ODS 等链路节点；不执行修复、重跑或补数。 |
| Severe event-time disorder | `inspect_event_chain`: 只读追踪事件链（门禁 IV-1-03；数据 ods.events, dwd.consume）：按未配对记录涉及的用户、会话和内容，查看其进入与离开事件的先后及是否存在，以区分进入事件存在但时间更晚与进入事件真正缺失或配对键不同。<br><br>`inspect_record`: 只读抽查明细记录（门禁 IV-1-03；数据 kafka.content_events, ods.events）：核对未配对会话相关的进入事件在接入数据与落湖数据中的存在情况，判断接入环节是否漏掉进入事件，从而与纯配对先后或键差异区分。<br><br>`inspect_lineage`: 只读检查实际血缘（数据 ods.events, dwd.consume；组件 Spark-shell, StreamApp）：实际血缘（本次任务实际读取和写出了哪些数据）证据因生产端已停止而不完整，核对接入到消费明细的实际读写覆盖，确认血缘缺口只是上报器收尾，而非处理缺口被掩盖。 |

## Data Trust and Quality Gate Diagnosis

CRT separates facts, trust, and interpretation:

```mermaid
flowchart LR
  SRC["Input facts<br/>Generator + groundtruth<br/>main event stream and reference results"] --> WH["Warehouse results<br/>Delta DIM / DWD / DWS<br/>results computed under fixed contracts"]
  WH --> TRUST["Data trust<br/>Gate + trust artifacts<br/>Whether the result can be used"]
  TRUST --> AGENT["Agent interpretation<br/>Evidence + Facts + LLM<br/>Why, what is missing, what to check next"]
```

The CRT Agent cannot override the first three layers. It does not recompute Gates, modify Delta data, rerun Airflow, or present lineage or LLM speculation as a confirmed root cause.

## End-to-End Overview

```mermaid
flowchart LR
  subgraph INPUT["Input generation"]
    direction TB
    GEN["Generator<br/>generates the main event stream and injects faults (optional)"]
    KAFKA_E["Kafka · content_events<br/>main event stream"]
    KAFKA_T["Kafka · content_groundtruth<br/>reference result stream"]
    GEN --> KAFKA_E
    GEN --> KAFKA_T
  end

  subgraph INGEST["Parsing and lake ingress"]
    direction TB
    RAW["raw/events<br/>pre-parse verbatim capture"]
    ODS_E["ODS/events<br/>contract-parsed event evidence"]
    ODS_T["ODS/groundtruth<br/>reference result evidence for result reconciliation"]
    KAFKA_E -.->|optional audit/replay| RAW
    KAFKA_E --> ODS_E
    KAFKA_T --> ODS_T
  end

  subgraph PIPELINE["Stream/batch warehouse and trust chain"]
    direction TB
    TIER0["Tier0<br/>stream approximation, aggregation, and rule evaluation"]
    REDIS["Redis<br/>Tier0 cache, not a data source"]
    AGG_SNAPSHOT["tier0/heat_snapshot<br/>stream aggregate snapshot for stream/batch consistency reconciliation"]
    RULE_HITS["tier0/cheat_events<br/>stream rule-hit events"]
    DIM["DIM dimensions<br/>entity and association dimensions"]
    DWD["DWD detail<br/>event expansion, paired matching, and normalized records"]
    DWS["DWS topic aggregates<br/>11 topic aggregate tables"]
    VERIFY["Verify<br/>reference-result and stream/batch consistency reconciliation"]
    GATE["Gate v2<br/>nine rules for readiness, conservation, and independent-source reconciliation"]
    OPS["ops trust artifacts<br/>run_manifest / partition_status / gate-report"]
    ODS_E --> TIER0
    ODS_E --> DIM
    ODS_E --> DWD
    DIM --> DWD
    DWD --> DWS
    TIER0 --> REDIS
    TIER0 --> AGG_SNAPSHOT
    TIER0 --> RULE_HITS
    AGG_SNAPSHOT --> VERIFY
    ODS_T --> VERIFY
    DWS --> VERIFY
    VERIFY --> GATE
    GATE --> OPS
  end

  subgraph AGENT["CRT Agent (read-only diagnosis)"]
    direction TB
    CASE["create_case<br/>create one Case from a Gate run"]
    COLLECT["collect_evidence<br/>collect six evidence classes and coverage status"]
    BUNDLE["EvidenceBundle<br/>evidence items, indexes, and bundle snapshots"]
    SEMANTIC["prepare_semantic_context<br/>assemble SemanticContext from Gate semantics and versions"]
    FACTS["build_fact_sheet<br/>build FactSheet with evidence-backed deterministic facts"]
    SKILLS["resolve_skills<br/>select Skills by active state and triggers"]
    SUFF["assess_sufficiency<br/>decide whether evidence is sufficient (Sufficiency)"]
    PROBE["run_probes<br/>bounded read-only Cube/DuckDB Probe"]
    HISTORY["Historical Case Memory<br/>reviewed cases in SQLite/FTS5 (optional tool)"]
    ANALYSIS["run_analysis<br/>LLM generates AnalysisClaim candidates"]
    VALIDATE["validate_analysis<br/>validate references, facts, and structure (ValidationResult)"]
    REPORT["render_report<br/>render Markdown and machine-readable report"]
    PERSIST["persist_result<br/>persist Case, Run, Evidence index, and Report"]
    OPS --> CASE
    CASE --> COLLECT
    COLLECT --> BUNDLE
    BUNDLE --> SEMANTIC
    SEMANTIC --> FACTS
    FACTS --> SKILLS
    SKILLS --> SUFF
    SUFF -->|facts_only / stop| REPORT
    SUFF -->|needs_probe| PROBE
    PROBE --> FACTS
    SUFF -->|analysis_ready| ANALYSIS
    HISTORY -.->|optional retrieval| ANALYSIS
    ANALYSIS --> VALIDATE
    VALIDATE --> REPORT
    REPORT --> PERSIST
  end
```

## CRT Agent

CRT Agent is an independent read-only diagnostic service. By default, one complete Gate run is treated as one Case. Its complete workflow is integrated into the full chain above: it reads Gate artifacts and runtime evidence and produces reports without modifying upstream data.

Key Agent constraints:

- Gate, Runtime, Lineage, Semantic, Probe, and History evidence interfaces enter
  a single `EvidenceBundle`; reviewed historical cases are a separate
  SQLite/FTS5 memory tool and never become current Evidence;
- every Fact must reference concrete Evidence;
- raw Probe results are observations, not root causes; completed Probes are converted into citable facts;
- the LLM generates only candidate explanations and read-only check recommendations;
- a facts-only report is retained when the LLM fails;
- Markdown uses natural language and terminology explanations, while machine references remain in JSON;
- every node has a PostgreSQL checkpoint;
- `run / pause / resume / cancel` are supported;
- an optional `search_history_cases` tool is available only inside `run_analysis`.

### Controlled Cube Probe

The controlled Cube Probe is the expanded flow of the `run_probes` node in the full chain:

```mermaid
flowchart LR
  GAP["Diagnostic evidence gap<br/>existing evidence is insufficient to explain or verify"] --> CAP["Probe Capability<br/>decide whether a bounded Probe is allowed"]
  CAP --> QUERY["LLM generates Cube Query JSON<br/>semantic query only, never physical SQL"]
  QUERY --> COMPILE["Cube validates and compiles SQL<br/>checks members and access policy, then translates the query"]
  COMPILE --> DUCK["DuckDB queries SeaweedFS Delta<br/>runs the compiled read-only SQL"]
  DUCK --> SCHEMA["Sample schema check<br/>verify returned structure and fields"]
  SCHEMA --> LLMCHECK["LLM semantic sample assessment<br/>judge whether the sample matches diagnostic intent"]
  LLMCHECK --> HUMAN["Human approval<br/>approve or reject final execution"]
  HUMAN --> FINAL["Final read-only query<br/>execute the full read-only query"]
  FINAL --> EVID["PROBE Evidence<br/>record query, sample, and result evidence"]
  EVID --> FACTS["Deterministic Probe facts and distributions<br/>row counts, coverage, and time distributions"]
  FACTS --> CLAIMS["FactSheet / Claims<br/>merge into the FactSheet and candidate claims"]
```

The LLM never accesses physical SQL, table paths, or the DuckDB execution interface. Cube owns semantic members and access policy. DuckDB only executes the compiled query.

After a Probe returns, code calculates row counts, distinct entity and group coverage, and time distributions instead of leaving data-derived statistics to the model.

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
diagnose-20261215-01                  Agent diagnosis identifier chosen by the caller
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
  Optional Gate rule ID such as the record-pairing rule; repeatable to narrow analysis to selected Gates.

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

Historical case management:

```bash
uv run crt-agent memory list
uv run crt-agent memory review <history_case_id> \
  --status reviewed \
  --reviewer henry \
  --summary "Human review conclusion"
uv run crt-agent memory search "unpaired records"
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

Current nine Gate v2 rules:

```text
Target-day ODS is non-empty
Batch-entry expansion is conserved
Event source chains are closed
enter/leave records are paired
DWD keys resolve to dimensions
DWS aggregate totals are conserved
Group-dimension aggregates are conserved
Rebuilt results reconcile with reference results
Stream and batch aggregates reconcile at the same anchor
```

## Repository Layout

```text
RealTime/      Event-stream Generator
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

## Current Boundaries

- This is not an industry-standard implementation; many design tradeoffs may not be universally appropriate and are intended only as a reference architecture;
- the stream uses `foreachBatch` and has no Spark watermark;
- distributed deployment must be configured separately;
- a micro-batch boundary is not a complete event-time window;
- `raw/events` is an optional standalone pre-parse input layer and does not feed Gate/Verify/Tier0/Agent; events dropped before Kafka cannot be recovered;
- ODS retains Kafka replay duplicates; DWD deduplicates by `event_id`;
- stream/batch aggregate reconciliation differences may come from late data and changing input windows;
- Cube is a Probe query surface, not a data source for the main pipeline;
- only one Probe round is currently supported; `regenerate` stops the current query and does not rewrite it automatically;
- historical cases are retrievable only after human review; a candidate produced by the current run cannot be reused by that same run;
- the native history tool is currently supported by the OpenAI/DeepSeek-compatible adapter;
- LLM explanations require human assessment of semantic quality.

## Known or Unresolved Issues

- This project uses OpenLineage Spark 1.55.0. A short SQL execution may finish and
  be removed from Spark's `SQLExecution` map before the listener processes START,
  causing `ContextFactory: Query execution is null`; this is an issue that has
  appeared in the official Issues. Version 1.55.0 includes the End-event `qe`
  fallback; in many tests, complete-without-start groups do exist, but COMPLETE
  still carries inputs/outputs, confirming that the fallback path works;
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
