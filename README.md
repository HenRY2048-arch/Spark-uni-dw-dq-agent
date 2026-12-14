[简体中文](README.md) | [English](README.en.md)

# CRT｜CRT Spark Streaming-Batch Unified Data Warehouse Data Quality Gate Diagnosis Agent

**建立在数据信任链上并提供外部数仓适配层的只读诊断 Agent。**

**如果需要进行外部适配，详情说明请阅读 `crt-agent-adapter/README.md`。**

Generator 模拟真实业务因果，Kafka 承载用户行为，Delta 提供批侧最终事实，Gate v2 判断数据能否被信任，CRT Agent 负责解释失败、整理缺证并在受控条件下补查证据。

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

## 以数据质量门禁诊断为主体

CRT 把事实、信任和解释分层：

```text
业务事实      Generator + groundtruth       原本发生了什么
数仓事实      Delta DIM / DWD / DWS         按冻结口径算出了什么
数据信任      Gate + trust artifacts     数仓结果能不能用
Agent 解释    Evidence + Facts + LLM        为什么、还缺什么、下一步查什么
```

CRT Agent 不能覆盖前三层。它不会重算 Gate、修改 Delta、重跑 Airflow，也不会把血缘或 LLM 推测写成已确认根因。

## 全链路概览

```text
Generator
   │
   ├─ content_events ─────► Kafka ─────► ODS/events
   │                                      ├─ 流近似
   │                                      └─ 批 DIM/DWD/DWS
   │
   └─ content_groundtruth ► Kafka ─────► ODS/groundtruth
                                          └─ 归因对账

DWS + Verify
   │
   ▼
Gate 九条规则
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
   ├─ Historical Case Memory（可选 tool）
   ├─ LLM Claims
   └─ Validated Report
```

## 重点：CRT Agent

CRT Agent 是独立只读诊断服务，默认以一次完整 Gate run 作为一个 Case。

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

Agent 的关键约束：

- Gate、Runtime、Lineage、Semantic、Probe、History 六类证据接口统一进入
  `EvidenceBundle`；已复核历史案例是独立的 SQLite/FTS5 memory tool，不进入
  EvidenceBundle；
- Fact 必须引用具体 Evidence；
- Probe 原始结果是观察，不直接等于根因；已完成 Probe 会转换为可引用事实；
- LLM 只生成候选解释和只读检查建议；
- LLM 失败时仍保留 facts-only 报告；
- Markdown 使用业务语言和术语说明，机器引用保留在 JSON；
- 每个节点有 PostgreSQL checkpoint；
- 支持 `run / pause / resume / cancel`；
- 支持可选 `search_history_cases` tool，且只在 `run_analysis` 中可用。

### 受控 Cube Probe

```text
诊断证据缺口
  → Probe Capability
  → LLM 生成 Cube Query JSON
  → Cube 校验并编译 SQL
  → DuckDB 查询 SeaweedFS Delta
  → 小样本 Schema 检查
  → LLM 样本语义判断
  → human approval
  → 正式只读查询
  → PROBE Evidence
  → Probe 结果事实与确定性分布
  → FactSheet / Claims
```

LLM 不接触物理 SQL、表路径或 DuckDB 执行接口。Cube 负责语义成员和 access policy，DuckDB 只负责执行。
Probe 返回后，代码会计算记录数、用户/会话/内容覆盖和时间分布，不把这些可由数据直接得出的统计留给推测。

## 快速开始

前置：Docker Compose、JDK 11、Maven、Python 3.11 和 `uv`。

### 1. 准备本地配置与运行依赖

```bash
cd /path/to/Community_Real_Time
cp infra/seaweedfs/s3.example.json infra/seaweedfs/s3.json
mvn -s RealTime/settings.xml \
  -f infra/jars/pom.xml \
  -B dependency:copy-dependencies \
  -DoutputDirectory="$PWD/infra/jars"
```

### 2. 一键运行完整观测

```bash
RUN_NAME="observation-normal-$(date +%Y%m%d-%H%M%S)"

TARGET_DT=auto \
DAYS=3 \
PROFILE=observation-normal \
RUN_NAME="$RUN_NAME" \
infra/scripts/run_observation.sh
```

脚本会构建数仓与 Generator，恢复 Kafka、Redis、SeaweedFS、Airflow，随后运行流、
生成器、批处理、Verify、Gate 和观测产物。

每次运行都应记录下面三类值，后续 Agent 需要用它们关联同一批数仓证据：

```text
[observation] pipeline_run_id=<pipeline UUID>
[observation] resolved target_dt=<完整事件天>
[GateApp] runId=gate-<id>
```

`RUN_NAME` 会出现在 Generator manifest 文件名中。建议每次使用新值，避免后续
无法判断哪些输入、Gate 结果和 lineage 属于同一次运行。

Spark 任务观测：

```text
批处理实时 UI    http://localhost:4040
流任务实时 UI    http://localhost:4041
已完成任务历史   http://localhost:18080
```

需要查询面时，可在数据落盘后启动 Trino：

```bash
bash infra/trino/up.sh
```

启动 Cube：

```bash
docker compose \
  --profile cube \
  -f infra/docker-compose.yml \
  up -d --build cube
```

### 3. 配置并运行 Agent

#### 3.1 第一次初始化

Agent 命令从 `crt-agent/` 目录执行，因为 `.env`、Skills、报告目录和
lineage 相对路径都以这里为工作目录。

```bash
cd crt-agent
test -f .env || cp .env.example .env
uv sync --extra llm
uv run alembic upgrade head
uv run crt-agent semantic import
```

在 `.env` 中填写 SeaweedFS 凭据、PostgreSQL/Trino/Airflow 地址和 LLM Provider。
`CRT_AGENT_LLM_PROVIDER=none` 时仍会生成 facts-only 报告，但不会生成 LLM Claim，
也不会使用 history tool。

初始化后可检查不包含密钥的生效配置和 Gate 语义：

```bash
uv run crt-agent --help
uv run crt-agent run --help
uv run crt-agent config
uv run crt-agent semantic status
```

`semantic status` 应列出九条 active Gate。`alembic upgrade head` 和
`semantic import` 通常只在首次初始化、拉取新迁移或修改语义目录后执行。

#### 3.2 标识含义

| 标识 | 含义 | 从哪里来 |
|---|---|---|
| `dt` | 要审核的完整事件天 | 完整观测输出中的 `resolved target_dt`，或 `ops/run_manifest.dt` |
| Gate run ID | 一次 GateApp 执行，格式 `gate-<12位id>` | GateApp 输出、`LATEST GATE run_id=...`、`gate-report.json` |
| pipeline run ID | 把 Stream、Batch、Verify、Gate 和 lineage 串起来的 UUID | `run_observation.sh` 输出、`lineage/observed/pipeline_run_id=...` |
| Agent run ID | 一次 Agent 诊断自己的持久化主键 | 由你命名；不传 `--run-id` 时 CLI 自动生成 |

这些 ID 不能互换：

```text
2026-12-15                         dt，不是时间戳
gate-628c7c07e2c6                  Gate 执行标识
ac3609b0-58e8-48ac-8663-2ee1015145f2   pipeline 执行标识
diagnose-20261215-01               Agent 诊断标识，由用户创建
```

`--gate-run-id` 是必填项。`--pipeline-run-id` 建议始终显式提供；省略时 CLI 会
退回使用 Gate run ID，通常无法关联本次 observed lineage。

如果不用一键脚本，而是手工分别运行 Batch、Verify 和 Gate，应在同一个 shell
中先固定一个 pipeline ID，否则每次 `run_warehouse.sh` 都可能生成不同 UUID：

```bash
export CRT_PIPELINE_RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
echo "$CRT_PIPELINE_RUN_ID"
```

#### 3.3 找回数仓运行上下文（运行 Agent 直接看3.4）

优先使用完整观测结束时打印的值。如果终端输出已经丢失，可以按下面方式找回。

最近的 pipeline run：

```bash
cd /path/to/Community_Real_Time

find lineage/observed \
  -mindepth 1 -maxdepth 1 -type d -name 'pipeline_run_id=*' \
  -printf '%T@ %f\n' |
  sort -nr |
  head -5
```

保留 `pipeline_run_id=` 后面的 UUID。

最近一次 Gate run 和 `dt`：

```bash
infra/scripts/run_shell.sh /opt/crt/infra/scripts/observe_warehouse.scala
```

输出中的 `LATEST GATE run_id=...` 和 `PARTITION STATUS dt=...` 就是所需值。
也可以在 Trino/DBeaver 中查询：

```sql
SELECT run_id, dt, max(ts) AS latest_ts
FROM delta_lake.ops.run_manifest
GROUP BY run_id, dt
ORDER BY latest_ts DESC
LIMIT 10;
```

对应 pipeline 的 Spark application ID：

```bash
PIPELINE_RUN_ID=ac3609b0-58e8-48ac-8663-2ee1015145f2

grep -hEo \
  '"spark_application_id"[[:space:]]*:[[:space:]]*"[^"]+"' \
  "lineage/observed/pipeline_run_id=$PIPELINE_RUN_ID/components"/*/status.json |
  sed -E 's/.*"([^"]+)"$/\1/'
```

最新的 Generator manifest：

```bash
find RealTime/data_files/run_manifest \
  -maxdepth 1 -type f -name '*.json' \
  -printf '%T@ %p\n' |
  sort -nr |
  head -5
```

如果保留了第 2 步的 `RUN_NAME`，也可以直接按名字查找：

```bash
find RealTime/data_files/run_manifest -name "${RUN_NAME}*.json"
```

#### 3.4 运行一次 Agent

最小可运行命令如下。`AGENT_RUN_ID` 必须由你提供或由 CLI 自动生成，且不能
重复执行已经存在的 Run；重新诊断时换一个新的 ID。

```bash
cd crt-agent

AGENT_RUN_ID="diagnose-$(date +%Y%m%d-%H%M%S)"

uv run crt-agent run \
  --run-id "$AGENT_RUN_ID" \
  --gate-run-id gate-<id> \
  --dt 2026-12-15 \
  --pipeline-run-id <pipeline-uuid>
```

#### 3.5 参数解释

```text
--run-id
  Agent 诊断主键。省略时自动生成；建议显式命名并保存。

--gate-run-id
  必填。GateApp 生成的 gate-* 标识，不是 Gate 规则 ID。

--dt
  必填。批分区和 Gate 的完整事件天，格式 YYYY-MM-DD。

--pipeline-run-id
  Stream/Batch/Verify/Gate 共用并写入 observed lineage 的 UUID。

--generator-manifest-path
  Generator 的输入运行清单；省略时 Generator 侧证据会缺失或降级。

--spark-application-id
  Spark application ID，可重复。通常从同一 pipeline 的 status.json 收集。

--airflow-dag-id / --airflow-run-id
  仅当 Batch 确实由 Airflow 调度时提供；手工 run_warehouse.sh 或其他调度方式不需要。

--include-airflow-task-logs
  采集有界失败任务日志；通常与上面的 Airflow 参数一起使用。

--stream-window-json
  可选的事件时间/处理时间窗口 JSON，不传时不做额外窗口判定。

--focus-finding-id
  可选 Gate 规则 ID，例如 IV-1-03，可重复；用于把分析范围缩到指定门禁。

--requested-by
  写入 AgentCase 的请求人标识，默认 cli。
```

### 4. 查看、暂停、恢复与取消

```bash
uv run crt-agent status <run_id>
uv run crt-agent inspect <run_id>
uv run crt-agent pause <run_id>
uv run crt-agent resume <run_id>
uv run crt-agent cancel <run_id>
```

`run_id` 是 Agent 自己的持久化主键，不是 Gate run ID。未完成的审批 Run 必须用
`resume` 从 checkpoint 继续，不能对同一个 ID 再执行一次 `run`；从头重跑时使用
新的 `run_id`。

如果 `run` 时省略了 `--run-id`，结果 JSON 会返回自动生成的 `run_id`。也可以
查看最近生成报告的目录名：

```bash
find local/reports \
  -mindepth 1 -maxdepth 1 -type d \
  -printf '%T@ %f\n' |
  sort -nr |
  head -10
```

各命令用途：

```text
status   只读 PostgreSQL 中的运行状态
inspect  同时查看 Run、Evidence 索引和 Report 元数据
pause    请求在当前节点结束后暂停
resume   从同一个 checkpoint 继续
cancel   请求在当前节点结束后取消
```

历史案例管理：

```bash
uv run crt-agent memory list
uv run crt-agent memory review <history_case_id> \
  --status reviewed \
  --reviewer henry \
  --summary "人工复核结论"
uv run crt-agent memory search "未配对消费" --gate-id IV-1-03
uv run crt-agent memory usage <run_id>
```

一次新的 Agent run 成功持久化后会自动产生 candidate。旧报告可以使用下面的
命令补投影：

```bash
uv run crt-agent memory sync local/reports
```

`memory usage` 返回该 Agent run 的每次 history tool 调用；空数组表示没有记录到
调用，也可能表示运行尚未进入分析节点；`returned_count=0` 表示调用但没有兼容案例。

`memory sync` 会按报告里的 `bundle_id` 从 SeaweedFS 恢复证据包，因此重投影旧报告
前需要先让对象存储可用。

### 5. Cube Probe 验收

```bash
uv run crt-agent cube-meta
uv run crt-agent cube-query ../infra/cube/examples/consume_pairing_orphans.json
```

Probe 进入人工审批后：

```bash
uv run crt-agent resume <run_id> \
  --probe-decision approve \
  --reason "sample matches diagnostic intent"
```

也可使用：

```text
--probe-decision reject
--probe-decision regenerate
```

## 核心数据与校验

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
  DR 数据就绪
  IV 内部不变量和跨层守恒
  RC 独立来源对账
```

Gate v2 当前九条规则：

```text
DR-1-01  目标日 ODS 非空
IV-1-01  曝光批次展开守恒
IV-1-02  点击/互动来源链闭环
IV-1-03  消费 enter/leave 配对
IV-1-04  DWD 业务键维度解析
IV-2-01  DWS 漏斗事实守恒
IV-2-03  作者曝光守恒
RC-2-01  归因与 groundtruth 对账
RC-2-02  流批热度同锚点对账
```

## 目录

```text
RealTime/      用户行为 Generator
src/           Spark 批流数仓与 Gate
infra/         Docker、Airflow、Trino、Cube、观测
lineage/       planned / observed lineage
crt-agent/     Python LangGraph 诊断 Agent
```

Agent 的主要入口如下：

```text
crt-agent/src/crt_agent/contracts/
crt-agent/src/crt_agent/evidence/
crt-agent/src/crt_agent/facts/
crt-agent/src/crt_agent/analysis/
crt-agent/src/crt_agent/workflow/
crt-agent/src/crt_agent/service/
```
## 示例产出

- 本地完整运行产物位于
  `crt-agent/local/reports/<run_id>/report.json` 和 `report.md`，目录由 Git
  忽略；机器可读证据仍以 SeaweedFS Bundle 和 PostgreSQL 索引为准。

## 当前边界

- 不属于行业标准做法，很多选型权衡可能不是合理解，仅提供整体思路参考；
- 流任务使用 `foreachBatch`，没有 Spark watermark；
- 分布式计算需自行部署；
- micro-batch 边界不等于完整事件时间窗口；
- ODS 保留 Kafka 重放重复，DWD 才按 `event_id` 去重；
- V-02 非零可能来自迟到数据和输入窗口变化；
- Cube 是 Probe 查询面，不是主链真值层；
- 当前单轮 Probe，`regenerate` 会停止当前查询而不自动重写；
- 历史案例只有人工 review 后才可召回，本次运行新产生的 candidate 不能用于本次；
- 原生 history tool 当前由 OpenAI/DeepSeek-compatible adapter 支持；
- LLM 解释需要人工判断语义质量。

## 当前尚存或未知的问题

- 本项目使用 OpenLineage Spark 1.55.0。短 SQL execution 可能先完成并从 Spark
  `SQLExecution` 映射删除，随后 listener 处理 START 时查不到
  `QueryExecution`，从而出现 `ContextFactory: Query execution is null`。1.55.0
  已包含 End 事件 `qe` 兜底；本次真实运行的事件统计中确实存在
  complete-without-start 组，但 COMPLETE 仍携带 inputs/outputs，说明兜底路径生效。
  该日志仍可能重复出现，不等同于数据执行失败；
- 产出报告可能存在两种说法，即 Gate run 产物完整性 = complete、整个 EvidenceBundle 采集状态 = partial，虽不影响整体判断结果，但易被混淆，它的实际意思是：Gate、Probe 和 Facts 都正确，只是存在运行时血缘的缺失；
- 不同的 LLM 模型的边界和效果不同，尤其注意输出模式和其他未知的支持，本项目 README 指向的示例初次产出采用 deepseek-flash。

## 验证

```bash
cd crt-agent
./scripts/check.sh
```

覆盖单元测试、Ruff、mypy 和 LangMigrate 检查。

## License

本项目采用 [MIT License](LICENSE)。
