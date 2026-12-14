[简体中文](README.md) | [English](README.en.md)

# CRT｜CRT Spark Streaming-Batch Unified Data Warehouse Data Quality Gate Diagnosis Agent

**一个面向社媒用户行为的批流一体数仓，以及建立在数据信任链上并提供外部数仓适配层的只读诊断 Agent。**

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

- Gate、Runtime、Lineage、Semantic、Probe、History 六类证据统一进入 `EvidenceBundle`；
- Fact 必须引用具体 Evidence；
- Probe 原始结果是观察，不直接等于根因；已完成 Probe 会转换为可引用事实；
- LLM 只生成候选解释和只读检查建议；
- Query、样本判断和 Claim 使用 Provider JSON mode 与严格响应契约；
- 机械校验检查引用、数据集权限和禁止动作；
- LLM 失败时仍保留 facts-only 报告；
- Markdown 使用业务语言和术语说明，机器引用保留在 JSON；
- 每个节点有 PostgreSQL checkpoint；
- 支持 `run / pause / resume / cancel`；
- 不使用开放 Text2SQL。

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
TARGET_DT=auto \
DAYS=3 \
PROFILE=observation-normal \
infra/scripts/run_observation.sh
```

脚本会构建数仓与 Generator，恢复 Kafka、Redis、SeaweedFS、Airflow，随后运行流、
生成器、批处理、Verify、Gate 和观测产物。

Spark 观察面：

```text
批处理实时 UI    http://localhost:4040
流任务实时 UI    http://localhost:4041
已完成任务历史   http://localhost:18080
```

History Server 随基础环境启动，批处理、流任务和 spark-shell 的 Event Log
都会保留 7 天。

需要查询面时，可在数据落盘后启动 Trino：

```bash
bash infra/trino/up.sh
```

需要受控 Probe 时，启动 Cube：

```bash
docker compose \
  --profile cube \
  -f infra/docker-compose.yml \
  up -d --build cube
```

### 3. 配置并运行 Agent

```bash
cd crt-agent
cp .env.example .env
uv sync --extra llm
uv run alembic upgrade head
uv run crt-agent semantic import
```

在 `.env` 中填写 SeaweedFS 访问凭据和所需 LLM Provider；离线时可保持
`CRT_AGENT_LLM_PROVIDER=none`，Agent 仍会输出 facts-only 报告。

运行一次完整诊断：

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

常用运行上下文参数：

```text
--spark-application-id       Spark application，可重复
--generator-manifest-path    Generator run manifest
--include-airflow-task-logs  采集有界失败任务日志
--stream-window-json         流事件时间窗口
--focus-finding-id           只分析指定 Gate Finding
```

### 4. 查看、暂停、恢复与取消

```bash
uv run crt-agent status <run_id>
uv run crt-agent inspect <run_id>
uv run crt-agent pause <run_id>
uv run crt-agent resume <run_id>
uv run crt-agent cancel <run_id>
```

`run_id` 是持久化主键：未完成的审批 Run 必须用 `resume` 来执行上一个仍存 checkpoint 的任务，不能重复执行同一个
`run` 命令；需要从头重跑时使用新的 `run_id`。报告生成到
`crt-agent/local/reports/<run_id>/`，属于本地运行产物并已被 Git 忽略。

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

- 本项目初步测试通过的示例见 `runs/case-88d46b55bab54036/reports/run-20261210-probe-v11/report.json` 和 `runs/case-88d46b55bab54036/reports/run-20261210-probe-v11/report.md`

## 当前边界

- 不属于行业标准做法，很多选型权衡可能不是合理解，仅提供整体思路参考；
- 流任务使用 `foreachBatch`，没有 Spark watermark；
- 分布式计算需自行部署；
- micro-batch 边界不等于完整事件时间窗口；
- ODS 保留 Kafka 重放重复，DWD 才按 `event_id` 去重；
- V-02 非零可能来自迟到数据和输入窗口变化；
- Cube 是 Probe 查询面，不是主链真值层；
- 当前单轮 Probe，`regenerate` 会停止当前查询而不自动重写；
- LLM 解释需要人工判断语义质量。

## 当前尚存或未知的问题

- 本项目血缘构造使用OpenLineage-spark_2.12 1.55.0，运行过程大概率出现类似报错：`26/12/14 03:11:59 ERROR ContextFactory: Query execution is null: can't emit event for executionId 30`，该问题在OL官方issues亦有相关提及，目前了解的兜底方式是：到 `SparkListenerSQLExecutionEnd` 时，会通过反射读取 End 事件携带的 `qe`，用它继续生成 COMPLETE 事件及其 inputs/outputs。项目中是否实际出现了兜底效果，暂时没有得到更明确的测试结果；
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
