# CRT Data Agent 架构决策基线

> 文档类型：Decision / Architecture Baseline
>
> 状态：方向已确认；机械基础层已实现并通过测试；核心领域层尚未开始。
>
> 日期：2026-11-26
>
> 本文取代此前以开放讨论为主的 Data Agent brainstorm。若与其他文档冲突，以当前 CRT 代码、运行产物和本文的 Agent 边界决策为准，并继续回写相关 Reference。

## 0. 一句话定位

CRT Agent 是一个**独立运行、只读取证、可组合技能、支持持久状态和中断恢复的诊断服务**。

它不是数仓主链路依赖，不重新执行 Gate，不修改 Gate 或数仓状态，也不承担 Text2SQL、自动修复、重跑或业务指标问答。

## 1. 核心权威关系

| 层 | 权威来源 | 回答的问题 |
|---|---|---|
| 业务事实 | Generator + `content_groundtruth` | 原本发生了什么 |
| 数仓事实 | Delta 批侧 DWD / DWS / verify | 按冻结口径算出了什么 |
| 数据信任 | Gate v2 + `run_manifest` + `partition_status` | 某天、某表能否使用 |
| 运行事实 | Airflow / Spark / Stream / Generator / 基础设施 | 本次链路是否实际运行、访问和处理了什么 |
| Agent 解释 | Agent pipeline + LLM | 可能为什么、还缺什么证据、建议做哪些只读检查 |

Agent 可以综合和解释上述证据，但不能把解释写成 Gate 已确认事实。

## 2. 已确认的架构决策

### D1. 一次完整 Gate run 是一个默认分析单元

- 默认 Case 覆盖一次完整 Gate run 的全部 Gate；
- 不默认按单条 Gate Finding 拆分 Case；
- `focus_finding_ids` 仅用于人工追问或调试；
- 中间 `stage_guard` Gate 用于阻止错误继续向下游传播；
- 最终 `stage=all/verify` Gate 用于创建完整 Agent Case；
- 中间 Gate 失败可以形成前置失败 Case，不再重复解释全部 Gate。

### D2. 批与流使用不同质量时间单元

- 事件日 `dt`：批侧完整 Gate suite 的权威审核单元；
- 事件时间窗口：F-07 / Q-01 / U-04 等流指标的质量窗口；
- micro-batch：流任务运行健康、输入覆盖和 checkpoint 推进的证据单元。

不得把任意 micro-batch 边界直接当作完整业务窗口。

### D3. 必须建设完整 Agent service 与 pipeline

不采用“先做脚本，以后再补服务边界”的路线。

完整核心包括：

- CLI 入口；
- Agent pipeline；
- Skill 机制；
- 元数据数据库；
- 六类证据采集；
- 受控 Probe；
- 持久状态、恢复、暂停和取消；
- 报告和最小运行记录。

### D4. 暂不建设 GraphRAG、Neo4j 和完整历史/事故域

当前不做：

- GraphRAG；
- Neo4j；
- 事故实体图；
- 历史案例检索；
- 人工确认工作台；
- GUI。

报告、原始证据和必要运行记录仍要持久化，为以后评估历史能力保留数据基础。

### D5. Aegis 是可复用代码来源和架构参考

允许：

- 直接复制低耦合源码；
- 轻量改造；
- 参考 State、LangGraph、provider、LLM 输出、报告和 retry 设计。

不得直接作为 CRT 正式领域对象的部分：

- 通用 `DataQualityRule`；
- 把 Gate artifact 伪装为 warehouse rule；
- Aegis 的 pass/fail 作为 CRT 状态模型；
- 通用 diagnosis / RCA Prompt 作为 CRT 领域语义；
- 自动 remediation。

正式工程采用选择性复制并保留 Apache-2.0 来源和许可记录，不直接依赖整个 Aegis package。

本地参考源：

```text
/home/henry/projects/reference/aegis_dq/aegis-dq
/home/henry/projects/reference/aegis_dq/crt-total-result.md
```

现有 Aegis CRT 适配链路已经验证了
`Gate artifact → diagnosis → structured RCA → report`
的方向，但它是原型输入链路，不是 `crt-agent/` 的正式领域模型。

### D6. Skills 是领域能力的主要组织方式

参考 `skills_sample` 的“触发条件 + 证据 + 有序排查 + 有边界脚本 + 报告要求”结构，但不复制其中的 Spark 领域内容。

Agent pipeline 是运行容器，Skill 是可组合的诊断能力。

### D7. 元数据与实体关系进入关系数据库

表的数量、Gate 数量和关系规模不适合长期靠临时 JSON 管理。

- 与 Airflow 共用 PostgreSQL 实例；
- 使用独立 database，例如 `crt_agent`；
- 使用独立用户和 migration；
- 不复用 Airflow metadata 表；
- 不需要图数据库。

### D8. Gate 语义必须长期版本化

Gate 算法由 Scala 代码定义；Gate 目标、输入输出、已知限制、状态含义、Skill 和 Probe 映射进入版本化数据库。

临时 JSON、单篇 Markdown 或 Prompt 都不是长期 Gate 语义权威。

### D9. 六类证据全部纳入正式架构

正式证据范围：

1. Gate 结果与直接证据；
2. 组件运行状态；
3. 目录与 planned / observed lineage；
4. Gate 与业务语义；
5. 受控 Probe；
6. 历史案例与人工结论接口。

其中历史/人工证据当前只保留接口，不建设领域功能。

### D10. observed lineage 属于首期能力

不能把运行时血缘后置到“以后再看”。

优先在 CRT 自己的数据访问边界记录真实读写：

- `DeltaIO.read/write`；
- Kafka 输入；
- 种子文件读取；
- Spark application / stage 摘要；
- 运行 ID 和数据集 ID。

未来可按 OpenLineage 形状输出，但不引入 Marquez 或图数据库。

### D11. Probe 结果是原始证据

- Probe 属于一次 Case；
- 保存查询、参数、范围、耗时、行数、截断、错误和原始结果引用；
- Probe 结果不直接等于事实或假设；
- 派生事实必须引用原始 Probe。

### D12. 报告必须带来源语义和权威级别

每个报告/证据对象至少声明：

- `report_type`；
- `authority`；
- `source`；
- `run_id` / `dt` / 时间窗口；
- `schema_version`；
- `generated_at`；
- `upstream_refs`；
- `contract_hash`。

LLM 可以根据元数据权衡相关性，但不能自行改写权威等级。

### D13. Agent 必须有持久状态和恢复能力

首期必须具备：

- 节点级状态保存；
- 进程重启后恢复；
- 暂停、恢复、取消；
- provider 超时与重试；
- 恢复幂等；
- 状态 schema 版本。

该能力属于 Agent 基本素质，不属于事故或审计领域。

### D14. 首期只做 CLI

首期正式入口为 CLI：

```text
crt-agent run
crt-agent status
crt-agent inspect
crt-agent resume
crt-agent cancel
```

不开发 GUI。内部 HTTP API 可后续增加，但不能成为首期阻塞。

### D15. 不新增基础设施组件

- 元数据、Case、checkpoint、证据索引放现有 PostgreSQL；
- 完整报告、Probe 原始结果和大证据放现有 SeaweedFS；
- 不新增数据库、对象存储或图数据库。

### D16. 一次开发完整核心，不做功能残缺的 MVP

开发顺序可以存在依赖关系，但目标架构一次设计完整。

核心必须具备：

- 完整 service/pipeline；
- 六类证据接口；
- observed lineage；
- Skills；
- 持久状态和中断恢复；
- Gate/流窗口时间模型；
- 受控 Probe；
- 无 LLM 事实报告；
- 有 LLM 分析和人工验收。

不要求首期建设历史、事故、GUI、GraphRAG 和自动修复。

### D17. 人工判断 LLM 语义质量

自动代码只负责机械检查：

- JSON / Schema；
- evidence ref 是否存在；
- 是否引用越权数据集；
- 是否包含禁止动作；
- 必填字段是否齐全。

代码和第二个 LLM 都不负责判断“推理是否真的有道理”。

语义质量由人工阅读报告判断。普通格式错误可重试一次；语义不合格时保留事实报告并人工忽略 LLM 部分，不建设 LLM-as-judge。

## 3. 目标拓扑

```text
CLI
  │
  ▼
Agent Service
  ├─ Case Builder
  ├─ Persistent State / Checkpoint
  ├─ Skill Router
  └─ Report / Run Artifact
          │
          ▼
    Evidence Collection
   ┌──────┬────────┬────────┬────────┬────────┐
   ▼      ▼        ▼        ▼        ▼        ▼
 Gate   Runtime  Catalog   Semantics Probe  History
 事实    状态      /血缘      知识      结果    interface
   └──────┴────────┴────────┴────────┴────────┘
                         │
                         ▼
                   Evidence Bundle
                         │
                         ▼
                  Deterministic Facts
                         │
                         ▼
                Evidence Sufficiency
                         │
              ┌──────────┴──────────┐
              ▼                     ▼
         Facts-only Report      Skill / LLM Analysis
                                    │
                              Mechanical Validation
                                    │
                                    ▼
                            JSON / Markdown Report
```

## 4. 时间模型

### 4.1 批侧

- 权威单元：`dt`；
- 输入：完整 Gate run；
- 输出：日级事实报告、候选解释和缺失证据；
- 不按单条 Gate 重复创建 Case。

### 4.2 流指标窗口

| 指标 | 当前窗口 |
|---|---|
| F-07 热度 | 1 小时 / 24 小时滚动事件时间窗口 |
| Q-01 作弊 | A1 60 秒；A2 5 秒 |
| U-04 在线 | 最近 15 分钟 |

当前明确关联的流 Gate 只有 `RC-2-02`，对应 F-07；其他 Gate 通过 ODS 间接依赖流输入。Q-01、U-04 当前没有专用 Gate。

### 4.3 micro-batch 运行证据

每个 micro-batch 记录：

- query ID；
- batch ID；
- 开始结束时间；
- 输入和处理行数；
- 事件时间最小/最大值；
- Kafka partition / offset；
- checkpoint 推进；
- 积压、失败和重试。

micro-batch 运行证据不直接形成业务正确性结论。

### 4.4 当前实现事实

当前 StreamApp 的 Kafka→ODS 和 ODS→Tier0 都使用 `foreachBatch`，**没有配置 Spark watermark**。

Tier0 以本批最大 `event_ts` 作为 anchor，重算最近 24 小时 ODS。因此：

- microbatch 边界不是完整业务窗口；
- `computed_at` 不是天然水位；
- 迟到数据可能在后续快照中改变结果；
- 流质量必须显式记录窗口完成条件和允许迟到量；
- 不能把被批次边界截断的数据直接判成业务错误。

## 5. 六类证据

### E1. Gate 结果

来源：

- `ops/run_manifest`；
- `ops/reports/run_id=.../gate-report.json`；
- `ops/partition_status`。

用途：权威 Finding、规则事实、Case 入口和信任摘要。

### E2. 组件运行状态

来源：

- Airflow；
- Spark History Server / event log；
- Stream 日志、checkpoint 和查询进度；
- Generator run manifest；
- Kafka / Redis / SeaweedFS 状态。

用途：判断失败阶段、运行完整性、输入覆盖和实际执行情况。

### E3. 目录与血缘

- relational catalog 保存 Dataset、alias、Gate mapping 和 Skill mapping；
- planned lineage 表示设计依赖；
- observed lineage 表示实际读写；
- 两者共享边结构，但来源和语义必须分开。

### E4. Gate 与业务语义

- Gate 算法来自代码；
- Gate 元数据进入版本化数据库；
- 指标语义来自 `semantic/metric_dict`；
- 每个 Gate 关联 Skill、required evidence、allowed probe 和 known limitations。

### E5. Probe

- 通过只读查询入口执行固定 Probe；
- 不接受任意 Text2SQL；
- 结果作为 Case 的原始证据；
- 大结果进入 SeaweedFS，小索引进入 PostgreSQL。

### E6. 历史与人工结论

首期只保留接口，不建设历史案例和人工确认工作流。

## 6. 数据库职责

建议使用与 Airflow 相同的 PostgreSQL 实例、独立 `crt_agent` database。

核心表：

```text
dataset
dataset_alias
dataset_schema
gate_definition
gate_version
gate_dataset_map
gate_limitation
skill
skill_version
gate_skill_map
lineage_edge
quality_window
component_run
runtime_signal
probe_definition
probe_execution
agent_case
agent_checkpoint
agent_report_index
observed_dataset_access
```

数据库保存关系和索引，不保存大段原始 JSON、日志和样本。

## 7. Skills

每个 Skill 自包含：

```text
SKILL.md
- 名称和触发条件
- 必需 / 可选 / 禁止证据
- 有序诊断路径
- 允许 Probe
- 证据不足时的行为
- 报告要求

scripts/
- 有界、只读、可审计的采集器或 Probe
```

初始 Skill 分类：

- Gate 专项：消费配对、曝光守恒、来源链、DIM 解析、归因对账、热度对账；
- 组件专项：Airflow 阶段失败、Spark 作业失败、流窗口异常、Kafka lag；
- 通用流程：事实汇总、缺证判断、报告生成。

Skill 内容按 CRT 实际需要编写，不直接复制 `skills_sample` 的 Spark 领域判断。

## 8. Pipeline

```text
create_case
→ resolve_skills
→ collect_evidence
→ normalize_evidence
→ build_deterministic_facts
→ assess_evidence_sufficiency
├─ 事实足够 → render_facts_only
├─ 缺证据   → run_allowed_probe → reassess
└─ 可分析   → llm_analyze → validate_contract → render_report
```

约束：

- 外部 I/O provider async；
- Skill 和 Gate 决定必需证据；
- LLM 只接收经过筛选的 FactSheet 和少量原始样本；
- 全量证据持久化，但避免把大 JSON 全部塞入上下文；
- 每次节点后保存 checkpoint；
- 人工可 pause / resume / cancel；
- 中断恢复必须幂等。

## 9. Aegis 复用边界

建议直接移植：

- LLM provider；
- retry；
- pricing；
- JSON 解析基础工具；
- Rich / CLI 输出基础；
- 部分报告和 server 外壳。

建议参考后重写：

- LangGraph 编排；
- State；
- provider 接口；
- structured diagnosis / RCA；
- report 模型；
- analysis validation。

不移植：

- 通用 Rule DSL；
- WarehouseAdapter 规则执行语义；
- pass/fail 主状态；
- 自动 remediation；
- LLM-as-judge。

## 10. 持久化布局

PostgreSQL：

- Case；
- checkpoint；
- 报告索引；
- 证据引用；
- Catalog / Gate / Skill；
- Probe 元数据。

SeaweedFS：

```text
agent/
  runs/<case_id>/report.json
  runs/<case_id>/report.md
  runs/<case_id>/evidence/...
  runs/<case_id>/probes/...
  runs/<case_id>/runtime/...
```

不新增组件。

## 11. 不建设项

- Text2SQL；
- 自动修复 SQL；
- 自动重跑、补数、回滚；
- 修改 Gate、Airflow、Delta 或 Redis 权威状态；
- GUI；
- GraphRAG / Neo4j；
- 事故实体图；
- 历史案例产品和人工确认工作台。

## 12. 工程骨架

目录入口：`crt-agent/`。

机械基础层已建立，职责见 `crt-agent/README.md`。核心领域契约、State、证据充分性、Gate Skill 和主 pipeline 仍由用户主导实现。

## 13. 验收方向

完整 Agent 核心的第一轮验收应覆盖：

- 一次完整 Gate run 全部进入 Case；
- 日级批质量与流窗口质量分开；
- 无 LLM 时生成完整事实报告；
- LLM 只生成候选解释；
- 每个结论有 evidence refs；
- Probe 原始结果可追溯；
- observed lineage 能说明实际读写；
- checkpoint 可恢复；
- 暂停、恢复和取消可执行；
- 报告写入 PostgreSQL 索引和 SeaweedFS 对象。

## 14. 变更记录

| 日期 | 变更 |
|---|---|
| 2026-11-26 | 初版架构决策基线：完整 Agent service、Skills、关系数据库、六类证据、observed lineage、流批时间模型、持久状态、CLI 和现有基础设施复用 |
| 2026-11-27 | 实现机械基础层：LLM provider/retry/pricing、HTTP 边界、Airflow/Spark/Generator 读取、PostgreSQL/S3 适配、报告渲染、Skill 发现、CLI 和测试工具；核心领域层仍未实现 |
