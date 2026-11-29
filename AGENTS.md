# AGENTS.md —— 新会话交接

## 0. 强制阅读顺序

1. 本文件；
2. `project_specs/README.md`；
3. `project_specs/overall_spec/Project_Global_Spec.md`；
4. `project_specs/data_agent/Data_Agent_Discussion.md`；
5. `crt-agent/README.md`：ASCII 拓扑；
6. 需要理解 Agent 参考来源时，读本文件 §3.1 并选择性查看 Aegis-DQ；
7. 再按任务读指标、Gate、Runbook 和源码。

**代码与运行产物是事实；文档冲突时回写文档。**

## 1. 项目定位

个人练手、非生产级但要求合理的**微博式内容社区批流一体数仓**。

- 业务主角是内容分发，曝光是漏斗和比率之根；
- 作者等价于用户；
- 不建业务应用层，业务真实性由 Mock Generator 提供；
- 看板和 Data Agent 是下游，推荐系统仅概念预留。

```text
Generator → Kafka → ODS
                    ├─ 流：Tier0（F-07 / Q-01 / U-04）
                    └─ 批：DIM → DWD → DWS → semantic
                                      ↓
                              Verify / Gate / 信任状态
                                      ↓
                                  Agent 只读消费
```

权威顺序：

```text
业务事实：Generator + groundtruth
数仓事实：Delta 批侧 DWD / DWS / verify
数据信任：Gate v2 + run_manifest + partition_status
Agent：解释、假设、缺证和只读检查建议
```

## 2. 当前阶段

数仓侧已完成生成器 v2、ODS/DIM/DWD、11 张 DWS、40 指标语义、
Tier0、V-01/V-02、Gate v2、Airflow、观测面和 Trino 查询面。

Agent 侧已完成架构决策和机械基础层：

- config；
- LLM providers/retry/pricing；
- bounded HTTP；
- Airflow/Spark/Generator readers；
- Gate artifact / manifest / partition_status readers 和 Pydantic 类型；
- GateProvider 已拆分为：
  - `GateSourceLoader`：并行读取三类来源；
  - `GateIdentityValidator`：校验 run_id/dt/hash/fingerprint；
  - `GateSetAligner`：Finding 选择与 Gate 集合对齐；
  - `GateFindingMapper`：生成 `GateFindingEvidence`；
  - `GateIntegrityPolicy`：输出 complete/partial/invalid/not_found；
  - `GateProvider.build_evidence()`：唯一公开入口；
- planned / observed lineage readers；
- Gate semantic / metric dictionary readers；
- Trino 只读客户端；
- 预注册 ProbeProvider 与原始结果持久化；
- history document reader；
- Catalog ORM 和只读 repository；
- PostgreSQL/S3 adapters；
- LangGraph PostgreSQL checkpointer 工厂；
- report renderer；
- Skill registry；
- CLI 基础命令；
- 22 个既有单元测试；本轮没有新增测试或 fixtures。

尚未完成：

- `AgentCase` / `EvidenceItem` / `EvidenceBundle`；
- `FactSheet` / `AnalysisClaim` / `ValidationResult` / `AgentRunReport`；
- GateFindingEvidence 到全局 EvidenceItem；
- 其他 provider 的领域 Evidence 转换；
- `CrtAgentState`、LangGraph 节点和条件边；
- checkpoint 的业务状态、pause/resume/cancel；
- Skill 路由、领域 Skill、observed lineage 生产端；
- Agent 领域表和多来源 Evidence 语义。

详细代码状态与待办：

```text
crt-agent/README.md
```

## 3. Agent 目标与边界

Agent 是数仓主链路之外的独立只读诊断服务。

目标：

- 一次完整 Gate run 创建一个 Case；
- 汇集 Gate、运行状态、lineage、语义、Probe、历史接口六类证据；
- 生成确定性事实；
- 判断证据是否足够；
- 必要时执行受控只读 Probe；
- 输出事实、候选假设、缺失证据和检查建议。

不做：

- 重算 Gate；
- Text2SQL；
- 自动重跑、修复、补数、回滚；
- 修改 Gate、Delta、Airflow、Kafka、Redis；
- 把血缘直接当根因；
- GUI、GraphRAG、Neo4j、事故实体图。

技术边界：

- 批日质量按 `dt`；
- 流指标按各自事件时间窗口；
- micro-batch 只提供运行证据；
- **当前流代码没有 Spark watermark**，批次边界不能当完整业务窗口；
- PostgreSQL 与 Airflow 共用实例，但使用独立 `crt_agent` database；
- 报告和大证据写现有 SeaweedFS。

### 3.1 Aegis-DQ 的参考地位

Aegis-DQ 是 CRT Agent 部分最大的外部参考源，也是允许选择性移植源码的代码捐赠源。

本地位置：

```text
/home/henry/projects/reference/aegis_dq/aegis-dq
/home/henry/projects/reference/aegis_dq/crt-total-result.md
```

它不是 CRT 的正式运行时依赖，也不是最终架构权威。正式边界仍以
`project_specs/data_agent/Data_Agent_Discussion.md` 为准。

先读：

1. `CRT_INTEGRATION_PROGRESS.md`：当前 CRT 适配过程、决策、踩坑和真实结果；
2. `../crt-total-result.md`：一次 DeepSeek + Gate artifact 的真实诊断/RCA 输出；
3. `aegis/core/agent.py`、`state.py`：LangGraph 状态和节点编排；
4. `aegis/integrations/crt/run.py`：CRT Gate artifact 入口；
5. `aegis/adapters/warehouse/gateartifactadapter.py`：Gate artifact 转 RuleResult 的原型；
6. `aegis/core/nodes/{diagnose,rca,report}.py`：诊断、结构化 RCA 和报告思路；
7. `aegis/adapters/llm/**`：可选择性移植的 provider、retry 和 pricing。

可以继承：

- State + 分阶段 pipeline；
- provider/adapter 隔离；
- structured diagnosis/RCA；
- LLM provider、retry、pricing；
- report 与 renderer 分离；
- run/decision 记录思路。

不要直接继承为 CRT 正式契约：

- 通用 `DataQualityRule`；
- 把 Gate artifact 伪装成 WarehouseAdapter rule；
- Aegis pass/fail 主状态；
- 通用 Prompt 当 CRT 领域语义；
- 自动 remediation；
- LLM-as-judge。

使用原则：**参考思路、按需移植局部源码、保留 Apache-2.0 来源记录；不要把整个 Aegis package 作为 CRT 正式依赖。**

## 4. 用户与 AI 如何协作

用户负责：

- 核心领域契约；
- Evidence/Facts 语义；
- Evidence Sufficiency；
- Gate Skill；
- `CrtAgentState`；
- LangGraph 节点和条件边；
- Probe 授权；
- observed lineage 语义；
- 人工验收标准。

AI 负责：

- 配置和工程外壳；
- 通用 provider/adapter；
- LLM、retry、pricing；
- report renderer、CLI、migration 样板；
- fixture、测试和文档同步。

默认辅导流程：

1. AI 给模块设计单：职责、原始输入、目标输入/输出、依赖、错误语义、不负责什么、最小测试；
2. 用户写第一版；
3. AI review 职责越界、事实/假设混淆、partial evidence、错误依赖和测试缺口；
4. AI 只补局部示例、机械代码和测试；
5. 用户确认后进入下一模块。

强约束：

- 不要主动写满空骨架来“帮用户想”；
- 用户问“怎么写”时，先讲思路和测试，不直接生成完整实现；
- 用户明确说“代工”时才实现机械模块；
- 业务规则由用户拍板；
- 未定项标“待定”。

## 5. 当前上游入口与下一步

```text
AgentCase → EvidenceItem → EvidenceBundle → Fact/FactSheet
→ CrtAgentState → workflow nodes
```

`GateProvider` 已实现，唯一公开入口为：

```text
build_evidence(request) -> GateEvidenceResult
```

其边界：

```text
读取 Gate report / run_manifest / partition_status
→ 校验 run_id、dt、Gate 集合、contract hash、input fingerprint
→ 转 GateFindingEvidence
→ 解析 primary/affected dataset
→ 返回 complete | partial | invalid | not_found
```

它不解释根因、不选 Skill、不跑 Probe、不重算 Gate。

内部已经拆成：

```text
GateSourceLoader
→ GateIdentityValidator
→ GateSetAligner
→ GateFindingMapper
→ GateIntegrityPolicy
```

下一步不再手写 Gate readers，而是定义全局 `EvidenceItem` / `EvidenceBundle`，
再将 `GateFindingEvidence` 归一化进去。

## 6. 验证与运行

Agent：

```bash
cd crt-agent
./scripts/check.sh
uv run crt-agent --help
```

数仓构建：

```bash
mvn -s RealTime/settings.xml -B clean package
```

完整运行、查询和恢复步骤：

```text
project_specs/overall_spec/Full_Observation_Runbook.md
```

## 7. 活跃风险

- 当前流实现使用 `foreachBatch`，没有 Spark watermark；
- Gate report 尚不完全自描述，`dt` 可能依赖外部传入；
- ODS 可能有 Kafka 重放重复，DWD 才按 `event_id` 去重；
- V-02 流批热度差异可能非零，Gate 当前记 G3 limitation；
- 工作树有大量未提交改动，**禁止 `git reset --hard` / `git checkout --`**。

## 8. 权限与下一步

- 改代码或跑任务前先说一声；
- Docker、联网、沙箱外写入需要申请权限；
- 不删除或覆盖用户现有改动；
- 讨论时给事实和 tradeoff，不做过度评判。

下一步：

1. 确定 `AgentCase` / `EvidenceItem` / `EvidenceBundle`；
2. 把 `GateFindingEvidence` 归一化为全局 EvidenceItem；
3. 实现 `FactSheet` 和 Evidence Sufficiency；
4. 再接 `CrtAgentState`、LangGraph 和 SkillRouter。
