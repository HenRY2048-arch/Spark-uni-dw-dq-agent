# 内容社区批流一体实时数仓

一个个人练手项目：用模拟生成器提供**带因果链的行为流 + 归因真值**，搭一套**批为真值、流为近似**的内容社区数仓；后续 data agent 作为独立消费者接入。

> 当前状态：数仓与 Gate v2 实现已完成；2026-11-19 已重新生成
> `baseline-20261119-094625-20261119-094813`，Kafka/Redis/SeaweedFS/Airflow 正在运行。
> Trino 475 已登记 30 张 Delta 表，可作为只读 DBeaver 查询面；Gate v2 运行验收仍待执行。
> Aegis 的 CRT Gate 诊断链路已完成一次真实验证；Data Agent 已完成架构决策并实现
> `crt-agent/` 机械基础层，核心契约、State、Skills 和主 pipeline 尚未实现。

## 从这里开始

| 文档 | 用途 |
|---|---|
| [AGENTS.md](./AGENTS.md) | **交接入口**：当前状态、活跃约束、风险、下一步 |
| [project_specs/README.md](./project_specs/README.md) | **文档导航**：按目标选择 Handbook / Reference / Runbook / Evidence |
| [Project_Global_Spec.md](./project_specs/overall_spec/Project_Global_Spec.md) | Reference：项目定位与框架约束 |
| [Metric_Implementation_Guide.md](./project_specs/overall_spec/Metric_Implementation_Guide.md) | Handbook：第一次理解指标链路 |
| [Metric_Cards.md](./project_specs/overall_spec/Metric_Cards.md) | Handbook：40 个指标的逐项通俗说明 |
| [Metric_Definitions.md](./project_specs/overall_spec/Metric_Definitions.md) | Reference：40 指标口径（v1.3 冻结） |
| [Gate_Grading_Scheme.md](./project_specs/overall_spec/Gate_Grading_Scheme.md) | Reference：Gate v2 的 9 条运行正确性规则 |
| [Warehouse_Design.md](./project_specs/overall_spec/Warehouse_Design.md) | Reference：T 层设计与目录契约 |
| [Warehouse_Tables.md](./project_specs/overall_spec/Warehouse_Tables.md) | Reference：表、字段、粒度与分区 |
| [Full_Observation_Runbook.md](./project_specs/overall_spec/Full_Observation_Runbook.md) | **唯一 Tutorial**：从空环境到观测、查询和重置 |
| [Deployment_And_Operations.md](./project_specs/overall_spec/Deployment_And_Operations.md) | Command Reference：组件、命令含义与排错 |
| [infra/trino/README.md](./infra/trino/README.md) | Command Reference：Trino 命令、接口、参数与失败语义 |
| [Acceptance_History.md](./project_specs/overall_spec/Acceptance_History.md) | Evidence：验收数字与已知限制 |
| [History_And_Decisions.md](./project_specs/overall_spec/History_And_Decisions.md) | History：决策原因与变更记录 |
| [Mock_Source_Spec.md](./project_specs/mock_generator/Mock_Source_Spec.md) | Reference：生成器数据契约（契约 v2） |
| [samples/SCHEMA.md](./project_specs/mock_generator/samples/SCHEMA.md) | CSV / JSONL 样本字段字典 |
| [Data_Agent_Discussion.md](./project_specs/data_agent/Data_Agent_Discussion.md) | Decision / Architecture：Agent service、Skills、六类证据、批流时间模型与工程边界 |
| [crt-agent/README.md](./crt-agent/README.md) | Agent 工程目录与职责边界（占位，暂无实现） |

## 架构

```
Mock Generator ──► Kafka(content_events / content_groundtruth)
                         │
          ┌──────────────┴──────────────┐
          ▼                             ▼
   流① Kafka→ODS                流② ODS→Tier0
   (S3 + Delta)                 (热度/作弊/在线 → Redis + heat_snapshot)
          │
          ▼
   批：DIM → DWD → DWS → semantic/metric_dict
          │
          ▼
   verify/attribution + verify/heat → GateApp → ops/run_manifest + partition_status
                                             │
                                             ├─► 人工查询 / Observer
                                             └─► crt-agent（只读）→ facts / hypotheses / report
```

- **批**：DIM / DWD / DWS / 语义层 / 对账全部批侧，按 `dt` 幂等重写。
- **流**：只保留内容热度（F-07）、作弊判定（Q-01）、在线活跃（U-04）。
- **真值**：归因真值走独立 topic，V-01 用 last-touch 对账。
- **调度**：Airflow 已切换为 Docker `LocalExecutor + Postgres`，入口 `http://localhost:8080`（`admin/admin`）；
  当前两个 DAG 已暂停，手工触发。Airflow worker 通过 Docker socket 提交一次性 Spark 容器。

## 快速开始

```bash
# 单次完整流程：构建 → 中间件 → 流 → 生成器 → Batch → Verify → Gate → 观测
PROFILE=observation-normal \
RUN_NAME="observation-normal-$(date +%Y%m%d-%H%M%S)" \
DAYS=3 \
TARGET_DT=auto \
infra/scripts/run_observation.sh
```

逐步命令、每阶段预期状态、通过条件和失败恢复见
[Full_Observation_Runbook.md](./project_specs/overall_spec/Full_Observation_Runbook.md)。
组件落点、配置和调试地图见
[Deployment_And_Operations.md](./project_specs/overall_spec/Deployment_And_Operations.md)。

查询入口：

| 入口 | 用途 |
|---|---|
| `infra/scripts/run_observability.sh` | Streamlit 只读 Observer |
| `bash infra/trino/up.sh` | 登记 Delta 表并启动只读 Trino |

Trino/DBeaver 的完整操作只在
[Full_Observation_Runbook.md](./project_specs/overall_spec/Full_Observation_Runbook.md) §5.14；
命令与接口表见 [infra/trino/README.md](./infra/trino/README.md)。

## 当前边界与已知限制

- 不建应用层；不做个性化推荐服务；推荐系统仅为概念预留证据层。
- 不做终身旅程、不做多触达归因（只 last-touch）。
- Airflow 已以 Docker `LocalExecutor + Postgres` 运行，并验证 scheduler 可提交 Spark；DAG 仍暂停，避免自动抢跑。
- 新的 10-29 完整事件天 Gate 为 `pass_with_limitations`；10-28 起步不完整，10-30 被水位截断。
- ODS 可能含 Kafka 重放重复；DWD 按 `event_id` 去重后才进入指标口径。
- P3.9 已重跑。V-02 因流快照后仍有迟到事件到达，不再是全零：
  p50=0、p95≈7.69%、max≈97.69%，Gate 按 G3 limitation 记录。
- Data Agent 采用独立 service/pipeline 和 Skills；读取 Gate、运行状态、planned/observed lineage、语义知识、受控 Probe 与历史接口，不做 Text2SQL、重跑、修复、补数或回滚。
- 批侧完整 Gate 以事件日 `dt` 为权威审核单元；流侧另行记录事件时间窗口和 micro-batch 运行证据。当前流代码没有配置 Spark watermark，不能把 micro-batch 边界直接当作完整业务窗口。

## 目录

```text
src/main/scala/com/hub/     # 数仓：common / stream / batch / verify / app
RealTime/                   # Mock 生成器（Java）
infra/                      # compose、jar、脚本、Airflow DAG、Trino 查询面
project_specs/              # 框架、口径、表、Gate、运行手册
project_specs/data_agent/   # Data Agent 架构决策
crt-agent/                  # 独立 Agent service 工程骨架（当前无实现）
```
