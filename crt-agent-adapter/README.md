# CRT Agent Adapter 对接说明

这份文档面向希望将本地数仓对接本项目的开发者或 AI。
由于 Adapter 暂未得到更加全面的测试，欢迎指出 Adapter 及 CRT 的不足之处在 Issues 提出！

核心说明：你只需要告诉 Adapter：

1. 你的数据表在哪里；
2. 你的质量检查结果是什么；
3. 每个质量检查在业务上是什么意思；
4. 你的指标怎么定义；
5. Agent 缺证据时允许执行什么检查。

Adapter 会把这些内容整理成 CRT Agent 能理解的证据，然后调用原有 CRT Agent 完成诊断。

## 1. 这套东西解决什么问题

CRT Agent 原本服务于一个以社媒用户行为为业务底座的数仓。它不是一个能自动理解任意数据库的通用机器人。

Adapter 增加的是一层“翻译”：

```text
你的 Hive / Spark 湖仓 / JDBC 数仓
                  │
                  ▼
         CRT Agent Adapter
   ┌──────────────┼───────────────┐
   ▼              ▼               ▼
你的数据位置    你的 Gate 结果    你的指标和 Skill
   └──────────────┼───────────────┘
                  ▼
           CRT Agent Evidence
                  ▼
     原有 CRT Agent 诊断流程
```

Adapter 不会：

- 把你的数仓数据复制成 CRT 的 DWS；
- 重新执行你的 Gate；
- 要求你使用 CRT 的九个 Gate；
- 要求你实现 CRT 的四十个指标；
- 修改 CRT Agent 的节点、流程图或报告模型。

你的数据仓库仍然是事实来源。Adapter 只负责读取和翻译。

## 2. 先理解三个边界

### 2.1 CRT Agent 是固定的

下面这些属于 CRT Agent 本身：

```text
建立 Case
→ 采集证据
→ 准备语义
→ 生成事实
→ 选择 Skill
→ 判断证据是否充分
→ 必要时受控查询
→ 生成候选解释
→ 机械校验
→ 生成报告
→ 保存结果
```

它的节点顺序、证据权威边界、充分性路由、候选解释校验和报告仍然由 CRT Agent 控制。

你不需要修改这些流程。

### 2.2 你能扩展的是数据、语义和诊断内容

你可以提供：

| 内容 | 你需要做什么 |
|---|---|
| Dataset | 把外部表映射成稳定的 Dataset ID |
| Gate | 写出自己的检查规则和标准结果 |
| Gate 语义 | 解释这个检查在业务上是什么意思 |
| Metric | 定义自己的指标 |
| Skill | 告诉 Agent 这类问题应该怎么查 |
| Probe | 声明允许做哪些补充只读查询 |
| Runtime / Lineage | 提供调度、Spark 运行和血缘读取方式 |

### 2.3 计算统一使用 Spark

Adapter 的目标是让不同仓库共用同一条执行模型：

| 仓库 | 数据读取 | 计算 |
|---|---|---|
| Hive | Spark Hive Catalog | Spark SQL |
| Spark + Delta/Iceberg/Parquet | Spark DataSource | Spark SQL / PySpark |
| JDBC-only | Spark JDBC | Spark SQL |

区别主要在于“怎么读”，而不是“用哪套 Agent 或哪套诊断流程”。

## 3. 安装

### 3.1 准备

你需要：

- Python 3.11；
- `uv`；
- 一个可用的 Spark 3.5 环境；
- 你自己的数仓或测试数据；
- 如果希望保存 CRT Agent 运行状态，还需要 PostgreSQL 和 SeaweedFS/S3。

只做 Profile 校验时，不需要连接 PostgreSQL、SeaweedFS 或 Spark。

### 3.2 安装 Adapter

```bash
cd crt-agent-adapter
uv sync --extra spark
uv run crt-adapter --help
```

Adapter 会引用现有 `crt-agent` 工程，不会修改它。

### 3.3 配置 Adapter 进程

CRT Agent 的数据库和证据存储使用现有 `CRT_AGENT_*` 配置。

```bash
cp .env.example .env
```

编辑 `.env`：

```text
CRT_AGENT_DATABASE_URL=postgresql+psycopg://...
CRT_AGENT_OBJECT_STORE_ENDPOINT=http://...
CRT_AGENT_OBJECT_STORE_ACCESS_KEY=...
CRT_AGENT_OBJECT_STORE_SECRET_KEY=...
CRT_AGENT_OBJECT_STORE_BUCKET=crt-lake
```

不希望调用 LLM 时：

```text
CRT_AGENT_LLM_PROVIDER=none
```

此时 Agent 仍可以生成事实报告，只是不生成候选解释。

## 4. 先跑一个最小例子

仓库带有一个完全离线的 Spark Lakehouse Profile：

```text
profiles/example_spark_lakehouse/
```

它不会连接真实 Spark，只用于验证 Profile、Gate 语义、指标和 Skill 能否正确解析。

```bash
uv run crt-adapter validate profiles/example_spark_lakehouse
```

预期看到：

```text
datasets: ext.orders, ext.payments
gates: EXT-PAY-001
metrics: ext:example-spark-lakehouse:order_conversion_rate
```

同时会生成：

```text
profiles/example_spark_lakehouse/.generated/planned_lineage.json
profiles/example_spark_lakehouse/.generated/adapter_manifest.json
```

`.generated/` 是运行产物，不应提交。

## 5. 从一个模板开始

### 5.1 Spark 湖仓

```bash
cp -R profiles/example_spark_lakehouse profiles/my-warehouse
```

### 5.2 Hive

```bash
cp -R profiles/template_hive profiles/my-hive
```

### 5.3 JDBC

```bash
cp -R profiles/template_jdbc profiles/my-jdbc
```

然后修改 `profile.yaml`。

## 6. Profile 每个部分怎么填

### 6.1 Profile 基本信息

```yaml
schema_version: crt-agent-adapter-profile-v1
profile_id: my-warehouse
domain: order-analytics
```

- `profile_id` 必须稳定，用于证据来源和审计；
- `domain` 只是业务说明；
- 不要用个人信息或临时环境名做 ID。

### 6.2 Spark 设置

```yaml
warehouse:
  kind: spark_lakehouse
  spark:
    master: "yarn"
    app_name: my-crt-adapter
    config:
      spark.sql.session.timeZone: Asia/Shanghai
```

可选仓库类型：

```text
hive
spark_lakehouse
jdbc
```

如果使用 Spark Connect：

```yaml
spark:
  remote: sc://spark-connect.example:15002
```

### 6.3 Dataset 映射

Dataset 是 Adapter、Gate、指标和 Agent 共同使用的“逻辑表名”。

```yaml
datasets:
  - dataset_id: ext.orders
    layer: dwd
    aliases:
      - dwd_orders
    format: delta
    locator: s3a://my-lake/dwd/orders
    partition_columns:
      - dt
    event_time_column: event_ts
```

重点字段：

| 字段 | 含义 |
|---|---|
| `dataset_id` | 稳定逻辑 ID，Gate 和 Skill 应引用它 |
| `aliases` | 兼容旧名称 |
| `format` | `hive/delta/iceberg/parquet/jdbc/...` |
| `locator` | Hive 表名、路径或 JDBC 对象 |
| `partition_columns` | 时间或日期分区字段 |
| `event_time_column` | 判断事件窗口时使用的时间字段 |

#### Hive 示例

```yaml
format: hive
catalog: hive_prod
locator: analytics.dwd_orders
```

#### Spark Delta/Iceberg 示例

```yaml
format: delta
locator: s3a://my-lake/dwd/orders
```

或：

```yaml
format: iceberg
catalog: spark_catalog
locator: prod.dwd.orders
```

#### JDBC 示例

```yaml
warehouse:
  options:
    url: "${MY_JDBC_URL}"
    user: "${MY_JDBC_USER}"
    password: "${MY_JDBC_PASSWORD}"

datasets:
  - dataset_id: ext.orders
    format: jdbc
    locator: orders
    options:
      dbtable: public.orders
      partitionColumn: id
      lowerBound: "1"
      upperBound: "1000000"
      numPartitions: "16"
```

JDBC 大表不要默认全量扫描。优先配置分区、分页、谓词下推，或者先由外部 Spark 作业生成只读快照。

## 7. Gate 怎么写

CRT Agent 不执行 Gate。你们自己的 Spark 作业或其他质量平台执行 Gate，Adapter 读取标准结果。

一个 Gate 需要两部分：

1. 可执行规则；
2. Agent 可以理解的语义和诊断说明。

### 7.1 标准 Gate 结果

```json
{
  "run_id": "ext-gate-demo",
  "generated_at": "2026-12-11T10:00:00+08:00",
  "policy_version": "external-gate-v1",
  "contract_hash": "example-contract-hash",
  "input_fingerprint": "example-input-fingerprint",
  "overall": "blocked",
  "gates": [
    {
      "id": "EXT-PAY-001",
      "class": "IV",
      "level": 1,
      "table": "ext.payments",
      "status": "blocked",
      "metric_value": 7.0,
      "threshold": "orphan_payment_count = 0",
      "action": "G0",
      "detail": "orphan_payment_count=7"
    }
  ],
  "limitations": [],
  "approvals_required": []
}
```

支持的结果位置：

- `local_json`：本地文件；
- `spark_text_json`：Spark 可读取的 HDFS/S3 路径。

```yaml
gate_results:
  kind: spark_text_json
  path_template: hdfs://cluster/crt-gates/{gate_run_id}/gate-report.json
```

### 7.2 Gate 语义

语义文件使用 CRT 现有的“语义类型 + 类型版本 + Gate 实例”模型。

不用把它理解成一份 Prompt。它的作用是告诉 Agent：

- 这个 Gate 检查什么；
- blocked 是什么意思；
- 使用哪些连接键和条件；
- 哪些原因不能直接推断；
- 缺什么证据时应停止。

可以从以下文件复制后修改：

```text
profiles/example_spark_lakehouse/semantics/catalog.yaml
```

### 7.3 Gate ID 可以自己定

例如：

```text
EXT-PAY-001
SALES-ORDER-003
OPS-FRESHNESS-01
```

不需要把自己的 Gate 伪装成 CRT 的 `IV-1-03`。

## 8. 指标怎么写

指标文件：

```text
metrics/metrics.yaml
```

示例：

```yaml
metrics:
  - metric_id: ext:my-warehouse:order_conversion_rate
    version: "1"
    name: 订单转化率
    definition: 支付成功订单数除以创建订单数
    numerator: captured_order_count
    denominator: created_order_count
    grain: dt
    dims: channel,region
    tier: 2
    source_fields: ext.orders,ext.payments
    recomputable: true
    truth_source: —
    nature: 业务
    limitations: 仅统计目标事件日
    query_table: ext.orders
    query_mode: compute_on_demand
    read_only: true
```

最少要让人能判断：

- 指标在算什么；
- 分子和分母是什么；
- 时间粒度是什么；
- 读哪些 Dataset；
- 有哪些限制。

## 9. Skill 怎么写

Skill 是 Agent 的“排查手册”。

```text
skills/
└─ diagnose-my-gate/
   └─ SKILL.md
```

最小示例：

```markdown
---
name: diagnose-my-gate
version: "1"
status: active
description: 诊断订单支付配对失败
triggers:
  gate_ids:
    - EXT-PAY-001
  gate_statuses:
    - blocked
  fact_types:
    - gate_status
    - gate_metric_value
required_evidence:
  - gate
  - semantic
optional_evidence:
  - runtime
  - lineage
  - probe
forbidden_evidence:
  - history
allowed_probe_ids:
  - ext.order_orphan_payments
---

# 诊断订单支付配对

## 诊断顺序

1. 确认 Gate 状态与指标；
2. 检查订单和支付的连接键；
3. 检查目标日分区和跨日边界；
4. 检查 Spark 运行状态；
5. 缺样本时提出受控查询。

## 证据不足时

- 缺 Gate 语义：停止业务解释；
- 缺运行状态：不能断言作业失败；
- 缺样本：不能确认根因。
```

Agent 会自动发现这个目录，不需要修改 Router。

## 10. Probe 怎么接

Probe 用来在证据不足时做一次受控只读补充查询。

CRT Agent 固定负责：

```text
是否允许 Probe
→ 单轮 Probe
→ 小样本
→ 人工审批
→ 正式查询
→ 保存原始结果
→ 重新生成事实
```

Adapter 提供的是查询后端。

Profile 中可以配置 Python entrypoint：

```yaml
probe_backend:
  entrypoint: my_company.crt_probe:build_binding
  options:
    catalog: spark_catalog
```

插件工厂接收 `ProbePluginContext`，返回：

```python
ProbeBinding(
    client=my_spark_query_client,
    capabilities=(...),
)
```

`client` 必须兼容现有 Probe 节点使用的两个方法：

```python
async def meta() -> dict: ...

async def load(
    query,
    *,
    object_store=None,
    raw_ref=None,
) -> CubeQueryResult: ...
```

你可以把 `query` 当作逻辑查询，在插件中将它编译成 Spark SQL。

当前没有提供官方 Spark 查询客户端实现，需要按你的 Spark 提交入口编写插件。

## 11. 验证 Profile

```bash
uv run crt-adapter validate profiles/my-warehouse
```

这一步检查：

- YAML 和字段；
- Dataset ID 与别名；
- Dataset 依赖；
- Gate 引用的 Dataset；
- Gate 语义；
- 指标；
- 环境变量。

它不会连接外部数仓。

## 12. 导入 Gate 语义

CRT Agent 的语义运行时权威在 PostgreSQL。

先确保 `crt-agent` 数据库已经执行过现有 Alembic 迁移，然后：

```bash
uv run crt-adapter install-semantics profiles/my-warehouse
```

外部 Gate ID 和版本会进入现有语义表，不会被改写成 CRT 九个 Gate。

## 13. 运行 Agent

```bash
uv run crt-adapter run profiles/my-warehouse \
  --gate-run-id ext-gate-demo \
  --dt 2026-12-11 \
  --run-id demo-run-001
```

执行过程中：

1. Adapter 读取外部 Gate 结果；
2. 将 Gate 和指标转换为 Evidence；
3. 使用现有 CRT Agent 图；
4. 生成 SemanticContext 和 FactSheet；
5. 选择你的 Skill；
6. 根据证据决定事实报告、Probe 或分析；
7. 保存报告。

未配置 LLM 时：

```text
CRT_AGENT_LLM_PROVIDER=none
```

结果会是 facts-only 报告。

## 14. 人工审批 Probe

运行暂停后：

```bash
uv run crt-adapter resume profiles/my-warehouse <run_id> \
  --probe-decision approve \
  --reason "sample matches diagnostic intent"
```

可选决定：

```text
approve
reject
regenerate
```

`regenerate` 当前结束本次 Probe，不会自动发起下一轮。

## 15. 不要修改什么

不要修改：

- `crt-agent/src/`；
- CRT Agent 的 11 个节点；
- LangGraph 拓扑；
- `CrtAgentState`；
- Sufficiency 路由；
- Claim 机械校验；
- 报告权威级别；
- Core 的检查点与持久化。

如果你想修改这些，通常说明当前 Adapter 契约不够用。应先讨论是否需要 CRT Agent Kernel 新版本，而不是在某个 Profile 里私自改流程。

## 16. 常见问题

### `Semantic catalog not found`

检查 `profile.yaml` 中 `semantic_catalog_path` 是否相对于 Profile 目录正确。

### `Required environment variable is not set`

Profile 使用了 `${VAR}`，先设置环境变量，或写入 Adapter 的 `.env`。

### Gate 语义存在但 Agent 说证据不足

检查：

- Gate 结果中的 `policy_version`；
- 语义文件中的 `gate_version`；
- Gate ID 是否完全一致；
- Dataset ID 是否存在；
- Skill 是否 active；
- triggers 是否匹配。

### 有事实报告但没有候选解释

常见原因：

- 没有配置 LLM；
- 没有匹配的 active Skill；
- 必需证据不足；
- 语义不完整；
- Sufficiency 主动降级为 facts-only。

### JDBC 任务读得很慢

不要把 OLTP 全表直接拉进 Spark。增加分区、过滤、查询超时，并考虑先物化只读快照。

