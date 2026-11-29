# 数仓运行正确性 Gate（Gate v2）

> **文档类型：Reference / Normative。**
>
> 版本：v5（2026-11-26）｜状态：**当前实现与决议基线；Gate v2 已形成真实运行产物，正式验收结论仍按具体运行证据判断**
>
> 本文只定义数仓运行期 Gate，不定义通用数据质量监控。

## 1. 目标与边界

Gate 回答一个问题：

> 后端已经保证输入合法后，数据经过本数仓的读取、去重、关联、配对、聚合与重算，是否仍然正确、完整、可对账？

因此 Gate 只检查：

- 数仓运行后才能出现的异常；
- 网络、存储、调度或人工误操作可能导致的数据丢失和错配；
- 数仓自身实现的独立结果对账。

Gate 不重新检查上游后端已经保证的普通字段合法性，也不承担分布监控。

## 2. 保留的分类

| 前缀 | 含义 | 职责 |
|---|---|---|
| `DR` | Data Readiness | 输入是否可供 Gate 执行 |
| `IV` | Invariant | 数仓内部完整性、关联性和跨层守恒 |
| `RC` | Reconciliation | 数仓输出与独立结果对账 |

编号格式仍为：

```text
类别-层级-序号
```

层级只用于稳定编号，不再扩张为多层通用质量体系。

## 3. 状态与处置

| Status | 含义 |
|---|---|
| `pass` | 当前检查未发现异常 |
| `pass_with_limitations` | 有已知差异，但不阻断当前结果 |
| `needs_confirmation` | 需要人工判断后继续 |
| `blocked` | 当前数仓结果不成立 |

当前规则主要使用：

| 场景 | Status | Action | 退出码 |
|---|---|---|---|
| 检查通过 | `pass` | `G4` | 0 |
| 归因高精确率但召回不足 | `pass_with_limitations` | `G2` | 0 |
| 热度流批差异 | `pass_with_limitations` | `G3` | 0 |
| 人工确认 | `needs_confirmation` | `G1h` | 2 |
| 输入缺失、链路断裂、守恒失败 | `blocked` | `G0` | 1 |

## 4. 最终规则注册表

### 4.1 DR：输入前置条件

| ID | 检查 | 通过条件 | 失败处置 |
|---|---|---|---|
| `DR-1-01` | 目标日 `ods/events` 是否可读且非空 | 事件数 `> 0` | `blocked/G0` |

这是 Gate 执行前置条件，不是业务质量规则。

### 4.2 IV-1：DWD 内部完整性

| ID | 检查 | 通过条件 | 失败处置 |
|---|---|---|---|
| `IV-1-01` | 曝光展开守恒 | `dwd/exposure` 行数 = ODS 去重后 `Σ size(items)` | `blocked/G0` |
| `IV-1-02` | 点击与互动来源链闭环 | `dwd/click`、`dwd/interaction` 中带 `batch_id` 的事件，能在同一 user/session 的曝光批次中找到 | `blocked/G0` |
| `IV-1-03` | 消费配对闭环 | 每条 `leave_item` 有同 session/item 的前序 `enter_item`，且 DWD consume 行数等于匹配 leave 数 | `blocked/G0` |
| `IV-1-04` | DIM 业务键解析 | DWD 关键 `item_id` 能命中 `dim/item`，follow 的 `target_user_id` 能命中 `dim/user` | `blocked/G0` |

这些规则检查的是数仓组件边界，不是重复校验后端字段。

### 4.3 IV-2：DWD → DWS 事实守恒

| ID | 检查 | 通过条件 | 失败处置 |
|---|---|---|---|
| `IV-2-01` | DWS 漏斗事实守恒 | funnel 的曝光/点击/消费/互动总量分别等于 DWD 四表 | `blocked/G0` |
| `IV-2-03` | 作者曝光总量守恒 | `dws/author_daily.exposure_cnt` 总和 = DWD 曝光数 | `blocked/G0` |

### 4.4 RC：独立结果对账

| ID | 输入 | 检查 | 失败处置 |
|---|---|---|---|
| `RC-2-01` | `verify/attribution` | truth 左连接 DWD，精确率 ≥0.99 且 `missing_cnt=0` | 高精确率但召回不足记 limitation；否则 `blocked/G0` |
| `RC-2-02` | `verify/heat` | 流侧快照与批侧同锚点重算的最大相对差 ≤ `1e-9` | 无快照、null 或超阈值记 limitation/G3 |

`RC` 是现有系统自身实现的 Reconcile 检查，不是外部规则。

## 5. Stage 选择

| Stage | 执行规则 |
|---|---|
| `dr` | DR |
| `dwd` | DR + IV-1 |
| `dws` | DR + IV-1 + IV-2 |
| `verify` | DR + IV-1 + IV-2 + RC |
| `all` | 与 `verify` 相同 |

`fx` stage 已移除。Gate 不再包含等待重试模式。

## 6. 逐表信任输出

Gate 继续写：

- `ops/run_manifest`：一行一条规则结果，append-only；
- `ops/partition_status`：`dt × 规范表` 的最终状态；
- `ops/reports/run_id=.../gate-report.json`；
- `ops/reports/run_id=.../gate-report.md`。

没有专用规则的表不会默认 `pass`，而是继承上游状态并标记：

```text
no dedicated gate for this table; status inherited from upstream
```

## 7. 已移除规则

以下规则不属于当前数仓运行正确性 Gate：

```text
DR-2-01
DR-3-01
DR-4-01
DR-4-02
IV-2-02
CV-1-01
CV-2-01
CV-3-01
QL-1-01
QL-2-01
QL-2-02
FX-1-01
FX-2-01
FX-3-01
```

移除原因：

- 与 `DR-1-01` 重复；
- 属于调度水位或运行监控；
- 属于统计漂移监控；
- 属于代码内部恒等式；
- 属于语义字典构建校验；
- 属于生成器夹具或契约测试。

当前阶段不建设独立的数据质量监控体系。

## 8. 与下游 Data Agent 的边界

Agent 是数仓主链路之外的独立只读诊断服务，不负责指标问答、Text2SQL 或执行型运维。

它读取：

1. Gate 结果与直接证据；
2. 组件运行状态；
3. 目录与 planned / observed lineage；
4. Gate 与业务语义；
5. 受控只读 Probe；
6. 历史/人工证据接口（当前只占位，不实现领域功能）。

它可以：

- 汇总哪些表和分区未通过；
- 指出直接失败规则与证据；
- 结合实际运行状态和血缘给出候选影响范围；
- 在证据充分时形成受限诊断假设；
- 通过参数化只读 Probe 补充证据；
- 明确缺失证据。

它不可以：

- 把血缘推断直接表述为根因事实；
- 自由生成并执行 Text2SQL；
- 修改 Gate、数据或调度状态；
- 在证据不足时强行给出原因。

时间边界：

- 一次完整 Gate run 是批侧默认分析单元；
- 日级 Gate 以事件日 `dt` 为权威范围；
- 流指标按 F-07/Q-01/U-04 各自事件时间窗口形成质量证据；
- micro-batch 只表示处理和运行范围，不等于完整业务窗口；
- 当前 CRT 流代码没有配置 Spark watermark，不能把 micro-batch 边界或 `max(event_ts)` 直接当作水位。

Agent 的详细决策见 `../data_agent/Data_Agent_Discussion.md`。

## 9. 变更记录

| 日期 | 变更 |
|---|---|
| 2026-10-20 | Gate v1：六类、四层、20 条规则 |
| 2026-11-18 | **Gate v2：收缩为 DR/IV/RC 三类、9 条规则；删除 CV/QL/FX 与重复/监控型规则；新增来源链、消费配对和 DIM 解析规则；移除 `fx` stage 与 `--wait`** |
| 2026-11-26 | 更新下游 Agent 边界：六类证据、完整 Gate run 分析单元、流窗口与 micro-batch 分层，并澄清当前流实现没有 Spark watermark |
