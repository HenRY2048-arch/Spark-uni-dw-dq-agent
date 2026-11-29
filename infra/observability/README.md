# CRT Observability

独立的只读可视化环境，不参与数仓主链路。

## 环境

已安装目录：仓库根目录 `.observability-venv/`（已 gitignore）。

重新安装：

```bash
cd /home/henry/projects/Community_Real_Time
python3.11 -m venv .observability-venv
.observability-venv/bin/pip install -r infra/observability/requirements.txt
```

## 当前依赖

- Streamlit：本地交互界面
- Plotly：图表
- pandas / PyArrow：表格与 Arrow 数据
- DuckDB：轻量只读查询
- deltalake：Python 直接读取 Delta

## 验证

```bash
.observability-venv/bin/python -c \
  "import streamlit, plotly, pandas, pyarrow, duckdb, deltalake; print('OK')"
```

## 启动

```bash
infra/scripts/run_observability.sh
```

浏览器打开：

```text
http://localhost:8501
```

应用只读以下 Delta/对象：

- `ods/events`、`ods/groundtruth`；
- `dim/*`、`dwd/*`、`dws/*`；
- `verify/*`、`semantic/metric_dict`、`ops/*`；
- SeaweedFS Filer 上的 observation JSON；
- 趋势页使用的 `dws/content_daily` 与 `dws/channel_hourly`。

## 实现结构

```text
浏览器
  │ HTTP + WebSocket
  ▼
Streamlit :8501
  │
  ├─ Filer HTTP → observation JSON
  ├─ deltalake → Delta on SeaweedFS
  ├─ DuckDB → DataFrame SQL 聚合
  └─ Plotly → 图表
```

- `app.py`：页面、查询和数据转换；
- `requirements.txt`：Python 依赖版本；
- `../scripts/run_observability.sh`：启动 Streamlit；
- `.observability-venv/`：隔离运行环境。

Streamlit 不是静态文件服务器。浏览器与 Python 服务建立会话；切换快照、页签或渠道筛选时，
Python 会重新执行对应查询，并把新的 Plotly 图表和 DataFrame 推送到页面。

## 页面范围

1. **表浏览**：选择 ODS / 真值 / DIM / DWD / DWS / verify / semantic 表；
   查看 Schema、按 `dt/hour` 过滤、选列、排序、限制行数和下载预览 CSV；
2. 运行总览：observation JSON 的层表行数、事件类型、V-01/V-02 KPI；
3. 核心趋势：`content_daily` 日漏斗和 CTR、`channel_hourly` 渠道差异；
4. Gate / 分区信任：最新 Gate 明细和 `partition_status` 的 `publish_final`。

表浏览直接通过 `deltalake` 读取 Delta 逻辑表，不要求打开 `_delta_log` 或下载 Parquet 文件。

## 与 Data Agent 的关系

**这个可视化器不是 Data Agent 原型。**

它是：

- 人工查看数仓是否完整运行的只读观测器；
- 人工核验 Agent 回答时的比较基线；
- Delta/DuckDB 只读访问方式的验证。

它不是：

- Agent 的路由、工作流、记忆或事故模型；
- Text2SQL；
- 执行器；
- Agent 产品形态；
- Agent 的权威真值来源。

其中可复用的部分只有底层只读访问能力，例如“读取指定分区状态”“读取某日 DWS 聚合”。
Data Agent 的正式边界已由
`project_specs/data_agent/Data_Agent_Discussion.md` 决定：Agent 可通过自己的 provider / Probe
使用受控只读能力，但本 Observer 仍不是 Agent 服务、记忆、事故模型或权威事实源。
