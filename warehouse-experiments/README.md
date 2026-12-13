# 数仓实验脚本使用说明

本目录提供独立数仓实验的启动、配置和清理入口。命令示例均从仓库根目录执行：

```bash
cd /home/henry/projects/Community_Real_Time
```

实验脚本不会启动或调用 CRT Agent，也不会读写 Agent 的 PostgreSQL 表。

## 1. 前置条件

运行实验前需要：

- Docker 与 Docker Compose；
- JDK 11；
- Maven；
- Python 3.11；
- `infra/seaweedfs/s3.json`；
- `infra/jars/` 下的 Spark / Delta / Kafka 运行依赖；
- `target/crt-warehouse-0.1.0.jar`；
- `crt-mock-generator:0.1.0` 镜像。

首次准备或修改源码后，可以执行：

```bash
mvn -o -s RealTime/settings.xml -B -DskipTests package

(
  cd RealTime
  mvn -o -s settings.xml -B -DskipTests package
)

docker compose \
  -f infra/docker-compose.yml \
  --profile generator \
  build generator
```

如果已有最新构建产物，可以直接运行实验，或使用实验脚本的 `--build` 参数。

## 2. 查看命令帮助

```bash
./warehouse-experiments/run_experiment.sh --help
./warehouse-experiments/cleanup_experiment.sh --help
```

## 3. 基本运行方式

最小命令：

```bash
./warehouse-experiments/run_experiment.sh \
  --name my-experiment
```

`--name` 是必填的逻辑实验名称。实验脚本会生成唯一实验 ID：

```text
exp-<timestamp>-<name>-<random-suffix>
```

推荐显式指定运行窗口和负载：

```bash
./warehouse-experiments/run_experiment.sh \
  --name my-experiment \
  --profile observation-normal \
  --stream-topology split \
  --ods-trigger default \
  --tier0-trigger default \
  --load-mode concurrent \
  --online-duration-seconds 600 \
  --master "local[2]" \
  --driver-memory 2g \
  --lineage off \
  --skip-downstream
```

## 4. `run_experiment.sh` 参数

### 4.1 基本参数

| 参数 | 默认值 | 含义 |
|---|---|---|
| `--name NAME` | 必填 | 实验名称，用于生成实验 ID 和目录名 |
| `--dt YYYY-MM-DD\|auto` | `auto` | 下游 Batch/Gate 使用的目标事件日 |
| `--profile PROFILE` | `observation-normal` | Generator profile 名称，对应 `RealTime/config/*.properties` |
| `--days N` | `3` | 下游 Batch/Verify 重算天数 |
| `--lineage on\|off` | `on` | 是否启用 OpenLineage observed lineage |

`--dt auto` 会从生成的 ODS 中解析最近完整事件日。

### 4.2 运行时长

| 参数 | 默认值 | 含义 |
|---|---|---|
| `--online-duration-seconds N` | profile 配置 | Generator 真实墙钟运行时长 |
| `--duration-seconds N` | 同上 | `--online-duration-seconds` 的兼容别名 |
| `--target-event-days N` | `0` | 按模拟事件天停止；`0` 表示禁用 |
| `--max-events N` | `0` | 按主事件数量停止；`0` 表示禁用 |

三个停止条件任一先满足即结束 Generator。

### 4.3 流作业拓扑与 trigger

| 参数 | 默认值 | 含义 |
|---|---|---|
| `--stream-topology MODE` | `combined` | `combined` / `split` / `ods` / `tier0` |
| `--ods-trigger VALUE` | `default` | ODS 两个 query 的 trigger |
| `--tier0-trigger VALUE` | `default` | Tier0 query 的 trigger |

拓扑含义：

```text
combined = ODS events + ODS truth + Tier0 在同一 Spark 应用
split    = ODS 与 Tier0 分别运行在独立 Spark 应用
ods      = 只启动 Kafka → ODS
tier0    = 只启动 ODS → Tier0
```

Trigger 取值：

```text
default  = 不调用 .trigger(...)，使用 Spark Structured Streaming default
N        = N 秒 processing-time trigger
Ns       = N 秒 processing-time trigger，例如 5s、30s
```

`tier0` 拓扑必须配合 `--reuse-ods-from` 或 `--reuse-lake-root`。

### 4.4 加载模式

| 参数 | 默认值 | 含义 |
|---|---|---|
| `--load-mode concurrent` | 默认 | Generator 与流作业同时运行 |
| `--load-mode preload` | — | 先完成 Generator 生产，再启动流作业 |

`preload` 模式可以测量固定积压下的排空过程。

### 4.5 Generator 参数

| 参数 | 默认值 | 含义 |
|---|---|---|
| `--generator-conf KEY=VALUE` | 无 | 向 Generator 透传任意 `-Dkey=value` 配置，可重复 |
| `--generator-target-messages-per-second N` | 关闭 | 按 `generated_events + generated_truths` 控制目标消息速率 |
| `--generator-target-ramp-minutes N` | `0` | 目标消息速率的线性升压时间 |

示例：

```bash
--generator-conf mock.batch.size=8 \
--generator-conf mock.distribution.strategy=hybrid \
--generator-target-messages-per-second 6000 \
--generator-target-ramp-minutes 2
```

显式目标消息速率设置后，会关闭原有 EPS 档位对主循环的控制。

### 4.6 Spark 参数

| 参数 | 默认值 | 含义 |
|---|---|---|
| `--master MASTER` | `local[2]` | Spark master |
| `--driver-memory MEM` | `2g` | driver 内存 |
| `--executor-instances N` | 未设置 | 固定 executor 数量 |
| `--executor-cores N` | 未设置 | 每个 executor 的 cores |
| `--executor-memory MEM` | 未设置 | 每个 executor 的内存 |
| `--cores-max N` | 未设置 | 应用最大 cores |
| `--dynamic-allocation on\|off` | `off` | Spark 动态资源分配 |
| `--aqe on\|off` | `on` | Spark AQE |
| `--aqe-coalesce on\|off` | `on` | AQE partition coalescing |
| `--shuffle-partitions N` | `8` | `spark.sql.shuffle.partitions` |
| `--conf KEY=VALUE` | 无 | 额外的 `spark-submit --conf`，可重复 |

`local[N]` 仅限制 Spark task slot，不限制 JVM、GC 和容器的 OS CPU。

### 4.7 数仓配置覆盖

```text
--warehouse-conf KEY=VALUE
```

向数仓 `Config` 透传 `-Dkey=value`，可重复。

示例：

```bash
--warehouse-conf kafka.max.offsets.per.trigger=300000
--warehouse-conf stream.role=ods
```

### 4.8 复用已有 ODS

| 参数 | 含义 |
|---|---|
| `--reuse-ods-from EXP_ID` | 从历史实验复制 `ods/events` 和 `ods/groundtruth` |
| `--reuse-lake-root URI` | 从任意兼容 lake root 复制 ODS |

两个参数互斥。

复用模式会创建新的实验 Kafka topic 和 lake root，不会修改源实验数据。

示例：

```bash
./warehouse-experiments/run_experiment.sh \
  --name tier0-replay \
  --stream-topology tier0 \
  --reuse-ods-from exp-20261213-232816-ods-trigger-5s-local1-6k-rerun1-8645 \
  --skip-downstream
```

### 4.9 排空参数

| 参数 | 默认值 | 含义 |
|---|---|---|
| `--drain-timeout-seconds N` | `300` | 等待 ODS/Tier0 lag 归零的最大时间 |
| `--drain-quiet-seconds N` | `30` | lag 归零后需要持续保持为 0 的时间 |
| `--drain-seconds N` | 同上 | `--drain-quiet-seconds` 的兼容别名 |
| `--lag-sample-seconds N` | `5` | lag 采样间隔 |

### 4.10 实验生命周期

| 参数 | 含义 |
|---|---|
| `--build` | 构建数仓 jar、Generator jar 和 Generator 镜像 |
| `--skip-bootstrap` | 跳过基础设施启动与检查 |
| `--keep-containers` | 结束后保留本次 Stream 容器 |
| `--skip-downstream` | 跳过 BatchApp、VerifyApp 和 GateApp |

### 4.11 Kafka topic

| 参数 | 默认值 | 含义 |
|---|---|---|
| `--kafka-partitions N` | `3` | 新建实验 Kafka topic 的分区数 |

实验 topic 名称：

```text
crt_<experiment_id>_events
crt_<experiment_id>_truth
```

## 5. 运行目录与产物

每次实验默认产生：

```text
warehouse-experiments/runs/<experiment_id>/
```

主要产物：

```text
manifest.json
summary.txt
offsets/start.txt
offsets/producer-end.txt
offsets/end.txt
offsets/lag-samples.tsv
logs/generator.log
logs/stream*.log
spark/applications.json
spark/spark-confs.txt
meta/generator-confs.txt
meta/warehouse-confs.txt
generator-data/
```

实验 Delta 数据位于：

```text
s3a://crt-lake/experiments/<experiment_id>/
```

不会写入默认 lake root 的业务表。

## 6. Spark History Server

实验脚本会把 Spark event log 写入共享 volume。

入口：

```text
http://localhost:18080
```

`spark/applications.json` 保存本次实验关联的 application 信息。

## 7. 清理实验

默认先 dry-run：

```bash
./warehouse-experiments/cleanup_experiment.sh \
  --experiment-id <experiment_id>
```

确认目标后执行：

```bash
./warehouse-experiments/cleanup_experiment.sh \
  --experiment-id <experiment_id> \
  --apply
```

清理参数：

| 参数 | 含义 |
|---|---|
| `--experiment-id EXP_ID` | 必填，目标实验 ID |
| `--apply` | 实际执行删除；省略时只打印目标 |
| `--no-restart-history` | 删除 event log 后不重启 History Server |

清理范围仅限：

- `s3a://crt-lake/experiments/<EXP_ID>/`；
- manifest 中记录的实验 Kafka topics；
- manifest 中记录的 Spark application event logs；
- `warehouse-experiments/runs/<EXP_ID>/`。

不会删除默认 Kafka topic、默认 lake 表或 CRT Agent 数据。

## 8. 常见运行检查

查看运行状态：

```bash
docker compose -f infra/docker-compose.yml ps -a
docker compose -f infra/airflow/docker-compose.yml ps -a
```

查看实验日志：

```bash
ls warehouse-experiments/runs/<experiment_id>/logs/
tail -f warehouse-experiments/runs/<experiment_id>/logs/stream-ods.log
```

查看 Generator 运行清单：

```bash
cat warehouse-experiments/runs/<experiment_id>/summary.txt
cat warehouse-experiments/runs/<experiment_id>/manifest.json
```

如果原始 `crt-stream` 或 `crt-generator` 正在运行，实验脚本会拒绝启动，避免
污染默认运行状态。
