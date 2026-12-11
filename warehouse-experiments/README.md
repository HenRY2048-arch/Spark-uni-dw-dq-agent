# Warehouse Experiment Runner

这个目录只用于**数仓实验**，不会启动、调用或控制 CRT Agent，也不会产生 LLM token 成本。

脚本入口：

```bash
./warehouse-experiments/run_experiment.sh --help
```

完整示例：

```bash
cd /home/henry/projects/Community_Real_Time

./warehouse-experiments/run_experiment.sh \
  --name baseline-current \
  --profile observation-normal \
  --days 3 \
  --lineage on \
  --master 'local[2]' \
  --driver-memory 2g \
  --shuffle-partitions 8
```

`--dt` 默认为 `auto`。脚本会在 ODS 数据生成后自动选择最近一个完整事件日。

自动目标日要求 ODS 至少跨两个事件日；如果只生成了一个事件日，请显式传入
`--dt`。

## 1. 它会做什么

每次运行按以下顺序执行：

```text
准备基础容器
→ 生成独立 Kafka topics
→ 准备独立 Generator 状态目录
→ 启动独立 StreamApp
→ StreamApp 就绪后启动 Generator
→ Generator 持续生产，StreamApp 同时消费、计算和提交
→ Generator 按真实墙钟停止
→ 持续检测 Kafka lag，归零后继续观察静默期
→ 停止 StreamApp
→ BatchApp
→ VerifyApp
→ GateApp
→ 收集 Spark application、Kafka offsets 和实验 manifest
```

因此，流式 trigger 实验不是“先生成完整 ODS，再历史重放”。Generator 与
StreamApp 共享在线并发窗口，但生命周期不同：

```text
StreamApp 生命周期 = 启动预热 + 在线并发窗口 + 尾部排空
Generator 生命周期 = 在线并发窗口
```

Generator 停止后，StreamApp 会继续运行，直到两个实验 topic 的消费 lag
连续保持为零。Batch、Verify 和 Gate 仍然在 StreamApp 停止后执行。

它不会执行：

- `crt-agent run/resume/cancel`；
- Cube Probe；
- Agent LLM 分析；
- Airflow DAG；
- Agent 数据库写入。

## 2. 实验如何与数据一一对应

每次实验都会得到唯一 ID，例如：

```text
exp-20261211-143020-baseline-current-a1b2
```

所有实验输入和输出都隔离到：

```text
s3a://crt-lake/experiments/<experiment_id>/
```

对应 ODS、DIM、DWD、DWS、Verify、Gate 和 checkpoint 都在该前缀下，不会覆盖原始 `crt-lake` 数据。

每次实验还会创建独立 Kafka topics：

```text
crt_<experiment_id>_events
crt_<experiment_id>_truth
```

Generator 使用独立目录：

```text
warehouse-experiments/runs/<experiment_id>/generator-data/
```

只复制初始 seed 文件，不复制原始运行状态、模拟时钟、图变更日志和互动状态。因此实验拥有独立的生成器状态。

脚本会显式覆盖以下 Generator 路径：

```text
mock.run.manifest.dir
mock.clock.file
mock.user.injected.file
mock.graph.state.file
mock.interaction.state.file
```

并在运行前后对原始 `RealTime/data_files` 状态做 SHA-256 对比。任何变化都会使
实验直接失败，避免再次污染原始 Generator 状态。

实验目录结构：

```text
warehouse-experiments/runs/<experiment_id>/
├─ manifest.json
├─ summary.txt
├─ generator-data/
│  ├─ dim_user_profile.csv
│  ├─ dim_item.csv
│  ├─ dim_follow_seed.csv
│  ├─ run_manifest/
│  ├─ graph_state.log
│  ├─ interaction_state.log
│  └─ .sim_clock
├─ offsets/
│  ├─ start.txt
│  ├─ producer-end.txt
|  ├─ end.txt
│  └─ lag-samples.tsv
├─ spark/
│  └─ applications.json
├─ meta/
│  ├─ nproc.txt
│  ├─ free.txt
│  ├─ docker-ps-start.txt
│  └─ docker-stats-start.txt
└─ logs/
   ├─ generator.log
   ├─ stream.log
   ├─ batch.log
   ├─ verify.log
   ├─ gate.log
   └─ resolve-target-dt.log
```

## 3. 必要条件

已有：

- `target/crt-warehouse-0.1.0.jar`；
- `crt-mock-generator:0.1.0` 镜像；
- `infra/seaweedfs/s3.json`；
- Kafka、SeaweedFS、Redis 可启动。

如果 jar 或镜像不存在，可以加入：

```bash
--build
```

脚本会执行现有 Maven 构建和 Generator 镜像构建，不修改源码。

脚本默认通过以下本地入口读取实验状态：

```text
HISTORY_URL=http://localhost:18080
CRT_FILER_URL=http://localhost:8888
CRT_S3_BUCKET=crt-lake
```

如果 Docker 端口或 bucket 不同，可在运行前覆盖这些环境变量。`CRT_FILER_URL`
只用于读取实验自己的 checkpoint offset，不参与正式数仓代码。

为减少实验噪声，正式对照前建议手动停止本次实验不使用的 Cube、Trino 和
Airflow。脚本不会自动停止它们，以免影响你正在使用的环境。

## 4. 参数说明

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--name` | 必填 | 实验名称 |
| `--dt` | `auto` | Gate 目标日，也可以显式指定 `YYYY-MM-DD` |
| `--profile` | `observation-normal` | Generator profile |
| `--days` | `3` | Batch/Verify 重算窗口 |
| `--online-duration-seconds` | profile 中的墙钟时长 | Generator 在线生产窗口 |
| `--target-event-days` | `0` | 显式启用模拟事件天停止条件；默认关闭 |
| `--max-events` | `0` | 显式启用主事件数停止条件；默认关闭 |
| `--lineage on\|off` | `on` | OpenLineage 开关 |
| `--master` | `local[2]` | Spark master |
| `--driver-memory` | `2g` | Spark driver 内存 |
| `--shuffle-partitions` | `8` | `spark.sql.shuffle.partitions` |
| `--conf KEY=VALUE` | 空 | 额外 Spark 配置，可重复 |
| `--reuse-ods-from EXP_ID` | 空 | 复制某个实验的 ODS 后只跑 Batch/Verify/Gate |
| `--reuse-lake-root URI` | 空 | 复制任意兼容 lake root 的 ODS 后只跑 Batch/Verify/Gate |
| `--drain-timeout-seconds` | `300` | 等待 lag 归零的最长时间 |
| `--drain-quiet-seconds` | `30` | lag 归零后必须继续保持零的时长 |
| `--lag-sample-seconds` | `5` | Kafka lag 采样间隔 |
| `--kafka-partitions` | `3` | 实验 topic 分区数 |
| `--skip-bootstrap` | 关闭 | 跳过基础容器启动 |
| `--keep-containers` | 关闭 | 保留实验 Stream 容器，便于调试 |

`--duration-seconds` 和 `--drain-seconds` 仍保留为兼容别名，分别等价于
`--online-duration-seconds` 和 `--drain-quiet-seconds`。

## 5. 每次实验的关键开关

### Generator 数据量

```bash
--online-duration-seconds 600
```

正常情况下，在线实验由真实墙钟时长控制。脚本会读取 profile 中的
`mock.run.duration.seconds`，并将 `target.event.days` 和 `max-events` 默认
覆盖为 `0`，避免实验在设定的在线窗口结束前提前停止。

只有显式传入下面参数时才重新启用另外两个停止条件：

```bash
--target-event-days 2
--max-events 50000
```

三个条件仍然是“任意一个先满足即停止”。如果显式启用事件天或事件数条件，
固定墙钟窗口可能无法跑满，manifest 中的
`generator_limits.*_explicit` 和实际的 `generator_result.stop_reason` 会记录
真实情况。

### 在线并发与排空

流式实验最重要的不是 Generator 和 StreamApp 同时被杀掉，而是两者在在线
阶段真实重叠，并且生产停止后能够有界排空：

```text
StreamApp ready
→ Generator start
→ online phase：生产、消费、计算同时发生
→ Generator stop
→ drain phase：StreamApp 处理剩余 Kafka 数据
→ lag 连续归零
→ StreamApp stop
```

在线阶段和排空阶段的 lag 会写入：

```text
warehouse-experiments/runs/<experiment_id>/offsets/lag-samples.tsv
```

每一行包含时间、阶段、两个 topic 的 log-end offset、Spark 已完成 batch
对应的 checkpoint offset、总 lag，以及 `ods_events` / `ods_truth` 最新
`[ODS]` 日志的：

- batch id；
- batch 日志时间；
- ODS 输出行数。

StreamApp 日志使用 Docker 时间戳实时保存到 `logs/stream.log`，因此可以在
Generator 仍在生产时观察 microbatch 的时间、行数和查询进度，而不是等实验
结束后才取得日志。

已完成的 Kafka offset 不依赖 Kafka consumer-group 提交，而是直接读取
Structured Streaming checkpoint 中最新的 `offsets/<batchId>`。这是
StreamApp 恢复时真正使用的进度，因此比 consumer-group lag 更适合本实验。

排空阶段超时会使实验失败，不会继续用不完整 ODS 运行 Batch：

```bash
--drain-timeout-seconds 600 \
--drain-quiet-seconds 30 \
--lag-sample-seconds 5
```

`drain-quiet-seconds` 应覆盖至少一个 trigger 周期；比较 30 秒 trigger 时，
建议使用 `30` 或更大。`drain-timeout-seconds` 必须大于
`drain-quiet-seconds`。

### OpenLineage A/B

```bash
--lineage off
```

对比时保持数据、seed、事件量和运行资源不变。

### Spark 并行度

```bash
--shuffle-partitions 32
```

也可以传任意现有 Spark 配置：

```bash
--conf spark.sql.adaptive.enabled=true \
--conf spark.sql.adaptive.coalescePartitions.enabled=true
```

### Spark 资源

```bash
--master 'local[4]' --driver-memory 4g
```

当前脚本直接向现有 Spark 容器提交任务。后续接 Spark Standalone 时，只需将 `--master` 改为 `spark://...` 并保证容器网络可达。

## 6. Trigger 当前的配置方式

### Stream trigger interval

Trigger 当前属于数仓源码行为，本脚本不修改数仓源码。代码事实是：

- `OdsWriter.writeEvents` 和 `OdsWriter.writeTruth` 当前显式使用 5 秒 trigger；
- `Tier0` 当前也显式使用 5 秒 trigger；
- 没有 `.trigger(...)` 不等于 0 秒 trigger，而是 Spark 默认的尽快处理模式。

因此比较不同 trigger 时，需要直接修改对应流查询并重新构建 jar，再使用
`--build` 运行。当前 Runner 可以同时记录 Java/Scala 源码所在 Git commit 和
warehouse jar 的运行结果，但它不会在运行时替换 trigger。

ODS trigger 和 Tier0 trigger 是两个独立变量。做 ODS trigger 实验时，Tier0
配置必须保持不变；做 Tier0 trigger 实验时，ODS 配置必须保持不变。

### 代码内部 count/action

Batch、Verify 和 Gate 中的写后 `count()` 目前是代码行为，不能通过环境变量关闭。

可以通过 Spark History 比较 stage 数量，但真正的“关闭 count”实验需要单独实现 benchmark 配置。

## 7. 复用同一批 ODS

部分实验不需要重新生成数据。可以使用：

```bash
--reuse-ods-from <source_experiment_id>
```

它会：

1. 从源实验复制 `ods/events` 和 `ods/groundtruth`；
2. 写入新的实验 lake root；
3. 跳过 Kafka topic、StreamApp 和 Generator；
4. 只运行 BatchApp、VerifyApp 和 GateApp；
5. 不修改源实验的任何数据。

示例：

```bash
./warehouse-experiments/run_experiment.sh \
  --name baseline-reuse-lineage-off \
  --reuse-ods-from exp-20261211-143020-baseline-a1b2 \
  --lineage off \
  --shuffle-partitions 8

./warehouse-experiments/run_experiment.sh \
  --name baseline-reuse-shuffle32 \
  --reuse-ods-from exp-20261211-143020-baseline-a1b2 \
  --lineage off \
  --shuffle-partitions 32
```

如果输入来自原始默认 lake root：

```bash
./warehouse-experiments/run_experiment.sh \
  --name old-ods-lineage-off \
  --reuse-lake-root s3a://crt-lake \
  --lineage off
```

两种复用参数互斥。使用 `--reuse-lake-root` 时会读取：

```text
<URI>/ods/events
<URI>/ods/groundtruth
```

并复制到新实验的独立 root，因此不会改写原始数据。

## 8. 彻底删除一次实验

先预演：

```bash
./warehouse-experiments/cleanup_experiment.sh \
  --experiment-id exp-20261211-143020-baseline-source-a1b2
```

预演不会删除任何内容，只打印：

- 实验专属 lake prefix；
- 实验 Kafka topics；
- 本次实验的 Spark application IDs；
- 本地实验目录。

确认后执行：

```bash
./warehouse-experiments/cleanup_experiment.sh \
  --experiment-id exp-20261211-143020-baseline-source-a1b2 \
  --apply
```

清理范围：

1. 删除 `s3a://crt-lake/experiments/<experiment_id>/`；
2. 删除该实验创建的两个 Kafka topics；
3. 按 manifest 中记录的 application ID 删除 Spark event logs；
4. 如果旧版脚本误写，删除 `RealTime/data_files/run_manifest/<experiment_id>-*.json`；
5. 重启 `crt-history-server`，清理其内存缓存；
6. 删除 `warehouse-experiments/runs/<experiment_id>/`。

不会删除：

- `s3a://crt-lake/ods`、`dwd`、`dws` 等默认数据；
- 其他 `experiments/<experiment_id>/`；
- 默认 Kafka topics；
- CRT Agent、Cube 或 LLM 数据；
- 其他 Spark application 的 event logs。

如果复用了某个实验的 ODS，删除源实验不会自动删除复制出来的后续实验。每个
experiment ID 都必须单独清理。

某些较早的实验可能没有记录完整 application IDs，此时脚本会跳过对应 event
log，但其他可识别目标仍会清理。正式删除前应先看预演输出。

## 9. 实验后如何查看

### 先看 manifest

```bash
cat warehouse-experiments/runs/<experiment_id>/manifest.json
```

其中包含：

- experiment ID；
- Git commit、Generator profile、warehouse 配置和 runner 的 SHA-256 指纹；
- 目标日；
- Generator profile 和停止条件；
- Spark master、内存、shuffle partitions；
- OpenLineage 开关；
- 独立 lake root；
- Kafka topic；
- Kafka start/end offsets；
- pipeline run ID；
- Spark application IDs；
- Generator manifest 路径；
- Gate exit code。

### 查看日志

```bash
ls warehouse-experiments/runs/<experiment_id>/logs/
```

### 查看 Spark History

`spark/applications.json` 中记录了本次实验启动的 Spark 应用。

History Server：

```text
http://localhost:18080
```

### 查看实验数仓

实验 Delta 表位于：

```text
s3a://crt-lake/experiments/<experiment_id>/
```

不会进入默认 CRT lake root。

## 10. 安全边界

- 不删除默认 lake 数据；
- 不删除默认 Kafka topics；
- 不修改现有 Docker volume；
- 不停止原始 `crt-stream` 或 `crt-generator`；
- 如果原始 stream/generator 正在运行，脚本会直接拒绝启动；
- 只停止和删除本次实验创建的 stream/generator 容器；
- 实验数据、topics 和目录默认保留，便于复盘。
