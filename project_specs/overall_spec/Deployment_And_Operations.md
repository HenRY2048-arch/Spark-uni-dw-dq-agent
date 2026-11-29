# 数仓组件、命令与排错参考

> **文档类型：Reference / Troubleshooting。** 本文只提供组件位置、命令含义和失败排查。
> 端到端执行顺序、每阶段预期状态和教程只在 `Full_Observation_Runbook.md` 维护。
>
> 口径以 `Metric_Definitions.md` 为准，门禁以 `Gate_Grading_Scheme.md` 为准，
> 表结构以 `Warehouse_Tables.md` 为准，验收结果见 `Acceptance_History.md`。
>
> 版本：v1.5（2026-11-19）｜重构：删除与 Full Observation Runbook 重复的教程

---

## 先看这里：按目标选命令

执行流程只查 `Full_Observation_Runbook.md`。本文只用于定位组件和命令：

| 目标 | 命令或入口 |
|---|---|
| 从当前状态完整观测一次 | 唯一教程：`Full_Observation_Runbook.md` |
| 表浏览 ODS/真值/DIM/DWD/DWS | `infra/scripts/run_observability.sh` → `http://localhost:8501` |
| DBeaver 式表浏览 / 跨表 SQL | 教程：`Full_Observation_Runbook.md` §5.14 |
| 已有 ODS，只重跑批层 | 命令表见 §2；执行顺序见 Full Runbook §5.8 |
| 查看当前状态和最近运行 | `infra/scripts/observe_warehouse.sh` |
| 停止流/生成器 | `docker compose -f infra/docker-compose.yml stop stream generator` |
| 命令失败，需要定位 | 先看 §6 调试地图 |

## 0. 一页图

```
[宿主 WSL2：命令入口]
  bootstrap_runtime.sh / run_warehouse.sh / observe_warehouse.sh
  Maven 构建产物 → target/crt-warehouse-0.1.0.jar

[Docker]
  Mock Generator 容器 ──► kafka:19092
  Airflow/PG 容器 ──► Docker socket ──► Spark 一次性容器
                                                     │
                                                     ▼
[Docker: crt-kafka] ──► [Spark: 流①] ──► ods/events（证据层）
        │                    │
        │                    └──────────► ods/groundtruth（[真相层]）
        │                                      │
        │                                      │ 只用于 V-01，不参与指标计算
        │                                      ▼
        │                              verify/attribution
        │                                      ▲
        │                                      │ dwd/interaction + dwd/relation
        │                                      │
        ├──► [Spark: 流②] Tier0（输入只读 ods/events；每微批重算最近 24h）
        │       ├─ F-07 HeatMath 1h/24h → tier0/heat_snapshot + Redis heat
        │       ├─ Q-01 A1/A2 → tier0/cheat_events（跨批可重复，查询去重）
        │       └─ U-04 近15min distinct user → Redis crt:online
        │                                      │
        │                                      ▼
        │                              verify/heat（V-02）
        │
        └──► [Spark: 批] DIM → DWD → DWS → semantic/metric_dict
                                      │
                                      ▼
                             GateApp（9 条运行正确性 Gate）
                                      │
                    ┌─────────────────┼──────────────────┐
                    ▼                 ▼                  ▼
            ops/run_manifest   ops/partition_status   ops/reports
                                      │
                                      ▼
                             看板 / data agent（外部只读）

[存储] crt-s3 / SeaweedFS：s3a://crt-lake/（所有 Delta 表）
[缓存] crt-redis：Tier0 秒级缓存（非真值，TTL 900s）
[控制面] Airflow：只调度批/对账/Gate；StreamApp 常驻，不塞进每日 DAG
```

核心分工：**流负责“此刻的近似”，批负责“最终真值”，Gate 负责“这批数据能不能用”**。data agent 不在这条链路里，只读数仓的读契约。

---

## 1. 组件装在哪里

### 1.1 宿主（WSL2）

| 组件 / 文件 | 位置 | 用途 |
|---|---|---|
| 仓库根 | `/home/henry/projects/Community_Real_Time` | 源码、文档、脚本 |
| 数仓薄 jar | `target/crt-warehouse-0.1.0.jar` | `spark-submit` 的 `--class` 入口 |
| 运行期依赖 | `infra/jars/*.jar` | Delta / Hadoop-AWS / Kafka / Jedis 等，容器只读挂载 |
| 生成器 | `RealTime/` | `mvn -s settings.xml -B clean package` 后运行 fat jar |
| 生成器种子/状态 | `RealTime/data_files/` | 种子 CSV、`.sim_clock`、`dim_user_injected.csv` |
| 启动脚本 | `infra/scripts/run_warehouse.sh`、`run_shell.sh` | 统一 jar 列表、驱动内存、Spark 容器入口 |
| Airflow DAG | `infra/airflow/dags/` | `crt_daily_batch.py`、`crt_weekly_vacuum.py` |
| Airflow 运行状态 | Docker volumes + `infra/airflow/logs/` | Postgres 元数据库、日志、Web UI/scheduler 状态 |
| Airflow 启停 | `infra/airflow/docker-compose.yml` | Docker LocalExecutor + Postgres，Web UI `8080` |
| 备用 Airflow venv | `.airflow-venv/`（gitignore） | 仅本地调试备用，不是当前主路径 |
| 环境编排 | `infra/docker-compose.yml` | Kafka / Redis / SeaweedFS / 按需 Spark |
| Trino 查询面 | `infra/trino/` | Trino 475 + HMS；DBeaver JDBC 与 Delta 表注册 |

### 1.2 Docker 容器

| 容器 | 镜像 | 端口 | 卷 / 关键点 |
|---|---|---|---|
| `crt-kafka` | `apache/kafka:4.1.0` | `9092` EXT / `19092` INT / `9093` CTRL | `kafka-data`；宿主生成器连 `localhost:9092`，Spark 容器连 `kafka:19092` |
| `crt-redis` | `redis/redis-stack-server:latest` | `6379` | `redis-data`；**仅 Tier0 缓存**，maxmemory 512MB / allkeys-lru |
| `crt-s3` | `chrislusf/seaweedfs:latest` | `8333` S3 / `9333` master / `8888` filer | `seaweedfs-data`；S3 path-style，lake root `s3a://crt-lake/` |
| `crt-spark-run-*` | `apache/spark:3.5.3` | 临时 | `run_warehouse.sh` 用 `compose run --rm` 创建；挂载 `RealTime`、`infra`、`target` |
| `crt-trino` | `trinodb/trino:475` | `8081` | 只读查询 ODS/真值/DIM/DWD/DWS/verify/semantic/ops |
| `crt-hive-metastore` | `bitsondatadev/hive-metastore:latest` | Docker 内 `9083` | Delta location 登记；嵌入式 Derby 持久化在 `crt-hive-metastore-state` |

Spark 容器内的挂载点：

```
/opt/crt/RealTime      ← 宿主 RealTime（种子、生成器）
/opt/crt/infra         ← 宿主 infra（jar、脚本、compose）
/opt/crt/warehouse     ← 宿主 target（数仓薄 jar，只读）
```

### 1.3 湖上的目录

| 路径 | 写入方 | 说明 |
|---|---|---|
| `s3a://crt-lake/ods/events/` | 流① | 契约事件，含嵌套 `items` |
| `s3a://crt-lake/ods/groundtruth/` | 流① | 归因真值，独立 topic |
| `s3a://crt-lake/tier0/heat_snapshot/` | 流② | 热度快照，供 V-02；append-only |
| `s3a://crt-lake/tier0/cheat_events/` | 流② | A1/A2 作弊轨迹；append-only，查询去重 |
| `s3a://crt-lake/tier0/cheat_events/` | 流② | A1/A2 作弊轨迹 |
| `s3a://crt-lake/dim/{user,item,edge}/` | 批 | 维表 |
| `s3a://crt-lake/dwd/{exposure,click,consume,interaction,relation,publish,session}/` | 批 | 明细 |
| `s3a://crt-lake/dws/*` | 批 | 11 张主题表 |
| `s3a://crt-lake/verify/{attribution,heat}/` | 批 | V-01/V-02 |
| `s3a://crt-lake/semantic/metric_dict/` | 批 | 40 指标字典 + `limitations` |
| `s3a://crt-lake/ops/run_manifest/` | GateApp | 每次 Gate 执行的清单 |
| `s3a://crt-lake/ops/partition_status/` | GateApp | `dt × table` 的信任状态 |
| `s3a://crt-lake/ops/reports/run_id=.../` | GateApp | `gate-report.json` / `gate-report.md` |

### 1.4 Tier0 速记

Tier0 是第二个流作业，只读 ODS，输出三项：

| 输出 | 落点 |
|---|---|
| 热度 1h/24h | `tier0/heat_snapshot` + Redis |
| A1/A2 作弊轨迹 | `tier0/cheat_events` |
| 近 15 分钟在线 | Redis `crt:online` |

Redis 是缓存，不是真值。详细设计见 `Warehouse_Design.md` 与 `Warehouse_Tables.md` §6。

## 2. 命令索引

| 命令 | 含义 / 副作用 |
|---|---|
| `mvn -s RealTime/settings.xml -B clean package` | 构建数仓 jar |
| `infra/scripts/bootstrap_runtime.sh` | 创建 Kafka topic 和 S3 bucket |
| `infra/scripts/run_warehouse.sh com.hub.app.StreamApp --reset` | 启动流作业；重置该作业 checkpoint |
| `infra/scripts/run_warehouse.sh com.hub.app.BatchApp --step all --days N` | 重算最近 N 个事件天 |
| `infra/scripts/run_warehouse.sh com.hub.app.VerifyApp --days N` | 重算 V-01/V-02 |
| `infra/scripts/run_warehouse.sh com.hub.app.GateApp --stage all` | 生成 Gate manifest/report/status |
| `infra/scripts/run_warehouse.sh com.hub.app.VacuumApp --hours 168` | 回收 Delta 物理文件 |
| `infra/scripts/run_shell.sh <scala>` | 运行带项目配置的 spark-shell 脚本 |
| `infra/scripts/run_observation.sh` | 标准全链路编排 |
| `infra/scripts/observe_warehouse.sh` | 汇总容器、Kafka、Redis、Delta、Verify 和 Gate |
| `infra/scripts/run_observability.sh` | 启动 Streamlit Observer |
| `bash infra/trino/up.sh` | 登记 Delta 表并启动只读 Trino |
| `bash infra/trino/down.sh` | 停止 Trino，保留 HMS 元数据 |
| `infra/airflow/run_local.sh` | 启动宿主 Airflow 备用模式 |
| `infra/airflow/stop_local.sh` | 停止宿主 Airflow 备用模式 |

命令执行顺序、预期输出、成功判据和失败恢复只查 `Full_Observation_Runbook.md`。

---

## 3. 专项入口

| 目标 | 入口 |
|---|---|
| 正常完整运行 | `Full_Observation_Runbook.md` §0 |
| 每日批/Verify/Gate | `Full_Observation_Runbook.md` §5.8–§5.11 |
| Airflow | `infra/airflow/README.md`；执行教程仍在 Full Runbook |
| DBeaver / 跨表 SQL | `Full_Observation_Runbook.md` §5.14 |
| 干净重置 | `Full_Observation_Runbook.md` §10 |

Trino 是人工查询面，也是 Data Agent 受控只读 Probe 的首选执行入口；它本身不是 Agent 服务，
也不改变“批为真值、流为近似”的链路。

---

## 4. 配置与优先级

| 配置 | 默认 | 说明 |
|---|---|---|
| `lake.root` | `s3a://crt-lake` | Delta 湖根 |
| `fs.s3a.endpoint` | `http://seaweedfs:8333` | 容器内 S3 端点；宿主是 `localhost:8333` |
| `fs.s3a.path.style.access` | `true` | SeaweedFS 必须 path-style |
| `kafka.bootstrap.servers` | `kafka:19092` | Spark 容器内 listener |
| `redis.host` / `redis.port` | `redis` / `6379` | Tier0 缓存 |
| `batch.recompute.days` | `2` | BatchApp 默认重算窗口 |
| `mock.data.dir` | `/opt/crt/RealTime/data_files` | Spark 容器内种子目录 |
| `gate.*` | `gate-v2` 默认 | RC 匹配率和 V-02 相对差阈值见 `warehouse.properties` |
| `vacuum.retention.hours` | `168` | VACUUM 保留期 |

优先级：classpath `warehouse.properties` → `-Dconfig.file=<path>` → 任意 `-Dkey=value`。

**容易踩的坑**：所有 `fs.*` 参数必须以 `spark.hadoop.` 前缀进入 SparkSession；直接传 `fs.s3a.endpoint` 会被静默忽略，S3A 会去连真实 AWS，在无网环境里挂住。

---

## 5. 表与信任

| 层 | 表 | 用途 |
|---|---|---|
| 证据 | `ods/events`、`ods/groundtruth` | 原始事件 / 真值；不去重、不展开 |
| 明细 | `dwd/*` | 曝光展开、点击、消费配对、互动、关系、发布、会话 |
| 主题 | `dws/*` | 漏斗/渠道/内容/作者/关系/会话/用户/质量/位置/留存/冷启动 |
| 语义 | `semantic/metric_dict` | 40 指标 + `nature` + `limitations` |
| 对账 | `verify/attribution`、`verify/heat` | V-01 精确率/召回率、V-02 热度偏差 |
| 信任 | `ops/run_manifest`、`ops/partition_status`、`ops/reports` | 运行清单、分区状态、人/机报告 |

`ops/partition_status` 是看板和 agent 的入口：查一行 `dt + table` 就知道能不能用、有什么限制；`ops/run_manifest` 保留每次 Gate 的原始值与处置。

---

## 6. 调试地图

### 6.1 容器 / 存储

| 症状 | 先查 | 处理 |
|---|---|---|
| 写 S3 卡住、不报错 | `docker compose ps` 是否有 `crt-s3` | `docker compose up -d seaweedfs` |
| 容器内解析不到 `seaweedfs` | `docker exec crt-spark-run-* getent hosts seaweedfs` | 确认在同一 compose 网络 |
| S3 鉴权失败 | `infra/seaweedfs/s3.json`（由 `s3.example.json` 复制）与 `warehouse.properties` | access/secret 对齐；path-style |
| Redis 读不到 | `docker exec crt-redis redis-cli ping` | 起 Redis；Tier0 TTL 900s 是正常过期 |
| Kafka 有 topic 没数据 | `kafka-get-offsets.sh` 看 offset | 生成器是否在跑；topic 名是否一致 |

### 6.2 Spark / checkpoint

| 症状 | 先查 | 处理 |
|---|---|---|
| `batch N doesn't exist` | 是否有残留 `crt-spark-run-*` | `docker rm -f` 残留；`StreamApp --reset` |
| `ClassNotFoundException: commons-pool2` | `run_warehouse.sh` 的 jar 列表 | 补 `infra/jars/commons-pool2-*.jar` |
| `NoSuchMethodError: ExpressionSet` | Spark/Delta 版本 | 必须 Spark 3.5.3 + Delta 3.2.1 |
| Spark UI 看不到 | `run_warehouse.sh` 是 `compose run`，默认不发布端口 | 加 `--service-ports` 或看 stdout/容器日志 |
| 想提高日志 | `run_warehouse.sh` 的 `--driver-java-options` | 加 `-Dspark.log.level=INFO` |

### 6.3 数据口径

| 症状 | 先查 | 说明 |
|---|---|---|
| IV-1 曝光不守恒 | ODS 是否重放重复 | Gate 对 ODS 先 `dropDuplicates("event_id")`；DWD 已是去重口径 |
| 点击列 `category` 解析失败 | `DwsBuilder` 的 `clicks` 投影 | 必须带 `author_id/category`；本次已修 |
| IV-1-02 来源链失败 | 点击/互动的 `batch_id` | 检查同 user/session 曝光批次是否保留 |
| IV-1-03 消费配对失败 | ODS enter/leave 与 `dwd/consume` | 检查孤立 leave 和 DWD 配对数 |
| IV-1-04 DIM 解析失败 | DWD 业务键与 DIM | 检查内容/关注目标是否在维表 |
| V-01 突然下降 | 交互类 `channel` | 必须由 `batch_id` 反查曝光批次 |
| V-02 无行 | 该 dt 是否有 Tier0 快照 | 无快照记 G3 limitation，不阻断批侧 |
| 留存 0 | `is_mature` | 窗口未满时为 `false`，0 不代表真实零留存 |

### 6.4 常用检查脚本

```bash
infra/scripts/run_shell.sh /opt/crt/infra/scripts/check_ods.scala
infra/scripts/run_shell.sh /opt/crt/infra/scripts/verify_p3_batch2.scala
infra/scripts/run_shell.sh /opt/crt/infra/scripts/verify_p3_batch3.scala
infra/scripts/run_shell.sh /opt/crt/infra/scripts/verify_p3_batch4.scala
infra/scripts/run_shell.sh /opt/crt/infra/scripts/verify_p3_batch5.scala   # P3.8 信任表 + 对账
```

---

## 7. 当前验收状态与相关文档

本文不再内嵌历次验收数字和已知限制，避免 Runbook 与 Evidence 混用。

- 当前运行状态、下一步和阻塞项：`AGENTS.md`
- P3.8/P3.9 验收数字、对账结果和已知限制：`Acceptance_History.md`
- Gate 判定规则与信任字段：`Gate_Grading_Scheme.md`
- 从空环境开始的逐步教学：`Full_Observation_Runbook.md`
- 历史决策与变更原因：`History_And_Decisions.md`
