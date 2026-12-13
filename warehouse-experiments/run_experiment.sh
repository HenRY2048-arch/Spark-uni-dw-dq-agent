#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE="$ROOT/infra/docker-compose.yml"
RUNS_ROOT="$SCRIPT_DIR/runs"
HISTORY_URL="${HISTORY_URL:-http://localhost:18080}"
CRT_FILER_URL="${CRT_FILER_URL:-http://localhost:8888}"
CRT_S3_BUCKET="${CRT_S3_BUCKET:-crt-lake}"

usage() {
  cat <<'EOF'
Usage:
  ./run_experiment.sh --name <name> [options]

Required:
  --name NAME                 Human-readable experiment name.
  --dt YYYY-MM-DD|auto        Gate target event date (default: auto).

Options:
  --profile PROFILE           Generator profile (default: observation-normal).
  --days N                    Batch/Verify recompute days (default: 3).
  --online-duration-seconds N Generator wall-clock load window; empty uses profile.
  --duration-seconds N        Legacy alias for --online-duration-seconds.
  --target-event-days N       Explicit event-day stop; default disables this limit.
  --max-events N              Explicit event-count stop; default disables this limit.
  --lineage on|off            OpenLineage enabled (default: on).
  --stream-topology MODE      combined | split | ods | tier0 (default: combined).
                              split runs ODS and Tier0 as separate Spark applications.
  --ods-trigger VALUE         default | N | Ns (default: default).
  --tier0-trigger VALUE       default | N | Ns (default: default).
  --load-mode MODE            concurrent | preload (default: concurrent).
                              preload fills Kafka before starting stream apps.
  --generator-conf KEY=VALUE  Extra Generator config; repeatable.
                              Examples: mock.load.tier=ramp,
                              mock.eps.ramp.start=100.
  --generator-target-messages-per-second N
                              Closed-loop events+truth generation target.
  --generator-target-ramp-minutes N
                              Linear ramp time for the message-rate target.
  --warehouse-conf KEY=VALUE  Extra warehouse Config property; repeatable.
                              Example: kafka.max.offsets.per.trigger=100000.
  --master MASTER             Spark master (default: local[2]).
  --driver-memory MEM         Spark driver memory (default: 2g).
  --executor-instances N      Fixed number of executors when supported.
  --executor-cores N          Fixed cores per executor when supported.
  --executor-memory MEM       Fixed executor memory when supported.
  --cores-max N               Fixed maximum application cores when supported.
  --dynamic-allocation MODE   on | off (default: off).
  --aqe MODE                  on | off (default: on).
  --aqe-coalesce MODE         on | off (default: on).
  --shuffle-partitions N      spark.sql.shuffle.partitions (default: 8).
  --conf KEY=VALUE            Extra spark-submit config; repeatable.
  --reuse-ods-from EXP_ID     Reuse ODS events/truth from a previous experiment.
                              Skips Generator and new Kafka topics; tier0 topology
                              can replay the copied ODS.
  --reuse-lake-root URI       Reuse ods/events and ods/groundtruth from a lake root,
                              for example s3a://crt-lake. Mutually exclusive with
                              --reuse-ods-from.
  --drain-timeout-seconds N   Maximum wait for pipeline lag to reach zero (default: 300).
  --drain-quiet-seconds N     Required zero-lag period before stopping streams (default: 30).
  --lag-sample-seconds N      Pipeline lag sampling interval (default: 5).
  --drain-seconds N           Legacy alias for --drain-quiet-seconds.
  --kafka-partitions N        New experiment topic partition count (default: 3).
  --build                     Rebuild warehouse jar and generator image.
  --skip-bootstrap            Do not call bootstrap_runtime.sh.
  --keep-containers           Do not remove experiment stream containers on exit.
  --skip-downstream           Skip BatchApp, VerifyApp, and GateApp after streaming.
  --help                      Show this help.

This script never invokes crt-agent and never reads/writes CRT Agent tables.
EOF
}

fail() {
  echo "ERROR: $*" >&2
  exit 2
}

NAME=""
TARGET_DT="auto"
PROFILE="${PROFILE:-observation-normal}"
DAYS="${DAYS:-3}"
DURATION_SECONDS="${DURATION_SECONDS:-}"
TARGET_EVENT_DAYS="${TARGET_EVENT_DAYS:-}"
MAX_EVENTS="${MAX_EVENTS:-}"
LINEAGE_ENABLED="${LINEAGE_ENABLED:-true}"
STREAM_TOPOLOGY="${STREAM_TOPOLOGY:-combined}"
ODS_TRIGGER="${ODS_TRIGGER:-default}"
TIER0_TRIGGER="${TIER0_TRIGGER:-default}"
LOAD_MODE="${LOAD_MODE:-concurrent}"
SPARK_MASTER="${SPARK_MASTER:-local[2]}"
DRIVER_MEMORY="${DRIVER_MEMORY:-2g}"
EXECUTOR_INSTANCES="${EXECUTOR_INSTANCES:-}"
EXECUTOR_CORES="${EXECUTOR_CORES:-}"
EXECUTOR_MEMORY="${EXECUTOR_MEMORY:-}"
CORES_MAX="${CORES_MAX:-}"
DYNAMIC_ALLOCATION_ENABLED="${DYNAMIC_ALLOCATION_ENABLED:-false}"
AQE_ENABLED="${AQE_ENABLED:-true}"
AQE_COALESCE_ENABLED="${AQE_COALESCE_ENABLED:-true}"
SHUFFLE_PARTITIONS="${SHUFFLE_PARTITIONS:-8}"
DRAIN_TIMEOUT_SECONDS="${DRAIN_TIMEOUT_SECONDS:-300}"
DRAIN_QUIET_SECONDS="${DRAIN_QUIET_SECONDS:-30}"
LAG_SAMPLE_SECONDS="${LAG_SAMPLE_SECONDS:-5}"
KAFKA_PARTITIONS="${KAFKA_PARTITIONS:-3}"
DO_BUILD=false
SKIP_BOOTSTRAP=false
KEEP_CONTAINERS=false
SKIP_DOWNSTREAM=false
EXTRA_CONFS=()
GENERATOR_CONFS=()
WAREHOUSE_CONFS=()
GEN_TARGET_MESSAGES_PER_SECOND="${GEN_TARGET_MESSAGES_PER_SECOND:-}"
GEN_TARGET_RAMP_MINUTES="${GEN_TARGET_RAMP_MINUTES:-}"
REUSE_ODS_FROM="${REUSE_ODS_FROM:-}"
REUSE_LAKE_ROOT="${REUSE_LAKE_ROOT:-}"
TARGET_EVENT_DAYS_EXPLICIT=false
MAX_EVENTS_EXPLICIT=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --name) NAME="${2:?}"; shift 2 ;;
    --dt) TARGET_DT="${2:?}"; shift 2 ;;
    --profile) PROFILE="${2:?}"; shift 2 ;;
    --days) DAYS="${2:?}"; shift 2 ;;
    --online-duration-seconds|--duration-seconds) DURATION_SECONDS="${2:?}"; shift 2 ;;
    --target-event-days)
      TARGET_EVENT_DAYS="${2:?}"
      TARGET_EVENT_DAYS_EXPLICIT=true
      shift 2
      ;;
    --max-events)
      MAX_EVENTS="${2:?}"
      MAX_EVENTS_EXPLICIT=true
      shift 2
      ;;
    --lineage)
      case "${2:?}" in
        on|true) LINEAGE_ENABLED=true ;;
        off|false) LINEAGE_ENABLED=false ;;
        *) fail "--lineage must be on or off" ;;
      esac
      shift 2
      ;;
    --stream-topology) STREAM_TOPOLOGY="${2:?}"; shift 2 ;;
    --ods-trigger) ODS_TRIGGER="${2:?}"; shift 2 ;;
    --tier0-trigger) TIER0_TRIGGER="${2:?}"; shift 2 ;;
    --load-mode) LOAD_MODE="${2:?}"; shift 2 ;;
    --generator-conf) GENERATOR_CONFS+=("${2:?}"); shift 2 ;;
    --generator-target-messages-per-second)
      GEN_TARGET_MESSAGES_PER_SECOND="${2:?}"
      shift 2
      ;;
    --generator-target-ramp-minutes)
      GEN_TARGET_RAMP_MINUTES="${2:?}"
      shift 2
      ;;
    --warehouse-conf) WAREHOUSE_CONFS+=("${2:?}"); shift 2 ;;
    --master) SPARK_MASTER="${2:?}"; shift 2 ;;
    --driver-memory) DRIVER_MEMORY="${2:?}"; shift 2 ;;
    --executor-instances) EXECUTOR_INSTANCES="${2:?}"; shift 2 ;;
    --executor-cores) EXECUTOR_CORES="${2:?}"; shift 2 ;;
    --executor-memory) EXECUTOR_MEMORY="${2:?}"; shift 2 ;;
    --cores-max) CORES_MAX="${2:?}"; shift 2 ;;
    --dynamic-allocation)
      case "${2:?}" in
        on|true) DYNAMIC_ALLOCATION_ENABLED=true ;;
        off|false) DYNAMIC_ALLOCATION_ENABLED=false ;;
        *) fail "--dynamic-allocation must be on or off" ;;
      esac
      shift 2
      ;;
    --aqe)
      case "${2:?}" in
        on|true) AQE_ENABLED=true ;;
        off|false) AQE_ENABLED=false ;;
        *) fail "--aqe must be on or off" ;;
      esac
      shift 2
      ;;
    --aqe-coalesce)
      case "${2:?}" in
        on|true) AQE_COALESCE_ENABLED=true ;;
        off|false) AQE_COALESCE_ENABLED=false ;;
        *) fail "--aqe-coalesce must be on or off" ;;
      esac
      shift 2
      ;;
    --shuffle-partitions) SHUFFLE_PARTITIONS="${2:?}"; shift 2 ;;
    --conf) EXTRA_CONFS+=("${2:?}"); shift 2 ;;
    --reuse-ods-from) REUSE_ODS_FROM="${2:?}"; shift 2 ;;
    --reuse-lake-root) REUSE_LAKE_ROOT="${2:?}"; shift 2 ;;
    --drain-timeout-seconds) DRAIN_TIMEOUT_SECONDS="${2:?}"; shift 2 ;;
    --drain-quiet-seconds|--drain-seconds) DRAIN_QUIET_SECONDS="${2:?}"; shift 2 ;;
    --lag-sample-seconds) LAG_SAMPLE_SECONDS="${2:?}"; shift 2 ;;
    --kafka-partitions) KAFKA_PARTITIONS="${2:?}"; shift 2 ;;
    --build) DO_BUILD=true; shift ;;
    --skip-bootstrap) SKIP_BOOTSTRAP=true; shift ;;
    --keep-containers) KEEP_CONTAINERS=true; shift ;;
    --skip-downstream) SKIP_DOWNSTREAM=true; shift ;;
    --help|-h) usage; exit 0 ;;
    *) fail "Unknown argument: $1" ;;
  esac
done

[[ -n "$NAME" ]] || fail "--name is required"
case "$STREAM_TOPOLOGY" in
  combined|split|ods|tier0) ;;
  *) fail "--stream-topology must be combined, split, ods, or tier0" ;;
esac
case "$LOAD_MODE" in
  concurrent|preload) ;;
  *) fail "--load-mode must be concurrent or preload" ;;
esac
[[ "$TARGET_DT" == "auto" || "$TARGET_DT" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] \
  || fail "--dt must be YYYY-MM-DD or auto"
[[ -f "$ROOT/RealTime/config/$PROFILE.properties" ]] || fail "Generator profile not found: $PROFILE"
PROFILE_DURATION_SECONDS="$(
  awk -F= '$1 == "mock.run.duration.seconds" {gsub(/[[:space:]]/, "", $2); print $2; exit}' \
    "$ROOT/RealTime/config/$PROFILE.properties"
)"
if [[ -z "$DURATION_SECONDS" ]]; then
  DURATION_SECONDS="$PROFILE_DURATION_SECONDS"
fi
[[ "$DURATION_SECONDS" =~ ^[1-9][0-9]*$ ]] \
  || fail "--online-duration-seconds must be a positive integer; profile value is '$PROFILE_DURATION_SECONDS'"
[[ "$DRAIN_TIMEOUT_SECONDS" =~ ^[1-9][0-9]*$ ]] \
  || fail "--drain-timeout-seconds must be a positive integer"
[[ "$DRAIN_QUIET_SECONDS" =~ ^[1-9][0-9]*$ ]] \
  || fail "--drain-quiet-seconds must be a positive integer"
[[ "$LAG_SAMPLE_SECONDS" =~ ^[1-9][0-9]*$ ]] \
  || fail "--lag-sample-seconds must be a positive integer"
for pair in \
  "executor-instances:$EXECUTOR_INSTANCES" \
  "executor-cores:$EXECUTOR_CORES" \
  "cores-max:$CORES_MAX"; do
  name="${pair%%:*}"
  value="${pair#*:}"
  [[ -z "$value" || "$value" =~ ^[1-9][0-9]*$ ]] \
    || fail "--$name must be a positive integer"
done

normalize_trigger_seconds() {
  local value="${1,,}"
  case "$value" in
    default|off|none|0) echo 0 ;;
    *)
      [[ "$value" =~ ^([1-9][0-9]*)s?$ ]] \
        || fail "trigger must be default, an integer, or a value such as 5s: $1"
      echo "${BASH_REMATCH[1]}"
      ;;
  esac
}
ODS_TRIGGER_SECONDS="$(normalize_trigger_seconds "$ODS_TRIGGER")"
TIER0_TRIGGER_SECONDS="$(normalize_trigger_seconds "$TIER0_TRIGGER")"
for conf in "${GENERATOR_CONFS[@]}"; do
  [[ "$conf" == *=* ]] \
    || fail "--generator-conf must use KEY=VALUE: $conf"
done
for conf in "${WAREHOUSE_CONFS[@]}"; do
  [[ "$conf" == *=* ]] \
    || fail "--warehouse-conf must use KEY=VALUE: $conf"
done
[[ -z "$GEN_TARGET_MESSAGES_PER_SECOND" || "$GEN_TARGET_MESSAGES_PER_SECOND" =~ ^[1-9][0-9]*$ ]] \
  || fail "--generator-target-messages-per-second must be a positive integer"
[[ -z "$GEN_TARGET_RAMP_MINUTES" || "$GEN_TARGET_RAMP_MINUTES" =~ ^[0-9]+$ ]] \
  || fail "--generator-target-ramp-minutes must be a non-negative integer"
if [[ -n "$GEN_TARGET_MESSAGES_PER_SECOND" ]]; then
  GENERATOR_CONFS+=(
    "mock.load.target.generated.messages.per.second=$GEN_TARGET_MESSAGES_PER_SECOND"
  )
fi
if [[ -n "$GEN_TARGET_RAMP_MINUTES" ]]; then
  GENERATOR_CONFS+=("mock.load.target.ramp.minutes=$GEN_TARGET_RAMP_MINUTES")
fi
REUSE_INPUT=false
if [[ -n "$REUSE_ODS_FROM" || -n "$REUSE_LAKE_ROOT" ]]; then
  REUSE_INPUT=true
fi
if [[ "$STREAM_TOPOLOGY" == "tier0" && "$REUSE_INPUT" != "true" ]]; then
  fail "--stream-topology tier0 requires --reuse-ods-from or --reuse-lake-root"
fi
if [[ "$STREAM_TOPOLOGY" == "tier0" && "$LOAD_MODE" == "preload" ]]; then
  fail "--stream-topology tier0 cannot use --load-mode preload"
fi
if [[ "$STREAM_TOPOLOGY" == "tier0" ]]; then
  TIER0_STARTING_VERSION="${TIER0_STARTING_VERSION:-0}"
else
  TIER0_STARTING_VERSION="${TIER0_STARTING_VERSION:-}"
fi
if [[ "$TARGET_EVENT_DAYS_EXPLICIT" != "true" ]]; then
  TARGET_EVENT_DAYS="0"
fi
if [[ "$MAX_EVENTS_EXPLICIT" != "true" ]]; then
  MAX_EVENTS="0"
fi
if [[ -n "$REUSE_ODS_FROM" ]]; then
  [[ "$REUSE_ODS_FROM" =~ ^exp-[A-Za-z0-9._-]+$ ]] \
    || fail "--reuse-ods-from must be an experiment ID such as exp-..."
fi
[[ -z "$REUSE_ODS_FROM" || -z "$REUSE_LAKE_ROOT" ]] \
  || fail "--reuse-ods-from and --reuse-lake-root are mutually exclusive"
if [[ -n "$REUSE_LAKE_ROOT" && "$REUSE_LAKE_ROOT" != s3a://* ]]; then
  fail "--reuse-lake-root must be an s3a:// URI"
fi

command -v docker >/dev/null || fail "docker is required"
command -v python3 >/dev/null || fail "python3 is required"

SAFE_NAME="$(printf '%s' "$NAME" | tr '[:upper:]' '[:lower:]' | tr -cs 'a-z0-9._-' '-' | sed 's/^-//;s/-$//' | cut -c1-48)"
[[ -n "$SAFE_NAME" ]] || SAFE_NAME="experiment"
EXP_ID="exp-$(date +%Y%m%d-%H%M%S)-$SAFE_NAME-$(python3 -c 'import secrets; print(secrets.token_hex(2))')"
TOPIC_TAG="$(printf '%s' "$EXP_ID" | tr '[:upper:]' '[:lower:]' | tr -cs 'a-z0-9._-' '_' | sed 's/^_//;s/_$//' | cut -c1-80)"
EVENTS_TOPIC="crt_${TOPIC_TAG}_events"
TRUTH_TOPIC="crt_${TOPIC_TAG}_truth"

EXP_DIR="$RUNS_ROOT/$EXP_ID"
EXP_DATA="$EXP_DIR/generator-data"
LOG_DIR="$EXP_DIR/logs"
MANIFEST="$EXP_DIR/manifest.json"
LAKE_ROOT="s3a://crt-lake/experiments/$EXP_ID"
CHECKPOINT_ROOT="$LAKE_ROOT/_checkpoint"
SOURCE_LAKE_ROOT="$REUSE_LAKE_ROOT"
REUSE_INPUT=false
if [[ -n "$REUSE_ODS_FROM" || -n "$REUSE_LAKE_ROOT" ]]; then
  REUSE_INPUT=true
fi
if [[ -n "$REUSE_ODS_FROM" ]]; then
  SOURCE_LAKE_ROOT="s3a://crt-lake/experiments/$REUSE_ODS_FROM"
fi
if [[ "$REUSE_INPUT" == "true" ]]; then
  EVENTS_TOPIC=""
  TRUTH_TOPIC=""
fi
GENERATOR_CONTAINER="crt-$EXP_ID-generator"
declare -A STREAM_CONTAINER_BY_ROLE=()
declare -A STREAM_LOG_BY_ROLE=()
declare -A STREAM_LOG_PID_BY_ROLE=()
declare -A STREAM_LOG_CAPTURED_BY_ROLE=()
STREAM_ROLES=()
ODS_STREAM_LOG=""
TIER0_STREAM_LOG=""
case "$STREAM_TOPOLOGY" in
  combined)
    STREAM_ROLES=(combined)
    STREAM_CONTAINER_BY_ROLE[combined]="crt-$EXP_ID-stream"
    STREAM_LOG_BY_ROLE[combined]="$LOG_DIR/stream.log"
    ODS_STREAM_LOG="$LOG_DIR/stream.log"
    TIER0_STREAM_LOG="$LOG_DIR/stream.log"
    ;;
  split)
    STREAM_ROLES=(ods tier0)
    STREAM_CONTAINER_BY_ROLE[ods]="crt-$EXP_ID-stream-ods"
    STREAM_CONTAINER_BY_ROLE[tier0]="crt-$EXP_ID-stream-tier0"
    STREAM_LOG_BY_ROLE[ods]="$LOG_DIR/stream-ods.log"
    STREAM_LOG_BY_ROLE[tier0]="$LOG_DIR/stream-tier0.log"
    ODS_STREAM_LOG="$LOG_DIR/stream-ods.log"
    TIER0_STREAM_LOG="$LOG_DIR/stream-tier0.log"
    ;;
  ods)
    STREAM_ROLES=(ods)
    STREAM_CONTAINER_BY_ROLE[ods]="crt-$EXP_ID-stream-ods"
    STREAM_LOG_BY_ROLE[ods]="$LOG_DIR/stream-ods.log"
    ODS_STREAM_LOG="$LOG_DIR/stream-ods.log"
    ;;
  tier0)
    STREAM_ROLES=(tier0)
    STREAM_CONTAINER_BY_ROLE[tier0]="crt-$EXP_ID-stream-tier0"
    STREAM_LOG_BY_ROLE[tier0]="$LOG_DIR/stream-tier0.log"
    TIER0_STREAM_LOG="$LOG_DIR/stream-tier0.log"
    ;;
esac
for role in "${STREAM_ROLES[@]}"; do
  STREAM_LOG_PID_BY_ROLE[$role]=""
  STREAM_LOG_CAPTURED_BY_ROLE[$role]=false
done
START_EPOCH="$(date +%s)"
PIPELINE_RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
GIT_COMMIT="$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
PROFILE_CONFIG_SHA="$(sha256sum "$ROOT/RealTime/config/$PROFILE.properties" | cut -d' ' -f1)"
WAREHOUSE_CONFIG_SHA="$(sha256sum "$ROOT/src/main/resources/warehouse.properties" | cut -d' ' -f1)"
SCRIPT_SHA="$(sha256sum "$SCRIPT_DIR/run_experiment.sh" | cut -d' ' -f1)"
STATUS="initialized"
PHASE="preflight"
GATE_EXIT=""
DRAIN_STARTED_AT=""
DRAIN_COMPLETED_AT=""
DRAIN_ELAPSED_SECONDS=""
TIER0_DRAIN_STARTED_AT=""
TIER0_DRAIN_COMPLETED_AT=""
TIER0_DRAIN_ELAPSED_SECONDS=""

mkdir -p \
  "$EXP_DIR" "$EXP_DATA" "$LOG_DIR" "$EXP_DIR/offsets" \
  "$EXP_DIR/spark" "$EXP_DIR/meta"
printf '%s\n' "${GENERATOR_CONFS[@]}" > "$EXP_DIR/meta/generator-confs.txt"
printf '%s\n' "${WAREHOUSE_CONFS[@]}" > "$EXP_DIR/meta/warehouse-confs.txt"

export EXP_ID NAME TARGET_DT PROFILE DAYS DURATION_SECONDS TARGET_EVENT_DAYS MAX_EVENTS
export LINEAGE_ENABLED SPARK_MASTER DRIVER_MEMORY SHUFFLE_PARTITIONS
export EVENTS_TOPIC TRUTH_TOPIC LAKE_ROOT CHECKPOINT_ROOT PIPELINE_RUN_ID START_EPOCH
export EXP_DIR EXP_DATA MANIFEST STATUS PHASE GATE_EXIT
export GIT_COMMIT PROFILE_CONFIG_SHA WAREHOUSE_CONFIG_SHA SCRIPT_SHA
export KAFKA_PARTITIONS
export REUSE_ODS_FROM REUSE_LAKE_ROOT REUSE_INPUT SOURCE_LAKE_ROOT
export DRAIN_TIMEOUT_SECONDS DRAIN_QUIET_SECONDS LAG_SAMPLE_SECONDS
export TARGET_EVENT_DAYS_EXPLICIT MAX_EVENTS_EXPLICIT
export DRAIN_STARTED_AT DRAIN_COMPLETED_AT DRAIN_ELAPSED_SECONDS
export TIER0_DRAIN_STARTED_AT TIER0_DRAIN_COMPLETED_AT TIER0_DRAIN_ELAPSED_SECONDS
export CRT_FILER_URL CRT_S3_BUCKET
export STREAM_TOPOLOGY SPARK_MASTER DRIVER_MEMORY
export EXECUTOR_INSTANCES EXECUTOR_CORES EXECUTOR_MEMORY CORES_MAX
export DYNAMIC_ALLOCATION_ENABLED AQE_ENABLED AQE_COALESCE_ENABLED
export ODS_TRIGGER ODS_TRIGGER_SECONDS TIER0_TRIGGER TIER0_TRIGGER_SECONDS
export LOAD_MODE TIER0_STARTING_VERSION
export SKIP_DOWNSTREAM

write_manifest() {
  python3 - "$MANIFEST" <<'PY'
import datetime
import json
import os
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
data = json.loads(path.read_text()) if path.exists() else {}
def env(name):
    return os.environ.get(name, "")
def read(path):
    p = pathlib.Path(path)
    return p.read_text(encoding="utf-8") if p.is_file() else ""

data.update({
    "schema_version": "crt-warehouse-experiment-v1",
    "experiment_id": env("EXP_ID"),
    "name": env("NAME"),
    "status": env("STATUS"),
    "phase": env("PHASE"),
    "started_at": datetime.datetime.fromtimestamp(
        int(env("START_EPOCH")), datetime.UTC
    ).isoformat(),
    "target_dt": env("TARGET_DT"),
    "profile": env("PROFILE"),
    "experiment_days": env("DAYS"),
    "source_fingerprint": {
        "git_commit": env("GIT_COMMIT"),
        "generator_profile_sha256": env("PROFILE_CONFIG_SHA"),
        "warehouse_properties_sha256": env("WAREHOUSE_CONFIG_SHA"),
        "runner_sha256": env("SCRIPT_SHA"),
    },
    "generator_limits": {
        "online_window_seconds": env("DURATION_SECONDS"),
        "duration_seconds": env("DURATION_SECONDS"),
        "target_event_days": env("TARGET_EVENT_DAYS"),
        "target_event_days_explicit": env("TARGET_EVENT_DAYS_EXPLICIT") == "true",
        "max_events": env("MAX_EVENTS"),
        "max_events_explicit": env("MAX_EVENTS_EXPLICIT") == "true",
    },
    "runtime": {
        "stream_topology": env("STREAM_TOPOLOGY"),
        "load_mode": env("LOAD_MODE"),
        "skip_downstream": env("SKIP_DOWNSTREAM") == "true",
        "ods_trigger": "default" if env("ODS_TRIGGER_SECONDS") == "0" else f"{env('ODS_TRIGGER_SECONDS')}s",
        "tier0_trigger": "default" if env("TIER0_TRIGGER_SECONDS") == "0" else f"{env('TIER0_TRIGGER_SECONDS')}s",
        "tier0_starting_version": env("TIER0_STARTING_VERSION") or None,
        "spark_master": env("SPARK_MASTER"),
        "driver_memory": env("DRIVER_MEMORY"),
        "executor_instances": env("EXECUTOR_INSTANCES"),
        "executor_cores": env("EXECUTOR_CORES"),
        "executor_memory": env("EXECUTOR_MEMORY"),
        "cores_max": env("CORES_MAX"),
        "dynamic_allocation_enabled": env("DYNAMIC_ALLOCATION_ENABLED") == "true",
        "aqe_enabled": env("AQE_ENABLED") == "true",
        "aqe_coalesce_enabled": env("AQE_COALESCE_ENABLED") == "true",
        "shuffle_partitions": env("SHUFFLE_PARTITIONS"),
        "lineage_enabled": env("LINEAGE_ENABLED") == "true",
        "pipeline_run_id": env("PIPELINE_RUN_ID"),
        "drain_timeout_seconds": int(env("DRAIN_TIMEOUT_SECONDS")),
        "drain_quiet_seconds": int(env("DRAIN_QUIET_SECONDS")),
        "lag_sample_seconds": int(env("LAG_SAMPLE_SECONDS")),
        "drain_started_at_epoch": int(env("DRAIN_STARTED_AT")) if env("DRAIN_STARTED_AT") else None,
        "drain_completed_at_epoch": int(env("DRAIN_COMPLETED_AT")) if env("DRAIN_COMPLETED_AT") else None,
        "drain_elapsed_seconds": int(env("DRAIN_ELAPSED_SECONDS")) if env("DRAIN_ELAPSED_SECONDS") else None,
        "tier0_drain_started_at_epoch": int(env("TIER0_DRAIN_STARTED_AT")) if env("TIER0_DRAIN_STARTED_AT") else None,
        "tier0_drain_completed_at_epoch": int(env("TIER0_DRAIN_COMPLETED_AT")) if env("TIER0_DRAIN_COMPLETED_AT") else None,
        "tier0_drain_elapsed_seconds": int(env("TIER0_DRAIN_ELAPSED_SECONDS")) if env("TIER0_DRAIN_ELAPSED_SECONDS") else None,
        "checkpoint_filer_url": env("CRT_FILER_URL"),
    },
    "isolation": {
        "input_mode": "reused_ods" if env("REUSE_INPUT") == "true" else "generated",
        "source_experiment_id": env("REUSE_ODS_FROM") or None,
        "source_lake_root": env("SOURCE_LAKE_ROOT") or None,
        "lake_root": env("LAKE_ROOT"),
        "s3_bucket": env("CRT_S3_BUCKET"),
        "checkpoint_root": env("CHECKPOINT_ROOT"),
        "events_topic": env("EVENTS_TOPIC"),
        "truth_topic": env("TRUTH_TOPIC"),
        "kafka_partitions": int(env("KAFKA_PARTITIONS")),
        "generator_data_dir": env("EXP_DATA"),
    },
    "gate_exit_code": env("GATE_EXIT") or None,
    "updated_at": datetime.datetime.now(datetime.UTC).isoformat(),
})
offsets = {}
for name in ("start", "end"):
    text = read(pathlib.Path(env("EXP_DIR")) / "offsets" / f"{name}.txt")
    if text:
        offsets[name] = text.splitlines()
data["kafka_offsets"] = offsets
spark_conf_path = pathlib.Path(env("EXP_DIR")) / "spark" / "spark-confs.txt"
if spark_conf_path.is_file():
    data["runtime"]["spark_confs"] = spark_conf_path.read_text(
        encoding="utf-8"
    ).splitlines()
generator_conf_path = pathlib.Path(env("EXP_DIR")) / "meta" / "generator-confs.txt"
if generator_conf_path.is_file():
    data["runtime"]["generator_confs"] = [
        line
        for line in generator_conf_path.read_text(encoding="utf-8").splitlines()
        if line
    ]
warehouse_conf_path = pathlib.Path(env("EXP_DIR")) / "meta" / "warehouse-confs.txt"
if warehouse_conf_path.is_file():
    data["runtime"]["warehouse_confs"] = [
        line
        for line in warehouse_conf_path.read_text(encoding="utf-8").splitlines()
        if line
    ]
apps_path = pathlib.Path(env("EXP_DIR")) / "spark" / "applications.json"
if apps_path.is_file():
    data["spark_applications"] = json.loads(apps_path.read_text())
manifest_dir = pathlib.Path(env("EXP_DATA")) / "run_manifest"
if manifest_dir.is_dir():
    generator_manifests = sorted(manifest_dir.glob("*.json"))
    data["generator_manifests"] = [str(p) for p in generator_manifests]
    if generator_manifests:
        data["generator_result"] = json.loads(
            generator_manifests[-1].read_text(encoding="utf-8")
        )
path.write_text(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
PY
}

stop_containers() {
  local role
  if [[ "$KEEP_CONTAINERS" == "true" ]]; then
    for role in "${STREAM_ROLES[@]}"; do
      capture_stream_log "$role"
    done
    return
  fi
  set +e
  for role in "${STREAM_ROLES[@]}"; do
    capture_stream_log "$role"
    docker stop "${STREAM_CONTAINER_BY_ROLE[$role]}" >/dev/null 2>&1
    docker rm "${STREAM_CONTAINER_BY_ROLE[$role]}" >/dev/null 2>&1
  done
  docker stop "$GENERATOR_CONTAINER" >/dev/null 2>&1
  docker rm "$GENERATOR_CONTAINER" >/dev/null 2>&1
  set -e
}

capture_stream_log() {
  local role="$1"
  local container="${STREAM_CONTAINER_BY_ROLE[$role]}"
  local log_file="${STREAM_LOG_BY_ROLE[$role]}"
  local temporary_log="$log_file.tmp"
  if [[ "${STREAM_LOG_CAPTURED_BY_ROLE[$role]}" == "true" ]]; then
    return
  fi
  if ! docker inspect "$container" >/dev/null 2>&1; then
    return
  fi
  if docker logs --timestamps "$container" > "$temporary_log" 2>&1 \
      && [[ -s "$temporary_log" ]]; then
    mv "$temporary_log" "$log_file"
    STREAM_LOG_CAPTURED_BY_ROLE[$role]=true
  else
    rm -f "$temporary_log"
  fi
}

stop_stream_log_follower() {
  local role="$1"
  local pid="${STREAM_LOG_PID_BY_ROLE[$role]}"
  if [[ -n "$pid" ]]; then
    kill "$pid" >/dev/null 2>&1 || true
    wait "$pid" >/dev/null 2>&1 || true
    STREAM_LOG_PID_BY_ROLE[$role]=""
    if [[ -s "${STREAM_LOG_BY_ROLE[$role]}" ]]; then
      STREAM_LOG_CAPTURED_BY_ROLE[$role]=true
    fi
  fi
}

start_stream_log_follower() {
  local role="$1"
  local container="${STREAM_CONTAINER_BY_ROLE[$role]}"
  local log_file="${STREAM_LOG_BY_ROLE[$role]}"
  : > "$log_file"
  docker logs --follow --timestamps "$container" > "$log_file" 2>&1 &
  STREAM_LOG_PID_BY_ROLE[$role]=$!
  sleep 1
  if ! kill -0 "${STREAM_LOG_PID_BY_ROLE[$role]}" >/dev/null 2>&1; then
    STREAM_LOG_PID_BY_ROLE[$role]=""
    fail "could not follow StreamApp log for role=$role"
  fi
}

collect_applications() {
  local attempt
  for attempt in $(seq 1 6); do
    if python3 - "$HISTORY_URL" "$START_EPOCH" "$EXP_DIR/spark/applications.json" <<'PY'
import json
import sys
import urllib.request

base, started_seconds, out = sys.argv[1].rstrip("/"), int(sys.argv[2]), sys.argv[3]
started_ms = started_seconds * 1000
with urllib.request.urlopen(f"{base}/api/v1/applications?limit=200", timeout=30) as response:
    apps = json.load(response)
selected = []
for app in apps:
    attempt = (app.get("attempts") or [{}])[-1]
    if int(attempt.get("startTimeEpoch") or 0) >= started_ms:
        selected.append(app)
with open(out, "w", encoding="utf-8") as handle:
    json.dump(selected, handle, ensure_ascii=False, indent=2, sort_keys=True)
    handle.write("\n")
if not selected:
    raise SystemExit(3)
PY
    then
      return
    fi
    sleep 5
  done
}

on_exit() {
  local rc=$?
  local role
  set +e
  stop_lag_sampler
  for role in "${STREAM_ROLES[@]}"; do
    stop_stream_log_follower "$role"
  done
  if [[ "$rc" -ne 0 && "$STATUS" != "completed" ]]; then
    STATUS="failed"
  fi
  stop_containers
  docker ps -a --format '{{.Names}}\t{{.Status}}\t{{.Image}}' \
    > "$EXP_DIR/meta/docker-ps-end.txt"
  docker stats --no-stream --format '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}' \
    > "$EXP_DIR/meta/docker-stats-end.txt"
  if [[ "$STATUS" == "completed" ]]; then
    sleep 12
  fi
  collect_applications
  write_manifest
  set -e
}
trap on_exit EXIT

PHASE="preflight"
STATUS="preparing"
nproc > "$EXP_DIR/meta/nproc.txt"
free -h > "$EXP_DIR/meta/free.txt"
docker ps -a --format '{{.Names}}\t{{.Status}}\t{{.Image}}' \
  > "$EXP_DIR/meta/docker-ps-start.txt"
docker stats --no-stream --format '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}' \
  > "$EXP_DIR/meta/docker-stats-start.txt"
write_manifest

if docker ps --format '{{.Names}}' | grep -qx 'crt-stream'; then
  fail "The original crt-stream is running. Stop it before isolated experiments."
fi
if docker ps --format '{{.Names}}' | grep -qx 'crt-generator'; then
  fail "The original crt-generator is running. Stop it before isolated experiments."
fi

if [[ "$DO_BUILD" == "true" ]]; then
  PHASE="build"
  write_manifest
  mvn -o -s "$ROOT/RealTime/settings.xml" -B -DskipTests package
  (
    cd "$ROOT/RealTime"
    mvn -o -s settings.xml -B -DskipTests package
  )
  docker compose -f "$COMPOSE" --profile generator build generator
fi

[[ -f "$ROOT/target/crt-warehouse-0.1.0.jar" ]] || fail "warehouse jar missing; rerun with --build"
docker image inspect crt-mock-generator:0.1.0 >/dev/null 2>&1 || fail "generator image missing; rerun with --build"

if [[ "$SKIP_BOOTSTRAP" != "true" ]]; then
  PHASE="bootstrap"
  write_manifest
  "$ROOT/infra/scripts/bootstrap_runtime.sh"
fi

docker ps --format '{{.Names}}' | grep -qx 'crt-kafka' || fail "crt-kafka is not running"
docker ps --format '{{.Names}}' | grep -qx 'crt-s3' || fail "crt-s3 is not running"
docker ps --format '{{.Names}}' | grep -qx 'crt-redis' || fail "crt-redis is not running"

PHASE="prepare-generator-data"
write_manifest
for seed in dim_user_profile.csv dim_item.csv dim_follow_seed.csv; do
  if [[ -f "$ROOT/RealTime/data_files/$seed" ]]; then
    cp "$ROOT/RealTime/data_files/$seed" "$EXP_DATA/$seed"
  fi
done

if [[ "$REUSE_INPUT" != "true" ]]; then
  PHASE="create-topics"
  write_manifest
  for topic in "$EVENTS_TOPIC" "$TRUTH_TOPIC"; do
    docker exec crt-kafka /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server localhost:19092 \
      --create --if-not-exists --topic "$topic" \
      --partitions "$KAFKA_PARTITIONS" --replication-factor 1 >/dev/null
  done
fi

JAR_LIST="$(printf '%s,' \
  /opt/crt/infra/jars/delta-spark_2.12-3.2.1.jar \
  /opt/crt/infra/jars/delta-storage-3.2.1.jar \
  /opt/crt/infra/jars/hadoop-aws-3.3.4.jar \
  /opt/crt/infra/jars/aws-java-sdk-bundle-1.12.262.jar \
  /opt/crt/infra/jars/antlr4-runtime-4.9.3.jar \
  /opt/crt/infra/jars/spark-sql-kafka-0-10_2.12-3.5.3.jar \
  /opt/crt/infra/jars/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
  /opt/crt/infra/jars/kafka-clients-3.4.1.jar \
  /opt/crt/infra/jars/commons-pool2-2.12.0.jar \
  /opt/crt/infra/jars/jedis-5.1.2.jar \
  /opt/crt/infra/jars/json-20231013.jar \
  /opt/crt/infra/jars/openlineage-spark_2.12-1.55.0.jar | sed 's/,$//')"
SHELL_JAR_LIST="/opt/crt/warehouse/crt-warehouse-0.1.0.jar,$JAR_LIST"

JAVA_OPTS="-Dlake.root=$LAKE_ROOT -Dcheckpoint.root=$CHECKPOINT_ROOT"
JAVA_OPTS+=" -Dkafka.topic.events=$EVENTS_TOPIC -Dkafka.topic.truth=$TRUTH_TOPIC"
JAVA_OPTS+=" -Dmock.data.dir=/opt/crt/experiment-data"
JAVA_OPTS+=" -Dlineage.observed.dir=/opt/crt/experiment-data/lineage/observed"
JAVA_OPTS+=" -Dspark.sql.shuffle.partitions=$SHUFFLE_PARTITIONS"
JAVA_OPTS+=" -Dspark.sql.adaptive.enabled=$AQE_ENABLED"
JAVA_OPTS+=" -Dspark.sql.adaptive.coalescePartitions.enabled=$AQE_COALESCE_ENABLED"
JAVA_OPTS+=" -Dstream.trigger.ods.seconds=$ODS_TRIGGER_SECONDS"
JAVA_OPTS+=" -Dstream.trigger.tier0.seconds=$TIER0_TRIGGER_SECONDS"
[[ -n "$TIER0_STARTING_VERSION" ]] \
  && JAVA_OPTS+=" -Dtier0.starting.version=$TIER0_STARTING_VERSION"
for conf in "${WAREHOUSE_CONFS[@]}"; do
  JAVA_OPTS+=" -D$conf"
done

SPARK_CONFS=(
  --conf spark.eventLog.enabled=true
  --conf spark.eventLog.dir=file:///opt/spark-events
  --conf spark.eventLog.compress=true
  --conf spark.dynamicAllocation.enabled="$DYNAMIC_ALLOCATION_ENABLED"
  --conf spark.sql.shuffle.partitions="$SHUFFLE_PARTITIONS"
  --conf spark.sql.adaptive.enabled="$AQE_ENABLED"
  --conf spark.sql.adaptive.coalescePartitions.enabled="$AQE_COALESCE_ENABLED"
)
[[ -n "$EXECUTOR_INSTANCES" ]] \
  && SPARK_CONFS+=(--conf spark.executor.instances="$EXECUTOR_INSTANCES")
[[ -n "$EXECUTOR_CORES" ]] \
  && SPARK_CONFS+=(--conf spark.executor.cores="$EXECUTOR_CORES")
[[ -n "$EXECUTOR_MEMORY" ]] \
  && SPARK_CONFS+=(--conf spark.executor.memory="$EXECUTOR_MEMORY")
[[ -n "$CORES_MAX" ]] \
  && SPARK_CONFS+=(--conf spark.cores.max="$CORES_MAX")
for conf in "${EXTRA_CONFS[@]}"; do
  SPARK_CONFS+=(--conf "$conf")
done
printf '%s\n' "${SPARK_CONFS[@]}" > "$EXP_DIR/spark/spark-confs.txt"

run_spark_class() {
  local class="$1"
  local component="${class##*.}"
  shift
  docker compose -f "$COMPOSE" --profile tools run --rm -T --no-deps \
    --name "crt-$EXP_ID-$component-$(python3 -c 'import secrets; print(secrets.token_hex(2))')" \
    -e CRT_PIPELINE_RUN_ID="$PIPELINE_RUN_ID" \
    -e CRT_OBSERVED_LINEAGE_ENABLED="$LINEAGE_ENABLED" \
    -e CRT_OBSERVED_LINEAGE_LONG_RUNNING=false \
    -v "$EXP_DATA:/opt/crt/experiment-data" \
    --entrypoint /opt/spark/bin/spark-submit spark \
    --master "$SPARK_MASTER" \
    --driver-memory "$DRIVER_MEMORY" \
    --driver-java-options "$JAVA_OPTS" \
    "${SPARK_CONFS[@]}" \
    --jars "$JAR_LIST" \
    --class "$class" \
    /opt/crt/warehouse/crt-warehouse-0.1.0.jar "$@"
}

resolve_target_dt() {
  local output
  output="$(
    docker compose -f "$COMPOSE" --profile tools run --rm -T --no-deps \
      --name "crt-$EXP_ID-resolve-dt-$(python3 -c 'import secrets; print(secrets.token_hex(2))')" \
      -e CRT_PIPELINE_RUN_ID="$PIPELINE_RUN_ID" \
      -e CRT_OBSERVED_LINEAGE_ENABLED=false \
      -e CRT_OBSERVED_LINEAGE_LONG_RUNNING=false \
      -v "$EXP_DATA:/opt/crt/experiment-data" \
      --entrypoint /opt/spark/bin/spark-shell spark \
      --master "$SPARK_MASTER" \
      --driver-memory "$DRIVER_MEMORY" \
      --driver-java-options "$JAVA_OPTS" \
      "${SPARK_CONFS[@]}" \
      --jars "$SHELL_JAR_LIST" \
      -i /opt/crt/infra/scripts/latest_complete_dt.scala 2>&1
  )"
  printf '%s\n' "$output" > "$LOG_DIR/resolve-target-dt.log"
  printf '%s\n' "$output" | sed -n 's/.*LATEST_COMPLETE_DT=\([0-9-]*\).*/\1/p' | tail -1
}

copy_reused_ods() {
  local script="$EXP_DIR/copy-reused-ods.scala"
  cat > "$script" <<'SCALA'
import com.hub.common.Spark
import org.apache.hadoop.fs.{FileSystem, FileUtil, Path}

val spark = Spark.session("crt-experiment-copy-input")
val conf = spark.sparkContext.hadoopConfiguration
val srcRoot = new Path(sys.props("experiment.source.lake.root"))
val dstRoot = new Path(sys.props("lake.root"))
for (relative <- Seq("ods/events", "ods/groundtruth")) {
  val src = new Path(srcRoot, relative)
  val dst = new Path(dstRoot, relative)
  val srcFs = src.getFileSystem(conf)
  val dstFs = dst.getFileSystem(conf)
  if (!srcFs.exists(src)) {
    throw new IllegalStateException(s"missing experiment input: $src")
  }
  if (dstFs.exists(dst)) {
    throw new IllegalStateException(s"copy destination already exists: $dst")
  }
  println(s"COPY $src -> $dst")
  dst.getParent.getFileSystem(conf).mkdirs(dst.getParent)
  val copied = FileUtil.copy(srcFs, src, dstFs, dst, false, true, conf)
  if (!copied) {
    throw new IllegalStateException(s"failed to copy $src -> $dst")
  }
}
System.out.flush()
System.exit(0)
SCALA

  docker compose -f "$COMPOSE" --profile tools run --rm -T --no-deps \
    --name "crt-$EXP_ID-copy-ods-$(python3 -c 'import secrets; print(secrets.token_hex(2))')" \
    -e CRT_PIPELINE_RUN_ID="$PIPELINE_RUN_ID" \
    -e CRT_OBSERVED_LINEAGE_ENABLED=false \
    -e CRT_OBSERVED_LINEAGE_LONG_RUNNING=false \
    -v "$EXP_DATA:/opt/crt/experiment-data" \
    -v "$script:/opt/crt/experiment-copy.scala:ro" \
    --entrypoint /opt/spark/bin/spark-shell spark \
    --master "$SPARK_MASTER" \
    --driver-memory "$DRIVER_MEMORY" \
    --driver-java-options "$JAVA_OPTS -Dexperiment.source.lake.root=$SOURCE_LAKE_ROOT" \
    "${SPARK_CONFS[@]}" \
    --jars "$SHELL_JAR_LIST" \
    -i /opt/crt/experiment-copy.scala
}

start_stream_role() {
  local role="$1"
  local container="${STREAM_CONTAINER_BY_ROLE[$role]}"
  docker compose -f "$COMPOSE" --profile tools run -d -T --no-deps \
    --name "$container" \
    -e CRT_PIPELINE_RUN_ID="$PIPELINE_RUN_ID" \
    -e CRT_OBSERVED_LINEAGE_ENABLED="$LINEAGE_ENABLED" \
    -e CRT_OBSERVED_LINEAGE_LONG_RUNNING=true \
    -v "$EXP_DATA:/opt/crt/experiment-data" \
    --entrypoint /opt/spark/bin/spark-submit spark \
    --master "$SPARK_MASTER" \
    --driver-memory "$DRIVER_MEMORY" \
    --driver-java-options "$JAVA_OPTS -Dstream.role=$role" \
    "${SPARK_CONFS[@]}" \
    --jars "$JAR_LIST" \
    --class com.hub.app.StreamApp \
    /opt/crt/warehouse/crt-warehouse-0.1.0.jar >/dev/null
}

wait_stream_role_ready() {
  local role="$1"
  local container="${STREAM_CONTAINER_BY_ROLE[$role]}"
  local ready=false
  for _ in $(seq 1 150); do
    if docker logs "$container" 2>&1 | grep -q '\[StreamApp\] started'; then
      ready=true
      break
    fi
    if [[ "$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null || echo false)" != "true" ]]; then
      break
    fi
    sleep 2
  done
  if [[ "$ready" != "true" ]]; then
    docker logs "$container" > "$LOG_DIR/stream-$role-start-failure.log" 2>&1 || true
    fail "experiment stream role=$role did not start"
  fi
}

run_generator() {
  local args=(
    "-Dconfig.file=/opt/crt/generator/config/$PROFILE.properties"
    "-Dmock.run.name=$EXP_ID"
    "-Ddata.dir=/opt/crt/experiment-data"
    "-Dmock.run.manifest.dir=/opt/crt/experiment-data/run_manifest"
    "-Dmock.clock.file=/opt/crt/experiment-data/.sim_clock"
    "-Dmock.user.injected.file=/opt/crt/experiment-data/dim_user_injected.csv"
    "-Dmock.graph.state.file=/opt/crt/experiment-data/graph_state.log"
    "-Dmock.interaction.state.file=/opt/crt/experiment-data/interaction_state.log"
    "-Dkafka.bootstrap.servers=kafka:19092"
    "-Dkafka.topic=$EVENTS_TOPIC"
    "-Dmock.truth.topic=$TRUTH_TOPIC"
  )
  args+=("-Dmock.run.duration.seconds=$DURATION_SECONDS")
  [[ -n "$TARGET_EVENT_DAYS" ]] && args+=("-Dmock.run.target.event.days=$TARGET_EVENT_DAYS")
  [[ -n "$MAX_EVENTS" ]] && args+=("-Dmock.run.max.events=$MAX_EVENTS")
  for conf in "${GENERATOR_CONFS[@]}"; do
    args+=("-D$conf")
  done
  docker compose -f "$COMPOSE" --profile generator run --rm -T --no-deps \
    --name "$GENERATOR_CONTAINER" \
    -v "$EXP_DATA:/opt/crt/experiment-data" \
    --entrypoint /opt/java/openjdk/bin/java generator \
    "${args[@]}" -jar /opt/crt/generator/app.jar
}

run_generator_phase() {
  local sample_online="$1"
  PHASE="generator"
  write_manifest
  generator_state_fingerprint > "$EXP_DIR/meta/generator-base-state-before.txt"
  [[ "$sample_online" == "true" ]] && start_lag_sampler online
  if ! run_capture "$LOG_DIR/generator.log" run_generator; then
    stop_lag_sampler
    fail "generator failed; inspect $LOG_DIR/generator.log"
  fi
  stop_lag_sampler
  generator_state_fingerprint > "$EXP_DIR/meta/generator-base-state-after.txt"
  if ! cmp -s \
    "$EXP_DIR/meta/generator-base-state-before.txt" \
    "$EXP_DIR/meta/generator-base-state-after.txt"; then
    fail "Generator modified original RealTime/data_files state; isolation guard failed"
  fi
  if ! compgen -G "$EXP_DATA/run_manifest/*.json" >/dev/null; then
    fail "Generator manifest was not written to the experiment data directory"
  fi
}

start_all_stream_roles() {
  local role
  for role in "${STREAM_ROLES[@]}"; do
    start_stream_role "$role"
    wait_stream_role_ready "$role"
  done
}

start_all_stream_log_followers() {
  local role
  for role in "${STREAM_ROLES[@]}"; do
    start_stream_log_follower "$role"
  done
}

stop_all_streams() {
  local role
  for role in "${STREAM_ROLES[@]}"; do
    stop_stream_log_follower "$role"
    capture_stream_log "$role"
  done
  stop_containers
}

snapshot_offsets() {
  local name="$1"
  for topic in "$EVENTS_TOPIC" "$TRUTH_TOPIC"; do
    echo "[$topic]"
    docker exec crt-kafka /opt/kafka/bin/kafka-get-offsets.sh \
      --bootstrap-server localhost:19092 --topic "$topic"
  done > "$EXP_DIR/offsets/$name.txt"
}

topic_end_offsets() {
  local topic="$1"
  docker exec crt-kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:19092 --topic "$topic" 2>/dev/null \
    | awk -F: -v topic="$topic" '
        $1 == topic {total += $3}
        END {printf "%.0f", total}
      '
}

stream_checkpoint_offsets() {
  python3 - \
    "$CRT_FILER_URL" "$CRT_S3_BUCKET" "$EXP_ID" \
    "$EVENTS_TOPIC" "$TRUTH_TOPIC" "$ODS_STREAM_LOG" <<'PY'
import datetime
import json
import pathlib
import re
import sys
import urllib.parse
import urllib.request

filer, bucket, experiment_id, events_topic, truth_topic, log_path = sys.argv[1:]
headers = {"Accept": "application/json"}

def urlopen_json(url):
    request = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)

def committed_offsets(query_name, topic):
    checkpoint_base = (
        f"{filer.rstrip('/')}/buckets/{urllib.parse.quote(bucket)}"
        f"/experiments/{urllib.parse.quote(experiment_id)}"
        f"/_checkpoint/stream/{query_name}"
    )
    commits_listing = urlopen_json(f"{checkpoint_base}/commits/?limit=10000&pretty=y")
    committed_batches = [
        int(pathlib.Path(entry.get("FullPath", "")).name)
        for entry in commits_listing.get("Entries", [])
        if pathlib.Path(entry.get("FullPath", "")).name.isdigit()
    ]
    if not committed_batches:
        raise RuntimeError(f"no committed batches under {checkpoint_base}/commits/")
    committed_batch = max(committed_batches)

    offsets_base = f"{checkpoint_base}/offsets/"
    listing = urlopen_json(f"{offsets_base}?limit=10000&pretty=y")
    offset_paths = {}
    for entry in listing.get("Entries", []):
        name = pathlib.Path(entry.get("FullPath", "")).name
        if name.isdigit():
            offset_paths[int(name)] = entry.get("FullPath", "")
    if committed_batch not in offset_paths:
        raise RuntimeError(
            f"committed batch {committed_batch} has no offset log under {offsets_base}"
        )
    latest_path = offset_paths[committed_batch]
    offset_url = (
        f"{filer.rstrip('/')}{urllib.parse.quote(latest_path, safe='/')}"
        "?download=true"
    )
    request = urllib.request.Request(offset_url, headers=headers)
    with urllib.request.urlopen(request, timeout=10) as response:
        lines = response.read().decode("utf-8").splitlines()
    offset_document = None
    for line in reversed(lines):
        if line.startswith("{"):
            offset_document = json.loads(line)
            break
    if not isinstance(offset_document, dict):
        raise RuntimeError(f"invalid checkpoint offset document: {latest_path}")
    partitions = offset_document.get(topic)
    if not isinstance(partitions, dict):
        raise RuntimeError(f"topic {topic} not found in {latest_path}")
    return sum(int(value) for value in partitions.values())

def latest_batch_metric(query_label):
    path = pathlib.Path(log_path)
    if not path.is_file():
        return (-1, -1, -1)
    pattern = re.compile(
        rf"^(\S+).*\[ODS\] {re.escape(query_label)} "
        r"batch=(\d+) rows=(\d+)"
    )
    latest = None
    with path.open(encoding="utf-8", errors="replace") as handle:
        for line in handle:
            match = pattern.search(line)
            if match:
                latest = match
    if latest is None:
        return (-1, -1, -1)
    timestamp = datetime.datetime.fromisoformat(
        latest.group(1).replace("Z", "+00:00")
    ).timestamp()
    return (
        int(timestamp),
        int(latest.group(2)),
        int(latest.group(3)),
    )

events_processed = committed_offsets("ods_events", events_topic)
truth_processed = committed_offsets("ods_truth", truth_topic)
events_log_time, events_batch_id, events_batch_rows = latest_batch_metric("events")
truth_log_time, truth_batch_id, truth_batch_rows = latest_batch_metric("truth")
print(
    "\t".join(
        str(value)
        for value in (
            events_processed,
            truth_processed,
            events_log_time,
            events_batch_id,
            events_batch_rows,
            truth_log_time,
            truth_batch_id,
            truth_batch_rows,
        )
    )
)
PY
}

tier0_checkpoint_versions() {
  python3 - "$CRT_FILER_URL" "$CRT_S3_BUCKET" "$EXP_ID" <<'PY'
import json
import pathlib
import sys
import urllib.parse
import urllib.request

filer, bucket, experiment_id = sys.argv[1:]
headers = {"Accept": "application/json"}

def urlopen_json(url):
    request = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)

base = (
    f"{filer.rstrip('/')}/buckets/{urllib.parse.quote(bucket)}"
    f"/experiments/{urllib.parse.quote(experiment_id)}"
)

delta_listing = urlopen_json(f"{base}/ods/events/_delta_log/?limit=10000&pretty=y")
delta_versions = []
for entry in delta_listing.get("Entries", []):
    name = pathlib.Path(entry.get("FullPath", "")).name
    if name.endswith(".json") and name[:-5].isdigit():
        delta_versions.append(int(name[:-5]))
if not delta_versions:
    print("-1\t-1\tunavailable")
    raise SystemExit(0)
delta_version = max(delta_versions)

checkpoint_base = f"{base}/_checkpoint/stream/tier0"
commits_listing = urlopen_json(f"{checkpoint_base}/commits/?limit=10000&pretty=y")
committed_batches = [
    int(pathlib.Path(entry.get("FullPath", "")).name)
    for entry in commits_listing.get("Entries", [])
    if pathlib.Path(entry.get("FullPath", "")).name.isdigit()
]
if not committed_batches:
    print(f"{delta_version}\t-1\tunavailable")
    raise SystemExit(0)
committed_batch = max(committed_batches)

offsets_listing = urlopen_json(f"{checkpoint_base}/offsets/?limit=10000&pretty=y")
offset_paths = {}
for entry in offsets_listing.get("Entries", []):
    name = pathlib.Path(entry.get("FullPath", "")).name
    if name.isdigit():
        offset_paths[int(name)] = entry.get("FullPath", "")
if committed_batch not in offset_paths:
    print(f"{delta_version}\t-1\tunavailable")
    raise SystemExit(0)

offset_url = (
    f"{filer.rstrip('/')}"
    f"{urllib.parse.quote(offset_paths[committed_batch], safe='/')}?download=true"
)
request = urllib.request.Request(offset_url, headers=headers)
with urllib.request.urlopen(request, timeout=10) as response:
    lines = response.read().decode("utf-8").splitlines()

documents = []
for line in lines:
    if line.startswith("{"):
        try:
            documents.append(json.loads(line))
        except json.JSONDecodeError:
            pass

def versions(value):
    found = []
    if isinstance(value, dict):
        for key in ("sourceVersion", "reservoirVersion", "version", "logOffset"):
            candidate = value.get(key)
            if isinstance(candidate, int):
                found.append(candidate)
        for nested in value.values():
            found.extend(versions(nested))
    elif isinstance(value, list):
        for nested in value:
            found.extend(versions(nested))
    return found

candidates = [version for document in documents for version in versions(document)]
if not candidates:
    print(f"{delta_version}\t-1\tunavailable")
    raise SystemExit(0)
tier0_version = max(candidates)
print(f"{delta_version}\t{tier0_version}\t{max(0, delta_version - tier0_version)}")
PY
}

prepare_lag_log() {
  printf 'timestamp\tepoch_seconds\tphase\tevents_end_offset\ttruth_end_offset\tevents_processed_offset\ttruth_processed_offset\ttotal_lag\tevents_batch_log_epoch\tevents_batch_id\tevents_batch_rows\ttruth_batch_log_epoch\ttruth_batch_id\ttruth_batch_rows\tods_delta_version\ttier0_processed_version\ttier0_lag\n' \
    > "$EXP_DIR/offsets/lag-samples.tsv"
}

record_lag_sample() {
  local phase="$1"
  local events_end truth_end checkpoint_offsets events_processed truth_processed lag
  local events_batch_log_epoch="-1" events_batch_id="-1" events_batch_rows="-1"
  local truth_batch_log_epoch="-1" truth_batch_id="-1" truth_batch_rows="-1"
  local ods_delta_version="unavailable" tier0_processed_version="unavailable" tier0_lag="unavailable"
  local tier0_versions=""
  events_end="$(topic_end_offsets "$EVENTS_TOPIC" 2>/dev/null || echo -1)"
  truth_end="$(topic_end_offsets "$TRUTH_TOPIC" 2>/dev/null || echo -1)"
  if checkpoint_offsets="$(stream_checkpoint_offsets 2>/dev/null)"; then
    IFS=$'\t' read -r \
      events_processed truth_processed \
      events_batch_log_epoch events_batch_id events_batch_rows \
      truth_batch_log_epoch truth_batch_id truth_batch_rows \
      <<< "$checkpoint_offsets"
    lag=$(( (events_end - events_processed) + (truth_end - truth_processed) ))
    (( lag < 0 )) && lag=0
  else
    events_processed="unavailable"
    truth_processed="unavailable"
    lag="unavailable"
  fi
  if [[ "$STREAM_TOPOLOGY" != "ods" ]]; then
    if tier0_versions="$(tier0_checkpoint_versions 2>/dev/null)"; then
      IFS=$'\t' read -r ods_delta_version tier0_processed_version tier0_lag <<< "$tier0_versions"
    fi
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$(date --iso-8601=seconds)" "$(date +%s)" "$phase" \
    "$events_end" "$truth_end" "$events_processed" "$truth_processed" "$lag" \
    "$events_batch_log_epoch" "$events_batch_id" "$events_batch_rows" \
    "$truth_batch_log_epoch" "$truth_batch_id" "$truth_batch_rows" \
    "$ods_delta_version" "$tier0_processed_version" "$tier0_lag" \
    >> "$EXP_DIR/offsets/lag-samples.tsv"
}

LAG_SAMPLER_PID=""

stop_lag_sampler() {
  if [[ -n "$LAG_SAMPLER_PID" ]]; then
    kill "$LAG_SAMPLER_PID" >/dev/null 2>&1 || true
    wait "$LAG_SAMPLER_PID" >/dev/null 2>&1 || true
    LAG_SAMPLER_PID=""
  fi
}

start_lag_sampler() {
  local phase="$1"
  (
    trap 'exit 0' TERM INT
    while true; do
      record_lag_sample "$phase"
      sleep "$LAG_SAMPLE_SECONDS"
    done
  ) &
  LAG_SAMPLER_PID=$!
}

wait_for_stream_drain() {
  local started_at now elapsed lag quiet=0 quiet_since=0 success=false
  started_at="$(date +%s)"
  while true; do
    record_lag_sample drain
    lag="$(
      tail -n 1 "$EXP_DIR/offsets/lag-samples.tsv" \
        | awk -F '\t' '{print $8}'
    )"

    now="$(date +%s)"
    if [[ "$lag" =~ ^[0-9]+$ ]] && (( lag == 0 )); then
      (( quiet_since == 0 )) && quiet_since="$now"
      quiet=$(( now - quiet_since + 1 ))
    else
      quiet=0
      quiet_since=0
    fi

    echo "Drain: lag=${lag} quiet=${quiet}/${DRAIN_QUIET_SECONDS}s"
    if (( quiet >= DRAIN_QUIET_SECONDS )); then
      success=true
      break
    fi

    elapsed=$(( now - started_at ))
    if (( elapsed >= DRAIN_TIMEOUT_SECONDS )); then
      break
    fi
    sleep "$LAG_SAMPLE_SECONDS"
  done

  now="$(date +%s)"
  DRAIN_STARTED_AT="$started_at"
  DRAIN_COMPLETED_AT="$now"
  DRAIN_ELAPSED_SECONDS=$(( now - started_at ))
  export DRAIN_STARTED_AT DRAIN_COMPLETED_AT DRAIN_ELAPSED_SECONDS
  [[ "$success" == "true" ]] \
    || fail "Kafka lag did not remain zero for ${DRAIN_QUIET_SECONDS}s within ${DRAIN_TIMEOUT_SECONDS}s; inspect $EXP_DIR/offsets/lag-samples.tsv"
}

wait_for_tier0_drain() {
  local started_at now elapsed lag quiet=0 quiet_since=0 success=false
  started_at="$(date +%s)"
  while true; do
    record_lag_sample tier0-drain
    lag="$(
      tail -n 1 "$EXP_DIR/offsets/lag-samples.tsv" \
        | awk -F '\t' '{print $17}'
    )"

    now="$(date +%s)"
    if [[ "$lag" =~ ^[0-9]+$ ]] && (( lag == 0 )); then
      (( quiet_since == 0 )) && quiet_since="$now"
      quiet=$(( now - quiet_since + 1 ))
    else
      quiet=0
      quiet_since=0
    fi

    echo "Tier0 drain: lag=${lag} quiet=${quiet}/${DRAIN_QUIET_SECONDS}s"
    if (( quiet >= DRAIN_QUIET_SECONDS )); then
      success=true
      break
    fi

    elapsed=$(( now - started_at ))
    if (( elapsed >= DRAIN_TIMEOUT_SECONDS )); then
      break
    fi
    sleep "$LAG_SAMPLE_SECONDS"
  done

  now="$(date +%s)"
  TIER0_DRAIN_STARTED_AT="$started_at"
  TIER0_DRAIN_COMPLETED_AT="$now"
  TIER0_DRAIN_ELAPSED_SECONDS=$(( now - started_at ))
  export TIER0_DRAIN_STARTED_AT TIER0_DRAIN_COMPLETED_AT TIER0_DRAIN_ELAPSED_SECONDS
  [[ "$success" == "true" ]] \
    || fail "Tier0 did not catch up to ODS within ${DRAIN_TIMEOUT_SECONDS}s; inspect $EXP_DIR/offsets/lag-samples.tsv"
}

generator_state_fingerprint() {
  for path in \
    "$ROOT/RealTime/data_files/.sim_clock" \
    "$ROOT/RealTime/data_files/dim_user_injected.csv" \
    "$ROOT/RealTime/data_files/graph_state.log" \
    "$ROOT/RealTime/data_files/interaction_state.log"; do
    if [[ -f "$path" ]]; then
      sha256sum "$path"
    else
      echo "missing  $path"
    fi
  done
}

run_capture() {
  local log="$1"
  shift
  "$@" 2>&1 | tee "$log"
  return "${PIPESTATUS[0]}"
}

STATUS="running"
if [[ "$REUSE_INPUT" == "true" ]]; then
  PHASE="copy-reused-ods"
  write_manifest
  if ! run_capture "$LOG_DIR/copy-reused-ods.log" copy_reused_ods; then
    fail "failed to copy ODS from $SOURCE_LAKE_ROOT"
  fi

  if [[ "$STREAM_TOPOLOGY" == "tier0" ]]; then
    PHASE="stream-tier0-replay"
    write_manifest
    prepare_lag_log
    start_all_stream_roles
    start_all_stream_log_followers
    echo "Replay ODS copied; waiting for Tier0 to catch up"
    wait_for_tier0_drain
    stop_all_streams
  fi
else
  snapshot_offsets start
  if [[ "$LOAD_MODE" == "preload" ]]; then
    PHASE="preload"
    write_manifest
    run_generator_phase false
    snapshot_offsets producer-end
  fi

  PHASE="stream"
  write_manifest
  start_all_stream_roles
  prepare_lag_log
  start_all_stream_log_followers

  if [[ "$LOAD_MODE" == "concurrent" ]]; then
    run_generator_phase true
    snapshot_offsets producer-end
  fi

  echo "Input phase finished; waiting for Kafka lag=0 for ${DRAIN_QUIET_SECONDS}s"
  wait_for_stream_drain
  if [[ "$STREAM_TOPOLOGY" != "ods" ]]; then
    echo "Kafka drained; waiting for Tier0 to catch up to ODS"
    wait_for_tier0_drain
  fi
  snapshot_offsets end
  stop_all_streams
fi

if [[ "$SKIP_DOWNSTREAM" != "true" ]]; then
  if [[ "$TARGET_DT" == "auto" ]]; then
    PHASE="resolve-target-dt"
    write_manifest
    TARGET_DT="$(resolve_target_dt)"
    export TARGET_DT
    [[ "$TARGET_DT" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] \
      || fail "could not resolve a complete target dt"
    echo "Resolved target_dt=$TARGET_DT"
  fi

  run_step_required() {
    local phase="$1"
    local log="$2"
    shift 2
    PHASE="$phase"
    write_manifest
    if ! run_capture "$log" "$@"; then
      fail "$phase failed; inspect $log"
    fi
  }

  run_step_required batch "$LOG_DIR/batch.log" \
    run_spark_class com.hub.app.BatchApp --step all --days "$DAYS"
  run_step_required verify "$LOG_DIR/verify.log" \
    run_spark_class com.hub.app.VerifyApp --days "$DAYS"

  PHASE="gate"
  write_manifest
  set +e
  run_capture "$LOG_DIR/gate.log" \
    run_spark_class com.hub.app.GateApp --stage all --dt "$TARGET_DT"
  GATE_EXIT=$?
  set -e
  export GATE_EXIT
  if [[ "$GATE_EXIT" -ne 0 && "$GATE_EXIT" -ne 1 && "$GATE_EXIT" -ne 2 ]]; then
    fail "Gate execution failed unexpectedly with exit $GATE_EXIT"
  fi
fi

PHASE="finalize"
STATUS="completed"
write_manifest

cat > "$EXP_DIR/summary.txt" <<EOF
experiment_id=$EXP_ID
status=$STATUS
target_dt=$TARGET_DT
profile=$PROFILE
online_duration_seconds=$DURATION_SECONDS
target_event_days=$TARGET_EVENT_DAYS
max_events=$MAX_EVENTS
stream_topology=$STREAM_TOPOLOGY
spark_master=$SPARK_MASTER
driver_memory=$DRIVER_MEMORY
dynamic_allocation_enabled=$DYNAMIC_ALLOCATION_ENABLED
aqe_enabled=$AQE_ENABLED
aqe_coalesce_enabled=$AQE_COALESCE_ENABLED
shuffle_partitions=$SHUFFLE_PARTITIONS
lineage_enabled=$LINEAGE_ENABLED
skip_downstream=$SKIP_DOWNSTREAM
drain_timeout_seconds=$DRAIN_TIMEOUT_SECONDS
drain_quiet_seconds=$DRAIN_QUIET_SECONDS
drain_elapsed_seconds=$DRAIN_ELAPSED_SECONDS
tier0_drain_elapsed_seconds=$TIER0_DRAIN_ELAPSED_SECONDS
lake_root=$LAKE_ROOT
events_topic=$EVENTS_TOPIC
truth_topic=$TRUTH_TOPIC
gate_exit_code=$GATE_EXIT
pipeline_run_id=$PIPELINE_RUN_ID
EOF

echo "Experiment completed: $EXP_DIR"
echo "Manifest: $MANIFEST"
echo "Gate exit code: $GATE_EXIT"

