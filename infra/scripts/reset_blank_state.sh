#!/usr/bin/env bash
# Reset the standard CRT runtime to a blank, reproducible baseline.
#
# The script is a dry-run unless --apply is supplied. It removes runtime data,
# not source code, build dependencies, images, or configuration files.
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE_MAIN="$ROOT/infra/docker-compose.yml"
COMPOSE_AIRFLOW="$ROOT/infra/airflow/docker-compose.yml"
COMPOSE_TRINO="$ROOT/infra/trino/docker-compose.yml"
SPARK_IMAGE="${CRT_RESET_SPARK_IMAGE:-apache/spark:3.5.3}"

APPLY=false
BACKUP=true
INCLUDE_EXPERIMENTS=false
BACKUP_DIR="${CRT_RESET_BACKUP_DIR:-/tmp}"
STAMP="$(date +%Y%m%d-%H%M%S)"

usage() {
  cat <<'EOF'
Usage:
  infra/scripts/reset_blank_state.sh [options]

Default mode is a dry run. Nothing is deleted.

Options:
  --apply                 Execute the reset.
  --no-backup             Do not archive local standard runtime artifacts.
  --backup-dir DIR        Backup directory (default: /tmp).
  --include-experiments   Also delete local warehouse-experiments/runs/ summaries.
  --help                  Show this help.

The reset removes:
  - CRT containers and project networks;
  - Kafka, SeaweedFS, Redis, Spark History, Airflow/Agent DB and Hive Metastore
    Docker volumes; because Kafka and SeaweedFS are shared, experiment topics and
    experiment lake objects are removed as well;
  - every file under RealTime/data_files/, including seed CSVs and .seed_version;
  - observed lineage run directories;
  - Airflow logs, local Agent reports, and generated semantic exports;
  - generated Adapter .generated directories;
  - optionally warehouse-experiments/runs/.

It preserves:
  - source code, documentation, tests and Git history;
  - infra/seaweedfs/s3.json;
  - infra/jars/ and Docker images;
  - Maven targets and Python virtual environments;
  - local throughput summaries under warehouse-experiments/runs/ unless
    --include-experiments is supplied.
EOF
}

while (($# > 0)); do
  case "$1" in
    --apply) APPLY=true; shift ;;
    --no-backup) BACKUP=false; shift ;;
    --backup-dir)
      BACKUP_DIR="${2:?--backup-dir requires a path}"
      shift 2
      ;;
    --include-experiments) INCLUDE_EXPERIMENTS=true; shift ;;
    --help|-h) usage; exit 0 ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

say() {
  printf '%s\n' "$*"
}

run() {
  if [[ "$APPLY" == "true" ]]; then
    "$@"
  else
    printf '[dry-run]'
    printf ' %q' "$@"
    printf '\n'
  fi
}

require_docker() {
  command -v docker >/dev/null 2>&1 || {
    echo "ERROR: docker is required" >&2
    exit 1
  }
  docker image inspect "$SPARK_IMAGE" >/dev/null 2>&1 || {
    echo "ERROR: Docker image not found: $SPARK_IMAGE" >&2
    exit 1
  }
}

backup_local_runtime() {
  [[ "$BACKUP" == "true" ]] || return 0

  local archive
  archive="$BACKUP_DIR/crt-blank-reset-$STAMP.tar.gz"
  local paths=()
  local candidate
  for candidate in \
    "RealTime/data_files" \
    "lineage/observed" \
    "crt-agent/local" \
    "infra/airflow/logs"; do
    [[ -e "$ROOT/$candidate" ]] && paths+=("$candidate")
  done

  if ((${#paths[@]} == 0)); then
    return 0
  fi

  if [[ "$APPLY" == "true" ]]; then
    mkdir -p "$BACKUP_DIR"
    tar -czf "$archive" -C "$ROOT" "${paths[@]}"
    say "BACKUP $archive"
  else
    say "BACKUP would be written to $archive"
  fi
}

stop_and_remove_crt_runtime() {
  if [[ "$APPLY" == "true" ]]; then
    docker compose -f "$COMPOSE_AIRFLOW" down --remove-orphans >/dev/null 2>&1 || true
    docker compose -f "$COMPOSE_TRINO" down --remove-orphans >/dev/null 2>&1 || true
    docker compose \
      -f "$COMPOSE_MAIN" \
      --profile tools \
      --profile generator \
      --profile stream \
      --profile cube \
      down --remove-orphans >/dev/null 2>&1 || true

    mapfile -t crt_containers < <(
      docker ps -a --format '{{.Names}}' | awk '/^crt-/ {print}'
    )
    if ((${#crt_containers[@]} > 0)); then
      docker rm -f "${crt_containers[@]}" >/dev/null
    fi
  else
    say "REMOVE CRT containers via Compose down and any remaining names beginning with crt-"
  fi
}

remove_runtime_volumes() {
  local candidates=(
    crt-airflow_airflow-db
    crt-hive-metastore-state
    crt_kafka-data
    crt_redis-data
    crt_seaweedfs-data
    crt_spark-events
  )
  local existing=()
  local volume

  if [[ "$APPLY" == "true" ]]; then
    for volume in "${candidates[@]}"; do
      if docker volume inspect "$volume" >/dev/null 2>&1; then
        existing+=("$volume")
      fi
    done
    if ((${#existing[@]} > 0)); then
      docker volume rm "${existing[@]}" >/dev/null
    fi
  else
    for volume in "${candidates[@]}"; do
      say "REMOVE Docker volume if present: $volume"
    done
  fi

  if [[ "$APPLY" == "true" ]]; then
    local network
    for network in crt_default crt-airflow_default crt-query; do
      if docker network inspect "$network" >/dev/null 2>&1; then
        docker network rm "$network" >/dev/null 2>&1 || true
      fi
    done
  fi
}

clear_local_runtime() {
  local data_dir="$ROOT/RealTime/data_files"
  local observed_dir="$ROOT/lineage/observed"
  local agent_local="$ROOT/crt-agent/local"
  local airflow_logs="$ROOT/infra/airflow/logs"
  local adapter_profiles="$ROOT/crt-agent-adapter/profiles"
  local experiments_dir="$ROOT/warehouse-experiments/runs"

  if [[ "$APPLY" == "true" ]]; then
    mkdir -p "$data_dir" "$observed_dir" "$agent_local" "$airflow_logs"

    docker run --rm -u 0:0 \
      -v "$data_dir:/reset/data-files" \
      -v "$observed_dir:/reset/observed" \
      -v "$agent_local:/reset/agent-local" \
      -v "$airflow_logs:/reset/airflow-logs" \
      "$SPARK_IMAGE" \
      bash -lc '
        find /reset/data-files -mindepth 1 -delete
        find /reset/observed -mindepth 1 ! -name README.md -delete
        find /reset/agent-local -mindepth 1 -delete
        find /reset/airflow-logs -mindepth 1 -delete
        chown '"$(id -u):$(id -g)"' /reset/data-files
      '

    if [[ -d "$adapter_profiles" ]]; then
      find "$adapter_profiles" -type d -name .generated -prune -exec rm -rf -- {} +
    fi

    if [[ "$INCLUDE_EXPERIMENTS" == "true" && -d "$experiments_dir" ]]; then
      find "$experiments_dir" -mindepth 1 -delete
    fi
  else
    say "CLEAR every file under: $data_dir"
    say "CLEAR observed lineage run directories under: $observed_dir (keep README.md)"
    say "CLEAR every file under: $agent_local"
    say "CLEAR every file under: $airflow_logs"
    say "REMOVE generated Adapter directories: $adapter_profiles/*/.generated"
    if [[ "$INCLUDE_EXPERIMENTS" == "true" ]]; then
      say "CLEAR every file under: $experiments_dir"
    else
      say "KEEP local throughput summaries: $experiments_dir"
    fi
  fi
}

say "CRT blank reset"
say "  project: $ROOT"
say "  mode:    $([[ "$APPLY" == "true" ]] && echo APPLY || echo DRY-RUN)"
say "  backup:  $BACKUP"
say "  experiments: $([[ "$INCLUDE_EXPERIMENTS" == "true" ]] && echo DELETE || echo KEEP)"

require_docker
backup_local_runtime
stop_and_remove_crt_runtime
remove_runtime_volumes
clear_local_runtime

if [[ "$APPLY" == "true" ]]; then
  say "RESET complete. The next README run will recreate Kafka, SeaweedFS, Airflow,"
  say "Agent database, Hive Metastore, seeds, graph, interaction state, and runtime."
else
  say "Dry run complete. Re-run with --apply to execute."
fi
