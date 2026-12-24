#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

for command_name in docker mvn java python3 uv; do
  if ! command -v "$command_name" >/dev/null 2>&1; then
    echo "[quickstart] missing required command: $command_name" >&2
    exit 1
  fi
done

if ! docker info >/dev/null 2>&1; then
  echo "[quickstart] Docker daemon is not available" >&2
  exit 1
fi

S3_CONFIG="$ROOT/infra/seaweedfs/s3.json"
if [[ ! -f "$S3_CONFIG" ]]; then
  cp "$ROOT/infra/seaweedfs/s3.example.json" "$S3_CONFIG"
  echo "[quickstart] created $S3_CONFIG"
fi

required_jars=(
  delta-spark_2.12-3.2.1.jar
  delta-storage-3.2.1.jar
  hadoop-aws-3.3.4.jar
  aws-java-sdk-bundle-1.12.262.jar
  antlr4-runtime-4.9.3.jar
  spark-sql-kafka-0-10_2.12-3.5.3.jar
  spark-token-provider-kafka-0-10_2.12-3.5.3.jar
  kafka-clients-3.4.1.jar
  commons-pool2-2.12.0.jar
  jedis-5.1.2.jar
  json-20231013.jar
  openlineage-spark_2.12-1.55.0.jar
)
missing_jars=false
for jar_name in "${required_jars[@]}"; do
  [[ -f "$ROOT/infra/jars/$jar_name" ]] || missing_jars=true
done
if [[ "$missing_jars" == true ]]; then
  echo "[quickstart] downloading Spark runtime jars"
  mvn -s "$ROOT/RealTime/settings.xml" \
    -f "$ROOT/infra/jars/pom.xml" \
    -B dependency:copy-dependencies \
    -DoutputDirectory="$ROOT/infra/jars"
fi

if [[ ! -f "$ROOT/target/crt-warehouse-0.1.0.jar" || \
      ! -f "$ROOT/RealTime/target/mock-generator-1.0-SNAPSHOT.jar" ]]; then
  echo "[quickstart] building warehouse and Generator"
  (cd "$ROOT" && mvn -s RealTime/settings.xml -B -DskipTests package)
  (cd "$ROOT/RealTime" && mvn -s settings.xml -B -DskipTests package)
fi

ENV_FILE="$ROOT/crt-agent/.env"
if [[ ! -f "$ENV_FILE" ]]; then
  cp "$ROOT/crt-agent/.env.example" "$ENV_FILE"
  echo "[quickstart] created $ENV_FILE"
fi

python3 - "$S3_CONFIG" "$ENV_FILE" <<'PY'
import json
import sys
from pathlib import Path

s3_path = Path(sys.argv[1])
env_path = Path(sys.argv[2])
config = json.loads(s3_path.read_text(encoding="utf-8"))
credentials = None
for identity in config.get("identities", []):
    for credential in identity.get("credentials", []):
        if credential.get("accessKey") and credential.get("secretKey"):
            credentials = credential
            break
    if credentials:
        break
if credentials is None:
    raise SystemExit("[quickstart] no SeaweedFS credentials found in s3.json")

updates = {
    "CRT_AGENT_OBJECT_STORE_ACCESS_KEY": credentials["accessKey"],
    "CRT_AGENT_OBJECT_STORE_SECRET_KEY": credentials["secretKey"],
}
lines = env_path.read_text(encoding="utf-8").splitlines()
seen = set()
result = []
for line in lines:
    if "=" in line and not line.lstrip().startswith("#"):
        key, value = line.split("=", 1)
        if key in updates:
            seen.add(key)
            if value == "":
                line = f"{key}={updates[key]}"
    result.append(line)
for key, value in updates.items():
    if key not in seen:
        result.append(f"{key}={value}")
env_path.write_text("\n".join(result) + "\n", encoding="utf-8")
PY

(cd "$ROOT/crt-agent" && uv sync --extra llm)

export PROFILE="${PROFILE:-observation-normal}"
export DAYS="${DAYS:-3}"
export TARGET_DT="${TARGET_DT:-auto}"
export RUN_NAME="${RUN_NAME:-quickstart-$(date +%Y%m%d-%H%M%S)}"
PIPELINE_RUN_ID="${CRT_PIPELINE_RUN_ID:-$(python3 -c 'import uuid; print(uuid.uuid4())')}"
export CRT_PIPELINE_RUN_ID="$PIPELINE_RUN_ID"

RUN_DIR="$ROOT/local/quickstart/runs/$RUN_NAME"
mkdir -p "$RUN_DIR"
OBSERVATION_LOG="$RUN_DIR/observation.log"

echo "[quickstart] observation log: $OBSERVATION_LOG"
set +e
"$ROOT/infra/scripts/run_observation.sh" 2>&1 | tee "$OBSERVATION_LOG"
observation_status=${PIPESTATUS[0]}
set -e
if (( observation_status != 0 )); then
  echo "[quickstart] observation failed; see $OBSERVATION_LOG" >&2
  exit "$observation_status"
fi

TARGET_DT_VALUE="$(sed -n 's/^\[observation\] resolved target_dt=//p' "$OBSERVATION_LOG" | tail -1)"
GATE_RUN_ID="$(sed -n 's/^LATEST GATE run_id=//p' "$OBSERVATION_LOG" | tail -1)"
if [[ -z "$TARGET_DT_VALUE" || -z "$GATE_RUN_ID" ]]; then
  echo "[quickstart] failed to extract target_dt or gate_run_id; see $OBSERVATION_LOG" >&2
  exit 1
fi

MANIFEST_PATH="$(
  find "$ROOT/RealTime/data_files/run_manifest" \
    -maxdepth 1 -type f -name "${RUN_NAME}*.json" \
    -printf '%T@ %p\n' 2>/dev/null |
    sort -nr |
    head -1 |
    cut -d' ' -f2- || true
)"
if [[ -z "$MANIFEST_PATH" ]]; then
  echo "[quickstart] warning: no Generator manifest found for $RUN_NAME" >&2
fi

mapfile -t SPARK_APP_IDS < <(
  python3 - "$ROOT" "$PIPELINE_RUN_ID" <<'PY'
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
pipeline_run_id = sys.argv[2]
components = root / "lineage" / "observed" / f"pipeline_run_id={pipeline_run_id}" / "components"
seen = set()
for path in sorted(components.glob("*/status.json")):
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        continue
    if payload.get("component") == "Spark-shell":
        continue
    app_id = payload.get("spark_application_id")
    if isinstance(app_id, str) and app_id and app_id not in seen:
        seen.add(app_id)
        print(app_id)
PY
)

AGENT_RUN_ID="${AGENT_RUN_ID:-diagnose-$(date +%Y%m%d-%H%M%S)}"
CONTEXT_FILE="$RUN_DIR/context.env"
{
  printf 'RUN_NAME=%q\n' "$RUN_NAME"
  printf 'TARGET_DT=%q\n' "$TARGET_DT_VALUE"
  printf 'PIPELINE_RUN_ID=%q\n' "$PIPELINE_RUN_ID"
  printf 'GATE_RUN_ID=%q\n' "$GATE_RUN_ID"
  printf 'GENERATOR_MANIFEST_PATH=%q\n' "$MANIFEST_PATH"
  printf 'SPARK_APPLICATION_IDS=%q\n' "${SPARK_APP_IDS[*]}"
  printf 'AGENT_RUN_ID=%q\n' "$AGENT_RUN_ID"
} > "$CONTEXT_FILE"

AGENT_ARGS=(
  run
  --run-id "$AGENT_RUN_ID"
  --gate-run-id "$GATE_RUN_ID"
  --dt "$TARGET_DT_VALUE"
  --pipeline-run-id "$PIPELINE_RUN_ID"
)
if [[ -n "$MANIFEST_PATH" ]]; then
  AGENT_ARGS+=(--generator-manifest-path "$MANIFEST_PATH")
fi
for app_id in "${SPARK_APP_IDS[@]}"; do
  AGENT_ARGS+=(--spark-application-id "$app_id")
done

AGENT_LOG="$RUN_DIR/agent.log"
echo "[quickstart] running Agent; log=$AGENT_LOG"
set +e
(
  set -e
  cd "$ROOT/crt-agent"
  uv run alembic upgrade head
  uv run crt-agent semantic import
  uv run crt-agent "${AGENT_ARGS[@]}"
) 2>&1 | tee "$AGENT_LOG"
agent_status=${PIPESTATUS[0]}
set -e
if (( agent_status != 0 )); then
  echo "[quickstart] Agent failed; see $AGENT_LOG" >&2
  echo "[quickstart] context: $CONTEXT_FILE" >&2
  exit "$agent_status"
fi

echo "[quickstart] completed"
echo "[quickstart] context: $CONTEXT_FILE"
echo "[quickstart] agent_run_id: $AGENT_RUN_ID"
echo "[quickstart] report_dir: $ROOT/crt-agent/local/reports/$AGENT_RUN_ID"
