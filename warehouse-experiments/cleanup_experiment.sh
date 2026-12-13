#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE="$ROOT/infra/docker-compose.yml"
RUNS_ROOT="$SCRIPT_DIR/runs"

usage() {
  cat <<'EOF'
Usage:
  ./cleanup_experiment.sh --experiment-id EXP_ID [--apply] [--no-restart-history]

Default mode only prints the exact targets that would be removed.

Deletes:
  - s3a://crt-lake/experiments/<EXP_ID>/
  - Kafka topics recorded in manifest.json
  - Spark event logs for application IDs recorded in manifest.json
  - misplaced RealTime/data_files/run_manifest/<EXP_ID>-*.json files
  - warehouse-experiments/runs/<EXP_ID>/
  - History Server cache is restarted after event-log deletion

Never deletes:
  - s3a://crt-lake outside experiments/<EXP_ID>/
  - other experiment IDs
  - CRT Agent data
  - default Kafka topics
EOF
}

fail() {
  echo "ERROR: $*" >&2
  exit 2
}

EXP_ID=""
APPLY=false
RESTART_HISTORY=true

while [[ $# -gt 0 ]]; do
  case "$1" in
    --experiment-id) EXP_ID="${2:?}"; shift 2 ;;
    --apply) APPLY=true; shift ;;
    --no-restart-history) RESTART_HISTORY=false; shift ;;
    --help|-h) usage; exit 0 ;;
    *) fail "Unknown argument: $1" ;;
  esac
done

[[ "$EXP_ID" =~ ^exp-[A-Za-z0-9._-]+$ ]] \
  || fail "--experiment-id must look like exp-..."

EXP_DIR="$RUNS_ROOT/$EXP_ID"
MANIFEST="$EXP_DIR/manifest.json"
[[ -f "$MANIFEST" ]] || fail "manifest not found: $MANIFEST"

mapfile -t META < <(
  python3 - "$MANIFEST" <<'PY'
import json
import sys

data = json.load(open(sys.argv[1], encoding="utf-8"))
isolation = data.get("isolation", {})
print(isolation.get("lake_root", ""))
print(isolation.get("events_topic", ""))
print(isolation.get("truth_topic", ""))
for app in data.get("spark_applications", []):
    app_id = str(app.get("id", ""))
    if app_id:
        print(app_id)
PY
)

LAKE_ROOT="${META[0]:-}"
EVENTS_TOPIC="${META[1]:-}"
TRUTH_TOPIC="${META[2]:-}"
APP_IDS=("${META[@]:3}")

[[ "$LAKE_ROOT" == "s3a://crt-lake/experiments/$EXP_ID" ]] \
  || fail "manifest lake_root does not match the requested experiment: $LAKE_ROOT"

echo "Experiment: $EXP_ID"
echo "Local directory: $EXP_DIR"
echo "Lake prefix: $LAKE_ROOT/"
echo "Kafka event topic: ${EVENTS_TOPIC:-<none>}"
echo "Kafka truth topic: ${TRUTH_TOPIC:-<none>}"
echo "Spark applications:"
if [[ "${#APP_IDS[@]}" -eq 0 ]]; then
  echo "  <none recorded>"
else
  printf '  %s\n' "${APP_IDS[@]}"
fi

if [[ "$APPLY" != "true" ]]; then
  echo
  echo "Dry run only. Re-run with --apply to delete these targets."
  exit 0
fi

command -v docker >/dev/null || fail "docker is required"
command -v jshell >/dev/null || fail "jshell is required for S3 prefix deletion"

AWS_SDK_JAR="$ROOT/infra/jars/aws-java-sdk-bundle-1.12.262.jar"
[[ -f "$AWS_SDK_JAR" ]] || fail "missing $AWS_SDK_JAR"

delete_lake_prefix() {
  local jshell_prefs
  jshell_prefs="$(mktemp -d /tmp/crt-exp-cleanup.XXXXXX)"
  local status=0
  set +e
  jshell -J-Djava.util.prefs.userRoot="$jshell_prefs" --class-path "$AWS_SDK_JAR" <<EOF
import com.amazonaws.auth.*;
import com.amazonaws.client.builder.AwsClientBuilder.EndpointConfiguration;
import com.amazonaws.services.s3.*;
import com.amazonaws.services.s3.model.*;
var client = AmazonS3ClientBuilder.standard().withEndpointConfiguration(new EndpointConfiguration("${CRT_S3_ENDPOINT:-http://localhost:8333}", "${CRT_S3_REGION:-us-east-1}")).withPathStyleAccessEnabled(true).withCredentials(new AWSStaticCredentialsProvider(new BasicAWSCredentials("${CRT_S3_ACCESS_KEY:-crtadmin}", "${CRT_S3_SECRET_KEY:-crtadmin123}"))).build();
var prefix = "experiments/$EXP_ID/";
ListObjectsV2Request request = new ListObjectsV2Request().withBucketName("${CRT_S3_BUCKET:-crt-lake}").withPrefix(prefix);
ListObjectsV2Result listing;
do {
  listing = client.listObjectsV2(request);
  var keys = listing.getObjectSummaries().stream().map(S3ObjectSummary::getKey).toList();
  if (!keys.isEmpty()) {
    var delete = new DeleteObjectsRequest("${CRT_S3_BUCKET:-crt-lake}").withKeys(keys.toArray(String[]::new));
    client.deleteObjects(delete);
  }
  request.setContinuationToken(listing.getNextContinuationToken());
} while (listing.isTruncated());
System.out.println("DELETED s3://${CRT_S3_BUCKET:-crt-lake}/" + prefix);
/exit
EOF
  status=$?
  set -e
  rm -rf -- "$jshell_prefs"
  return "$status"
}

delete_topics() {
  for topic in "$EVENTS_TOPIC" "$TRUTH_TOPIC"; do
    [[ -n "$topic" ]] || continue
    [[ "$topic" =~ ^[A-Za-z0-9._-]+$ ]] || fail "unsafe topic name: $topic"
    docker exec crt-kafka /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server localhost:19092 \
      --delete --if-exists --topic "$topic" >/dev/null
    echo "DELETED topic $topic"
  done
}

delete_event_logs() {
  if ! docker volume inspect crt_spark-events >/dev/null 2>&1; then
    echo "Spark event-log volume crt_spark-events not found; skipping"
    return
  fi
  for app_id in "${APP_IDS[@]}"; do
    [[ "$app_id" =~ ^[A-Za-z0-9._-]+$ ]] || fail "unsafe Spark app id: $app_id"
    docker run --rm -u 0:0 -v crt_spark-events:/opt/spark-events apache/spark:3.5.3 \
      bash -lc "find /opt/spark-events -maxdepth 1 -type f \\( -name '${app_id}' -o -name '${app_id}.zstd' -o -name '${app_id}.inprogress' -o -name '${app_id}.inprogress.zstd' \\) -delete" \
      >/dev/null
    echo "DELETED Spark event logs for $app_id"
  done
}

delete_misplaced_generator_manifests() {
  local manifest_dir="$ROOT/RealTime/data_files/run_manifest"
  [[ -d "$manifest_dir" ]] || return
  docker run --rm -u 0:0 -v "$manifest_dir:/manifests" apache/spark:3.5.3 \
    bash -lc "find /manifests -maxdepth 1 -type f -name '${EXP_ID}-*.json' -delete" \
    >/dev/null
  echo "DELETED misplaced generator manifests matching ${EXP_ID}-*.json"
}

mapfile -t EXP_STREAM_CONTAINERS < <(
  docker ps -a --format '{{.Names}}' \
    | awk -v legacy="crt-$EXP_ID-stream" \
        '$0 == legacy || index($0, legacy "-") == 1'
)
docker rm -f \
  "${EXP_STREAM_CONTAINERS[@]}" \
  "crt-$EXP_ID-generator" >/dev/null 2>&1 || true
delete_topics
delete_lake_prefix
delete_event_logs
delete_misplaced_generator_manifests

if [[ "$RESTART_HISTORY" == "true" ]] && docker ps --format '{{.Names}}' | grep -qx 'crt-history-server'; then
  docker restart crt-history-server >/dev/null
  echo "RESTARTED crt-history-server"
fi

if ! rm -rf -- "$EXP_DIR"; then
  docker run --rm -u 0:0 -v "$RUNS_ROOT:/runs" apache/spark:3.5.3 \
    bash -lc "rm -rf -- '/runs/${EXP_ID}'"
fi
echo "DELETED local experiment directory $EXP_DIR"
echo "Cleanup complete for $EXP_ID"

