#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE_FILE="${ROOT}/infra/trino/docker-compose.yml"
MAINTENANCE_FILE="${ROOT}/infra/trino/docker-compose.maintenance.yml"

if ! docker network inspect crt_default >/dev/null 2>&1; then
  echo "error: crt_default network is absent."
  echo "Start the warehouse environment before Trino; see Full_Observation_Runbook.md §5.2/§10.4."
  exit 1
fi

# 第一阶段需要写 Hive Metastore：登记表和首次创建 schema。
docker compose \
  -f "${COMPOSE_FILE}" \
  -f "${MAINTENANCE_FILE}" \
  up -d --force-recreate trino

if ! python3 "${ROOT}/infra/trino/register_delta_tables.py" --bootstrap; then
  docker compose -f "${COMPOSE_FILE}" up -d --force-recreate trino
  echo "error: Delta registration failed; Trino has been restored to read-only mode."
  echo "Create the warehouse data first; see Full_Observation_Runbook.md §10.4."
  exit 1
fi

# 第二阶段恢复严格只读，DBeaver 最终连接到的就是这一实例。
docker compose -f "${COMPOSE_FILE}" up -d --force-recreate trino
python3 "${ROOT}/infra/trino/register_delta_tables.py" --verify
