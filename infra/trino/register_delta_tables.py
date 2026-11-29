#!/usr/bin/env python3
"""Register the existing CRT Delta tables with Trino's delta_lake catalog.

The script only mutates Hive Metastore metadata. It never writes or deletes
Delta data in SeaweedFS.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any


TRINO_URL = "http://localhost:8081"
USER = "crt"
LAKE_ROOT = "s3://crt-lake"


@dataclass(frozen=True)
class Table:
    schema: str
    name: str

    @property
    def location(self) -> str:
        return f"{LAKE_ROOT}/{self.schema}/{self.name}"

    @property
    def qualified_name(self) -> str:
        return f'delta_lake."{self.schema}"."{self.name}"'


TABLES = [
    # ODS / truth
    Table("ods", "events"),
    Table("ods", "groundtruth"),
    # Tier0 stream snapshots
    Table("tier0", "heat_snapshot"),
    Table("tier0", "cheat_events"),
    # DIM
    Table("dim", "user"),
    Table("dim", "item"),
    Table("dim", "edge"),
    # DWD
    Table("dwd", "exposure"),
    Table("dwd", "click"),
    Table("dwd", "consume"),
    Table("dwd", "interaction"),
    Table("dwd", "relation"),
    Table("dwd", "publish"),
    Table("dwd", "session"),
    # DWS
    Table("dws", "funnel_hourly"),
    Table("dws", "channel_hourly"),
    Table("dws", "content_daily"),
    Table("dws", "author_daily"),
    Table("dws", "relation_daily"),
    Table("dws", "session_daily"),
    Table("dws", "user_daily"),
    Table("dws", "quality_daily"),
    Table("dws", "position_daily"),
    Table("dws", "retention_daily"),
    Table("dws", "cold_start_daily"),
    # Verify / semantic / ops
    Table("verify", "attribution"),
    Table("verify", "heat"),
    Table("semantic", "metric_dict"),
    Table("ops", "run_manifest"),
    Table("ops", "partition_status"),
]


class TrinoError(RuntimeError):
    pass


class TrinoClient:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")

    def query(self, sql: str) -> list[list[Any]]:
        request = urllib.request.Request(
            f"{self.base_url}/v1/statement",
            data=sql.encode("utf-8"),
            method="POST",
            headers={
                "X-Trino-User": USER,
                "X-Trino-Catalog": "delta_lake",
                "X-Trino-Schema": "information_schema",
                "Content-Type": "text/plain; charset=utf-8",
            },
        )

        with urllib.request.urlopen(request, timeout=30) as response:
            payload = json.load(response)

        rows: list[list[Any]] = []
        while True:
            if "error" in payload:
                message = payload["error"].get("message", payload["error"])
                raise TrinoError(str(message))

            rows.extend(payload.get("data", []))
            next_uri = payload.get("nextUri")
            if not next_uri:
                return rows

            with urllib.request.urlopen(next_uri, timeout=30) as response:
                payload = json.load(response)


def wait_for_trino(client: TrinoClient, timeout_seconds: int = 90) -> None:
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            client.query("SELECT 1")
            return
        except (TrinoError, OSError, TimeoutError) as exc:
            last_error = exc
            time.sleep(2)
    raise TrinoError(f"Trino did not become ready: {last_error}")


def list_tables(client: TrinoClient, schema: str) -> set[str]:
    rows = client.query(f'SHOW TABLES FROM delta_lake."{schema}"')
    return {str(row[0]) for row in rows}


def list_schemas(client: TrinoClient) -> set[str]:
    rows = client.query("SHOW SCHEMAS FROM delta_lake")
    return {str(row[0]) for row in rows}


def register_tables(client: TrinoClient, bootstrap: bool) -> None:
    registered = 0
    skipped = 0

    schemas = sorted({table.schema for table in TABLES})
    existing_schemas = list_schemas(client)
    missing_schemas = [schema for schema in schemas if schema not in existing_schemas]
    if missing_schemas:
        if not bootstrap:
            raise TrinoError(
                "missing schemas: "
                + ", ".join(missing_schemas)
                + ". Run `bash infra/trino/up.sh`; its maintenance phase "
                "creates schemas before restoring read-only access."
            )
        for schema in missing_schemas:
            client.query(f'CREATE SCHEMA IF NOT EXISTS delta_lake."{schema}"')
            print(f"[schema] {schema}")

    for table in TABLES:
        existing = list_tables(client, table.schema)
        if table.name in existing:
            print(f"[skip] {table.schema}.{table.name}")
            skipped += 1
            continue

        try:
            client.query(
                "CALL delta_lake.system.register_table("
                f"schema_name => '{table.schema}', "
                f"table_name => '{table.name}', "
                f"table_location => '{table.location}'"
                ")"
            )
        except TrinoError as exc:
            raise TrinoError(
                f"cannot register {table.schema}.{table.name} at "
                f"{table.location}: {exc}. The Delta table may not exist yet; "
                "run the warehouse workflow before starting Trino."
            ) from exc
        print(f"[register] {table.schema}.{table.name} <- {table.location}")
        registered += 1

    print(f"registered={registered} skipped={skipped} total={len(TABLES)}")


def verify_tables(client: TrinoClient) -> None:
    visible = client.query(
        """
        SELECT table_schema, count(*) AS table_count
        FROM delta_lake.information_schema.tables
        WHERE table_schema NOT IN ('information_schema', 'sys')
        GROUP BY table_schema
        ORDER BY table_schema
        """
    )
    print("[schemas]")
    for schema, count in visible:
        print(f"  {schema}: {count}")

    cross_table_sql = """
        SELECT
            e.dt,
            e.user_id,
            u.level,
            e.item_id,
            i.category
        FROM delta_lake.dwd.exposure e
        JOIN delta_lake.dim."user" u ON e.user_id = u.user_id
        JOIN delta_lake.dim.item i ON e.item_id = i.item_id
        ORDER BY e.dt DESC, e.user_id, e.item_id
        LIMIT 5
    """
    rows = client.query(cross_table_sql)
    print("[cross-table sample]")
    print("  dt | user_id | level | item_id | category")
    for row in rows:
        print("  " + " | ".join("NULL" if value is None else str(value) for value in row))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default=TRINO_URL)
    parser.add_argument(
        "--bootstrap",
        action="store_true",
        help="allow maintenance mode to create missing schemas",
    )
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()

    client = TrinoClient(args.url)
    try:
        wait_for_trino(client)
        register_tables(client, bootstrap=args.bootstrap)
        if args.verify:
            verify_tables(client)
    except (TrinoError, OSError, TimeoutError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
