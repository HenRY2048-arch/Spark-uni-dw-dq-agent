"""执行只读 SQL，并限制返回行数和响应大小。"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from crt_agent.providers.http import BoundedHttpClient, UpstreamHttpError

_READ_ONLY_START = re.compile(r"^(select|with|show|describe|explain)\b", re.IGNORECASE)
_FORBIDDEN = re.compile(
    r"\b(insert|update|delete|merge|create|drop|alter|truncate|grant|revoke|call)\b",
    re.IGNORECASE,
)


class TrinoQueryError(RuntimeError):
    """SQL 执行失败，或结果超过限制。"""


@dataclass(frozen=True)
class TrinoColumn:
    """结果表中的一列。"""

    name: str
    type: str


@dataclass(frozen=True)
class TrinoQueryResult:
    """一次 SQL 查询返回的列、数据和统计信息。"""

    columns: tuple[TrinoColumn, ...]
    rows: tuple[tuple[Any, ...], ...]
    stats: dict[str, Any]

    def as_dicts(self) -> list[dict[str, Any]]:
        names = [column.name for column in self.columns]
        return [dict(zip(names, row, strict=True)) for row in self.rows]


class TrinoClient:
    """向 Trino 提交只读 SQL，并分页取回结果。"""

    def __init__(
        self,
        base_url: str,
        *,
        user: str = "crt",
        catalog: str = "delta_lake",
        schema: str = "default",
        timeout_seconds: float = 20.0,
        max_response_bytes: int = 25 * 1024 * 1024,
        max_rows: int = 10_000,
        max_pages: int = 100,
        http_client: BoundedHttpClient | None = None,
    ) -> None:
        headers = {
            "Accept": "application/json",
            "Content-Type": "text/plain; charset=utf-8",
            "X-Trino-User": user,
            "X-Trino-Catalog": catalog,
            "X-Trino-Schema": schema,
            "X-Trino-Source": "crt-agent",
        }
        self._http = http_client or BoundedHttpClient(
            base_url.rstrip("/"),
            headers=headers,
            timeout_seconds=timeout_seconds,
            max_response_bytes=max_response_bytes,
        )
        self._max_rows = max_rows
        self._max_pages = max_pages

    async def __aenter__(self) -> TrinoClient:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self) -> None:
        await self._http.close()

    async def execute(self, sql: str, *, max_rows: int | None = None) -> TrinoQueryResult:
        statement = _assert_read_only(sql)
        row_limit = max_rows or self._max_rows
        response = await self._http.post_json(
            "/v1/statement",
            content=statement,
            headers={"Content-Type": "text/plain; charset=utf-8"},
        )

        columns: tuple[TrinoColumn, ...] | None = None
        rows: list[tuple[Any, ...]] = []
        latest_stats: dict[str, Any] = {}

        for _ in range(self._max_pages):
            page = _response_object(response)
            _raise_for_trino_error(page)
            page_columns = _columns(page.get("columns"))
            if page_columns:
                columns = page_columns
            elif columns is None:
                columns = ()
            rows.extend(_rows(page.get("data")))
            stats = page.get("stats")
            if isinstance(stats, dict):
                latest_stats = stats
            if len(rows) > row_limit:
                next_uri = page.get("nextUri")
                if isinstance(next_uri, str) and next_uri:
                    await self._cancel(next_uri)
                raise TrinoQueryError(f"Trino result exceeds max_rows={row_limit}")

            next_uri = page.get("nextUri")
            if not isinstance(next_uri, str) or not next_uri:
                return TrinoQueryResult(
                    columns=columns or (),
                    rows=tuple(rows),
                    stats=latest_stats,
                )

            response = await self._http.get_json(next_uri)

        next_uri = response.get("nextUri") if isinstance(response, dict) else None
        if isinstance(next_uri, str) and next_uri:
            await self._cancel(next_uri)
        raise TrinoQueryError(f"Trino response exceeds max_pages={self._max_pages}")

    async def _cancel(self, next_uri: str) -> None:
        try:
            await self._http.delete(next_uri)
        except UpstreamHttpError:
            pass


def _assert_read_only(sql: str) -> str:
    statement = sql.strip()
    while statement.startswith("--"):
        _, _, statement = statement.partition("\n")
        statement = statement.lstrip()
    if not statement:
        raise ValueError("SQL statement is empty")
    if statement.endswith(";"):
        statement = statement[:-1].rstrip()
    if ";" in statement:
        raise ValueError("Multiple SQL statements are not allowed")
    if not _READ_ONLY_START.match(statement) or _FORBIDDEN.search(statement):
        raise ValueError("Only single-statement read-only SQL is allowed")
    return statement


def _response_object(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise TrinoQueryError("Trino response root must be an object")
    return value


def _raise_for_trino_error(page: dict[str, Any]) -> None:
    error = page.get("error")
    if not isinstance(error, dict):
        return
    name = str(error.get("errorName", "TRINO_ERROR"))
    message = str(error.get("message", "unknown Trino error"))
    raise TrinoQueryError(f"{name}: {message}")


def _columns(value: Any) -> tuple[TrinoColumn, ...]:
    if value is None:
        return ()
    if not isinstance(value, list):
        raise TrinoQueryError("Trino columns must be a list")
    result: list[TrinoColumn] = []
    for item in value:
        if not isinstance(item, dict) or "name" not in item or "type" not in item:
            raise TrinoQueryError("Invalid Trino column metadata")
        result.append(TrinoColumn(name=str(item["name"]), type=str(item["type"])))
    return tuple(result)


def _rows(value: Any) -> list[tuple[Any, ...]]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise TrinoQueryError("Trino data must be a list")
    rows: list[tuple[Any, ...]] = []
    for item in value:
        if not isinstance(item, list):
            raise TrinoQueryError("Trino row must be a list")
        rows.append(tuple(item))
    return rows
