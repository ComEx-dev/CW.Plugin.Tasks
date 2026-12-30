from __future__ import annotations

import re
from typing import Any

from conductor.client.worker.worker_task import worker_task

from comex_worker.plugin_api import PluginError, get_runtime

_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_REQUESTER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,127}$")


def _optional_label(value: Any, pattern: re.Pattern[str], name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise PluginError("INVALID_INPUT", f"{name} has unsupported characters")
    return value


@worker_task(task_definition_name="comex.worker.healthcheck", register_task_def=True)
def worker_healthcheck(request_id: str) -> dict:
    if not isinstance(request_id, str) or not _REQUEST_ID_RE.fullmatch(request_id):
        raise PluginError("INVALID_INPUT", "request_id is invalid")
    runtime = get_runtime()
    return runtime.result.report({"request_id": request_id, **runtime.health.facts()})


@worker_task(task_definition_name="comex.sql.query", register_task_def=True)
async def sql_query(
    request_id: str,
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
    requester: str | None = None,
    resource_id: str = "",
    template_id: str | None = None,
    template_version: int | None = None,
    parameters: dict[str, Any] | None = None,
    sql: str | None = None,
    output_format: str = "json",
    limits: dict[str, Any] | None = None,
) -> dict:
    if not isinstance(request_id, str) or not _REQUEST_ID_RE.fullmatch(request_id):
        raise PluginError("INVALID_INPUT", "request_id has unsupported characters")
    _optional_label(correlation_id, _REQUEST_ID_RE, "correlation_id")
    _optional_label(idempotency_key, _REQUEST_ID_RE, "idempotency_key")
    _optional_label(requester, _REQUESTER_RE, "requester")
    if not isinstance(resource_id, str) or not resource_id:
        raise PluginError("INVALID_INPUT", "resource_id is required")
    if output_format != "json":
        raise PluginError("INVALID_INPUT", "output_format must be json")
    runtime = get_runtime()
    result = await runtime.sql.query(
        resource_id,
        template_id=template_id,
        template_version=template_version,
        parameters=parameters,
        sql=sql,
        limits=limits,
    )
    return runtime.result.report(
        {
            "request_id": request_id,
            "correlation_id": correlation_id or runtime.context.correlation_id,
            "resource_id": result["resource_id"],
            "mode": result["mode"],
            "template_id": result["template_id"],
            "template_version": result["template_version"],
            "procedure": None,
            "columns": result["columns"],
            "rows": result["rows"],
            "row_count": result["row_count"],
            "duration_ms": result["duration_ms"],
        }
    )
