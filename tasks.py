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

def _validate_request_labels(
    request_id: Any, correlation_id: Any, idempotency_key: Any, requester: Any
) -> None:
    if not isinstance(request_id, str) or not _REQUEST_ID_RE.fullmatch(request_id):
        raise PluginError("INVALID_INPUT", "request_id has unsupported characters")
    _optional_label(correlation_id, _REQUEST_ID_RE, "correlation_id")
    _optional_label(idempotency_key, _REQUEST_ID_RE, "idempotency_key")
    _optional_label(requester, _REQUESTER_RE, "requester")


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
    _validate_request_labels(request_id, correlation_id, idempotency_key, requester)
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

@worker_task(task_definition_name="comex.sql.extract", register_task_def=True)
async def sql_extract(
    request_id: str,
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
    requester: str | None = None,
    resource_id: str = "",
    template_id: str | None = None,
    template_version: int | None = None,
    parameters: dict[str, Any] | None = None,
    sql: str | None = None,
    output_format: str = "parquet",
    compression: str = "none",
    destination_id: str = "",
    expires_in_seconds: int | None = None,
    watermark: dict[str, Any] | None = None,
    limits: dict[str, Any] | None = None,
) -> dict:
    _validate_request_labels(request_id, correlation_id, idempotency_key, requester)
    if not isinstance(resource_id, str) or not resource_id:
        raise PluginError("INVALID_INPUT", "resource_id is required")
    runtime = get_runtime()
    manifest = await runtime.sql.extract(
        task_type="comex.sql.extract",
        idempotency_key=runtime.context.idempotency_key,
        request_id=request_id,
        resource_id=resource_id,
        destination_id=destination_id,
        template_id=template_id,
        template_version=template_version,
        parameters=parameters,
        sql=sql,
        output_format=output_format,
        compression=compression,
        expires_in_seconds=expires_in_seconds,
        watermark=watermark,
        limits=limits,
    )
    return runtime.result.report(manifest)

@worker_task(task_definition_name="comex.sql.procedure", register_task_def=True)
async def sql_procedure(
    request_id: str,
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
    requester: str | None = None,
    resource_id: str = "",
    procedure: str = "",
    arguments: dict[str, Any] | None = None,
    destination_id: str | None = None,
    output_format: str = "json",
    compression: str = "none",
    expires_in_seconds: int | None = None,
    limits: dict[str, Any] | None = None,
) -> dict:
    _validate_request_labels(request_id, correlation_id, idempotency_key, requester)
    if not isinstance(resource_id, str) or not resource_id:
        raise PluginError("INVALID_INPUT", "resource_id is required")
    runtime = get_runtime()
    result = await runtime.sql.procedure(
        task_type="comex.sql.procedure",
        idempotency_key=runtime.context.idempotency_key,
        request_id=request_id,
        resource_id=resource_id,
        procedure=procedure,
        arguments=arguments,
        destination_id=destination_id,
        output_format=output_format,
        compression=compression,
        expires_in_seconds=expires_in_seconds,
        limits=limits,
    )
    if destination_id is not None:
        return runtime.result.report(result)
    return runtime.result.report(
        {
            "request_id": request_id,
            "correlation_id": correlation_id or runtime.context.correlation_id,
            "resource_id": result["resource_id"],
            "mode": "procedure",
            "template_id": None,
            "template_version": None,
            "procedure": result["procedure"],
            "columns": result["columns"],
            "rows": result["rows"],
            "row_count": result["row_count"],
            "duration_ms": result["duration_ms"],
        }
    )

_RESOURCE_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,63}$")

def _required_resource_id(value: Any) -> str:
    if not isinstance(value, str) or not value:
        raise PluginError("INVALID_INPUT", "resource_id is required")
    if not _RESOURCE_ID_RE.fullmatch(value):
        raise PluginError("INVALID_INPUT", "resource_id is invalid")
    return value

async def _mutate(
    operation: str,
    request_id: str,
    correlation_id: str | None,
    idempotency_key: str | None,
    requester: str | None,
    resource_id: str,
    table: str,
    key: Any,
    values: Any,
    limits: Any,
) -> dict:
    _validate_request_labels(request_id, correlation_id, idempotency_key, requester)
    _required_resource_id(resource_id)
    runtime = get_runtime()
    result = await runtime.sql.mutate(
        operation=operation,
        resource_id=resource_id,
        table=table,
        key=key,
        values=values,
        limits=limits,
    )
    return runtime.result.report(
        {
            "request_id": request_id,
            "correlation_id": correlation_id or runtime.context.correlation_id,
            "resource_id": result["resource_id"],
            "operation": result["operation"],
            "table": result["table"],
            "affected_rows": result["affected_rows"],
            "duration_ms": result["duration_ms"],
        }
    )

@worker_task(task_definition_name="comex.sql.update", register_task_def=True)
async def sql_update(
    request_id: str,
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
    requester: str | None = None,
    resource_id: str = "",
    table: str = "",
    key: dict[str, Any] | None = None,
    values: dict[str, Any] | None = None,
    limits: dict[str, Any] | None = None,
) -> dict:
    return await _mutate(
        "update", request_id, correlation_id, idempotency_key, requester, resource_id, table, key, values, limits
    )

@worker_task(task_definition_name="comex.sql.upsert", register_task_def=True)
async def sql_upsert(
    request_id: str,
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
    requester: str | None = None,
    resource_id: str = "",
    table: str = "",
    key: dict[str, Any] | None = None,
    values: dict[str, Any] | None = None,
    limits: dict[str, Any] | None = None,
) -> dict:
    return await _mutate(
        "upsert", request_id, correlation_id, idempotency_key, requester, resource_id, table, key, values, limits
    )

@worker_task(task_definition_name="comex.sql.delete", register_task_def=True)
async def sql_delete(
    request_id: str,
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
    requester: str | None = None,
    resource_id: str = "",
    table: str = "",
    key: dict[str, Any] | None = None,
    limits: dict[str, Any] | None = None,
) -> dict:
    return await _mutate(
        "delete", request_id, correlation_id, idempotency_key, requester, resource_id, table, key, None, limits
    )

@worker_task(task_definition_name="comex.sql.healthcheck", register_task_def=True)
async def sql_healthcheck(request_id: str, resource_id: str = "") -> dict:
    if not isinstance(request_id, str) or not _REQUEST_ID_RE.fullmatch(request_id):
        raise PluginError("INVALID_INPUT", "request_id has unsupported characters")
    _required_resource_id(resource_id)
    runtime = get_runtime()
    result = await runtime.sql.healthcheck(resource_id)
    return runtime.result.report(
        {
            "request_id": request_id,
            "resource_id": result["resource_id"],
            "sql_ok": result["sql_ok"],
            "latency_ms": result["latency_ms"],
        }
    )

@worker_task(task_definition_name="comex.data.transform", register_task_def=True)
async def data_transform(
    request_id: str,
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
    requester: str | None = None,
    artifact_id: str = "",
    operations: object = None,
    output_format: str | None = None,
    compression: str | None = None,
    destination_id: str | None = None,
    expires_in_seconds: int | None = None,
    limits: dict[str, Any] | None = None,
) -> dict:
    _validate_request_labels(request_id, correlation_id, idempotency_key, requester)
    if not isinstance(artifact_id, str) or not artifact_id:
        raise PluginError("INVALID_INPUT", "artifact_id is required")
    runtime = get_runtime()
    manifest = await runtime.artifacts.transform(
        task_type="comex.data.transform",
        idempotency_key=runtime.context.idempotency_key,
        request_id=request_id,
        artifact_id=artifact_id,
        operations=operations,
        output_format=output_format,
        compression=compression,
        destination_id=destination_id,
        expires_in_seconds=expires_in_seconds,
        limits=limits,
    )
    return runtime.result.report(manifest)

@worker_task(task_definition_name="comex.data.export", register_task_def=True)
async def data_export(
    request_id: str,
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
    requester: str | None = None,
    artifact_id: str = "",
    destination_id: str = "",
    output_format: str | None = None,
    compression: str | None = None,
    expires_in_seconds: int | None = None,
    limits: dict[str, Any] | None = None,
) -> dict:
    _validate_request_labels(request_id, correlation_id, idempotency_key, requester)
    if not isinstance(artifact_id, str) or not artifact_id:
        raise PluginError("INVALID_INPUT", "artifact_id is required")
    if not isinstance(destination_id, str) or not destination_id:
        raise PluginError("INVALID_INPUT", "destination_id is required")
    runtime = get_runtime()
    manifest = await runtime.artifacts.export(
        task_type="comex.data.export",
        idempotency_key=runtime.context.idempotency_key,
        request_id=request_id,
        artifact_id=artifact_id,
        destination_id=destination_id,
        output_format=output_format,
        compression=compression,
        expires_in_seconds=expires_in_seconds,
        limits=limits,
    )
    return runtime.result.report(manifest)
