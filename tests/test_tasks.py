from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from comex_worker.plugin_api import PluginError

import tasks

HEALTH_FACTS = {
    "worker_id": "dev-worker-1",
    "host_id": "host-0123456789abcdef",
    "version": "0.5.0",
    "status": "BUSY",
    "task_types": [
        "comex.worker.healthcheck",
        "comex.sql.query",
        "comex.sql.extract",
        "comex.sql.procedure",
        "comex.sql.update",
        "comex.sql.upsert",
        "comex.sql.delete",
        "comex.data.transform",
        "comex.data.export",
        "comex.sql.healthcheck",
    ],
    "concurrency": 1,
    "resources": ["demo-sales"],
    "conductor_connected": True,
}

SQL_RESULT = {
    "resource_id": "demo-sales",
    "mode": "template",
    "template_id": "demo_sales_extract",
    "template_version": 1,
    "columns": [{"name": "sale_id", "type": "int64", "nullable": False}],
    "rows": [[1]],
    "row_count": 1,
    "duration_ms": 1.25,
}

MANIFEST = {
    "artifact_id": "art_0123456789abcdef01234567",
    "artifact_ref": "comex-artifact://local-artifacts/demo-sales/art.x.jsonl.gz",
    "destination_id": "local-artifacts",
    "format": "jsonl",
    "compression": "gzip",
    "row_count": 1,
    "size_bytes": 42,
    "sha256": "a" * 64,
    "schema": {"columns": SQL_RESULT["columns"]},
    "extracted_at": "2026-12-30T00:00:00Z",
    "processing_duration_ms": 1.5,
    "expires_at": "2026-12-31T00:00:00Z",
    "resource_id": "demo-sales",
    "request_id": "req-1",
    "template_id": "demo_sales_extract",
    "template_version": 1,
    "procedure": None,
    "mode": "template",
    "watermark": None,
    "source_artifacts": [],
    "operation": "extract",
    "transform_operations": [],
}

TRANSFORM_MANIFEST = {
    **MANIFEST,
    "mode": "transform",
    "operation": "transform",
    "source_artifacts": ["art_source"],
    "transform_operations": ["select", "limit"],
}

EXPORT_MANIFEST = {
    **MANIFEST,
    "mode": "export",
    "operation": "export",
    "source_artifacts": ["art_source"],
    "transform_operations": [],
}


class _Health:
    def facts(self) -> dict[str, Any]:
        return dict(HEALTH_FACTS)


class _Result:
    def report(self, output: dict[str, Any]) -> dict[str, Any]:
        return output


class _Context:
    correlation_id: str | None = "corr-context"
    idempotency_key: str = "idem-context"

class _Artifacts:
    def __init__(self) -> None:
        self.transform_calls: list[dict[str, Any]] = []
        self.export_calls: list[dict[str, Any]] = []
        self.transform_result = dict(TRANSFORM_MANIFEST)
        self.export_result = dict(EXPORT_MANIFEST)

    async def transform(self, **kwargs: Any) -> dict[str, Any]:
        self.transform_calls.append(kwargs)
        return dict(self.transform_result)

    async def export(self, **kwargs: Any) -> dict[str, Any]:
        self.export_calls.append(kwargs)
        return dict(self.export_result)


class _Sql:
    def __init__(
        self,
        result: dict[str, Any] | None = None,
        *,
        extract: dict[str, Any] | None = None,
        procedure: dict[str, Any] | None = None,
        mutate: dict[str, Any] | None = None,
        healthcheck: dict[str, Any] | None = None,
    ) -> None:
        self.calls: list[dict[str, Any]] = []
        self.result = dict(SQL_RESULT if result is None else result)
        self.extract_result = dict(MANIFEST if extract is None else extract)
        self.procedure_result = dict(SQL_RESULT if procedure is None else procedure)
        self.extract_calls: list[dict[str, Any]] = []
        self.procedure_calls: list[dict[str, Any]] = []
        self.mutate_result = dict(
            {
                "resource_id": "demo-sales",
                "operation": "update",
                "table": "dbo.demo_sales",
                "affected_rows": 1,
                "duration_ms": 0.5,
            }
            if mutate is None
            else mutate
        )
        self.healthcheck_result = dict(
            {"resource_id": "demo-sales", "sql_ok": True, "latency_ms": 1.25}
            if healthcheck is None
            else healthcheck
        )
        self.mutate_calls: list[dict[str, Any]] = []
        self.healthcheck_calls: list[str] = []

    async def query(self, resource_id: str, **kwargs: Any) -> dict[str, Any]:
        self.calls.append({"resource_id": resource_id, **kwargs})
        return dict(self.result)

    async def extract(self, **kwargs: Any) -> dict[str, Any]:
        self.extract_calls.append(kwargs)
        return dict(self.extract_result)

    async def procedure(self, **kwargs: Any) -> dict[str, Any]:
        self.procedure_calls.append(kwargs)
        return dict(self.procedure_result)

    async def mutate(self, **kwargs: Any) -> dict[str, Any]:
        self.mutate_calls.append(kwargs)
        return dict(self.mutate_result)

    async def healthcheck(self, resource_id: str) -> dict[str, Any]:
        self.healthcheck_calls.append(resource_id)
        return dict(self.healthcheck_result)


class _Runtime:
    def __init__(
        self, sql: _Sql | None = None, artifacts: _Artifacts | None = None
    ) -> None:
        self.health = _Health()
        self.result = _Result()
        self.context = _Context()
        self.sql = sql or _Sql()
        self.artifacts = artifacts or _Artifacts()


def test_manifest_declares_healthcheck_and_sql_query() -> None:
    root = Path(__file__).resolve().parents[1]
    manifest = json.loads((root / "plugin.json").read_text(encoding="utf-8"))
    assert manifest["id"] == "cw.plugin.tasks"
    assert manifest["repo"] == "ComEx-dev/CW.Plugin.Tasks"
    assert manifest["task_types"] == [
        "comex.worker.healthcheck",
        "comex.sql.query",
        "comex.sql.extract",
        "comex.sql.procedure",
        "comex.sql.update",
        "comex.sql.upsert",
        "comex.sql.delete",
        "comex.data.transform",
        "comex.data.export",
        "comex.sql.healthcheck",
    ]
    assert manifest["entry_point"] == "tasks.py"
    assert "resource_id: str" in manifest["inputs"]
    assert "destination_id: str | None" in manifest["inputs"]
    assert "artifact_id: str" in manifest["outputs"]
    assert "affected_rows: int" in manifest["outputs"]
    assert "sql_ok: bool" in manifest["outputs"]
    assert "rows: list[list]" in manifest["outputs"]
    schemas = manifest["task_schemas"]
    assert list(schemas) == manifest["task_types"]
    assert all(set(entry) == {"input_keys", "output_keys"} for entry in schemas.values())
    assert schemas["comex.sql.healthcheck"]["input_keys"] == ["request_id", "resource_id"]
    assert schemas["comex.sql.healthcheck"]["output_keys"] == [
        "request_id", "resource_id", "sql_ok", "latency_ms",
    ]
    assert schemas["comex.worker.healthcheck"]["output_keys"] == [
        "request_id", *HEALTH_FACTS,
    ]
    assert schemas["comex.sql.query"]["input_keys"] == [
        "request_id", "correlation_id", "idempotency_key", "requester", "resource_id",
        "template_id", "template_version", "parameters", "sql", "output_format", "limits",
    ]


def test_healthcheck_reports_worker_health_facts(monkeypatch: Any) -> None:
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime())
    assert tasks.worker_healthcheck("req-1") == {
        "request_id": "req-1",
        **HEALTH_FACTS,
    }


def test_healthcheck_rejects_invalid_request_id(monkeypatch: Any) -> None:
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime())
    with pytest.raises(PluginError) as excinfo:
        tasks.worker_healthcheck("")
    assert excinfo.value.code == "INVALID_INPUT"


def test_sql_query_template_preserves_contract_and_forwards_to_runtime(monkeypatch: Any) -> None:
    sql = _Sql()
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime(sql))
    output = asyncio.run(
        tasks.sql_query(
            "req-1",
            resource_id="demo-sales",
            template_id="demo_sales_extract",
            template_version=1,
            parameters={"territory": "north"},
            limits={"max_rows": 10},
        )
    )
    assert sql.calls == [
        {
            "resource_id": "demo-sales",
            "template_id": "demo_sales_extract",
            "template_version": 1,
            "parameters": {"territory": "north"},
            "sql": None,
            "limits": {"max_rows": 10},
        }
    ]
    assert output == {
        "request_id": "req-1",
        "correlation_id": "corr-context",
        "resource_id": "demo-sales",
        "mode": "template",
        "template_id": "demo_sales_extract",
        "template_version": 1,
        "procedure": None,
        "columns": SQL_RESULT["columns"],
        "rows": SQL_RESULT["rows"],
        "row_count": 1,
        "duration_ms": 1.25,
    }


def test_sql_query_restricted_uses_request_correlation_id(monkeypatch: Any) -> None:
    sql = _Sql(
        {
            **SQL_RESULT,
            "mode": "restricted",
            "template_id": None,
            "template_version": None,
        }
    )
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime(sql))
    output = asyncio.run(
        tasks.sql_query(
            "req-2",
            correlation_id="corr-request",
            idempotency_key="idem-2",
            requester="ops/dl",
            resource_id="demo-sales",
            sql="SELECT 1",
        )
    )
    assert sql.calls[0]["sql"] == "SELECT 1"
    assert sql.calls[0]["template_id"] is None
    assert output["correlation_id"] == "corr-request"
    assert output["mode"] == "restricted"
    assert output["procedure"] is None


def test_sql_query_rejects_invalid_labels_and_output_format(monkeypatch: Any) -> None:
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime())
    cases = [
        {"request_id": ""},
        {"request_id": "req-1", "correlation_id": "bad value"},
        {"request_id": "req-1", "idempotency_key": "bad value"},
        {"request_id": "req-1", "requester": "bad value"},
        {"request_id": "req-1", "resource_id": ""},
        {"request_id": "req-1", "resource_id": "demo-sales", "output_format": "csv"},
    ]
    for kwargs in cases:
        with pytest.raises(PluginError) as excinfo:
            asyncio.run(tasks.sql_query(**({"resource_id": "demo-sales", **kwargs})))
        assert excinfo.value.code == "INVALID_INPUT"


def test_sql_query_propagates_runtime_sql_errors(monkeypatch: Any) -> None:
    class _DeniedSql(_Sql):
        async def query(self, resource_id: str, **kwargs: Any) -> dict[str, Any]:
            raise PluginError("E_SQL_POLICY", "SQL is not authorized")

    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime(_DeniedSql()))
    with pytest.raises(PluginError) as excinfo:
        asyncio.run(
            tasks.sql_query("req-1", resource_id="demo-sales", sql="DROP TABLE dbo.x")
        )
    assert excinfo.value.code == "E_SQL_POLICY"


def test_entry_point_imports_only_documented_api() -> None:
    import ast

    root = Path(__file__).resolve().parents[1]
    tree = ast.parse((root / "tasks.py").read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported.add(node.module)
    assert imported == {
        "__future__",
        "re",
        "typing",
        "conductor.client.worker.worker_task",
        "comex_worker.plugin_api",
    }


def test_sql_extract_forwards_contract_and_returns_manifest(monkeypatch: Any) -> None:
    sql = _Sql()
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime(sql))
    output = asyncio.run(
        tasks.sql_extract(
            "req-1",
            idempotency_key="idem-1",
            requester="ops/dl",
            resource_id="demo-sales",
            template_id="demo_sales_extract",
            template_version=1,
            parameters={"territory": None},
            output_format="jsonl",
            compression="gzip",
            destination_id="local-artifacts",
            expires_in_seconds=3600,
            watermark={"since": "2026-01-01T00:00:00Z"},
            limits={"max_rows": 20},
        )
    )
    assert sql.extract_calls == [
        {
            "task_type": "comex.sql.extract",
            "idempotency_key": "idem-context",
            "request_id": "req-1",
            "resource_id": "demo-sales",
            "destination_id": "local-artifacts",
            "template_id": "demo_sales_extract",
            "template_version": 1,
            "parameters": {"territory": None},
            "sql": None,
            "output_format": "jsonl",
            "compression": "gzip",
            "expires_in_seconds": 3600,
            "watermark": {"since": "2026-01-01T00:00:00Z"},
            "limits": {"max_rows": 20},
        }
    ]
    assert output == MANIFEST


def test_sql_procedure_inline_forwards_and_adds_context(monkeypatch: Any) -> None:
    inline = {
        **SQL_RESULT,
        "mode": "procedure",
        "template_id": None,
        "template_version": None,
        "procedure": "dbo.demo_proc",
    }
    sql = _Sql(procedure=inline)
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime(sql))
    output = asyncio.run(
        tasks.sql_procedure(
            "req-2",
            correlation_id="corr-req",
            resource_id="demo-sales",
            procedure="dbo.demo_proc",
            arguments={"id": 1},
        )
    )
    assert sql.procedure_calls == [
        {
            "task_type": "comex.sql.procedure",
            "idempotency_key": "idem-context",
            "request_id": "req-2",
            "resource_id": "demo-sales",
            "procedure": "dbo.demo_proc",
            "arguments": {"id": 1},
            "destination_id": None,
            "output_format": "json",
            "compression": "none",
            "expires_in_seconds": None,
            "limits": None,
        }
    ]
    assert output == {
        "request_id": "req-2",
        "correlation_id": "corr-req",
        "resource_id": "demo-sales",
        "mode": "procedure",
        "template_id": None,
        "template_version": None,
        "procedure": "dbo.demo_proc",
        "columns": SQL_RESULT["columns"],
        "rows": SQL_RESULT["rows"],
        "row_count": 1,
        "duration_ms": 1.25,
    }


def test_sql_procedure_artifact_returns_manifest(monkeypatch: Any) -> None:
    manifest = {
        **MANIFEST,
        "mode": "procedure",
        "template_id": None,
        "template_version": None,
        "procedure": "dbo.demo_proc",
    }
    sql = _Sql(procedure=manifest)
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime(sql))
    output = asyncio.run(
        tasks.sql_procedure(
            "req-3",
            resource_id="demo-sales",
            procedure="dbo.demo_proc",
            destination_id="local-artifacts",
            output_format="jsonl",
            compression="gzip",
            expires_in_seconds=3600,
            limits={"max_rows": 20},
        )
    )
    assert sql.procedure_calls[0]["destination_id"] == "local-artifacts"
    assert sql.procedure_calls[0]["output_format"] == "jsonl"
    assert output == manifest


def test_sql_extract_and_procedure_validate_labels(monkeypatch: Any) -> None:
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime())
    cases = [
        lambda: tasks.sql_extract("", resource_id="demo-sales", destination_id="local-artifacts"),
        lambda: tasks.sql_extract("req-1", resource_id="", destination_id="local-artifacts"),
        lambda: tasks.sql_extract(
            "req-1", correlation_id="bad value", resource_id="demo-sales",
            destination_id="local-artifacts",
        ),
        lambda: tasks.sql_procedure("", resource_id="demo-sales", procedure="dbo.demo_proc"),
        lambda: tasks.sql_procedure("req-1", resource_id="", procedure="dbo.demo_proc"),
        lambda: tasks.sql_procedure(
            "req-1", requester="bad value", resource_id="demo-sales", procedure="dbo.demo_proc"
        ),
    ]
    for call in cases:
        with pytest.raises(PluginError) as excinfo:
            asyncio.run(call())
        assert excinfo.value.code == "INVALID_INPUT"


def test_sql_mutations_forward_contract_and_report_operation(monkeypatch: Any) -> None:
    sql = _Sql()
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime(sql))
    output = asyncio.run(
        tasks.sql_update(
            "req-1",
            correlation_id="corr-req",
            idempotency_key="idem-1",
            requester="ops/dl",
            resource_id="demo-sales",
            table="dbo.demo_sales",
            key={"sale_id": 7},
            values={"territory": "north"},
            limits={"timeout_seconds": 30},
        )
    )
    assert sql.mutate_calls == [
        {
            "operation": "update",
            "resource_id": "demo-sales",
            "table": "dbo.demo_sales",
            "key": {"sale_id": 7},
            "values": {"territory": "north"},
            "limits": {"timeout_seconds": 30},
        }
    ]
    assert output == {
        "request_id": "req-1",
        "correlation_id": "corr-req",
        "resource_id": "demo-sales",
        "operation": "update",
        "table": "dbo.demo_sales",
        "affected_rows": 1,
        "duration_ms": 0.5,
    }
    sql.mutate_result = {
        **sql.mutate_result,
        "operation": "upsert",
    }
    upsert = asyncio.run(
        tasks.sql_upsert(
            "req-2",
            resource_id="demo-sales",
            table="dbo.demo_sales",
            key={"sale_id": 7},
            values={"territory": "north"},
        )
    )
    assert sql.mutate_calls[-1]["operation"] == "upsert"
    assert upsert["operation"] == "upsert"
    assert upsert["correlation_id"] == "corr-context"
    sql.mutate_result = {
        **sql.mutate_result,
        "operation": "delete",
    }
    deleted = asyncio.run(
        tasks.sql_delete(
            "req-3",
            resource_id="demo-sales",
            table="dbo.demo_sales",
            key={"sale_id": 7},
        )
    )
    assert sql.mutate_calls[-1] == {
        "operation": "delete",
        "resource_id": "demo-sales",
        "table": "dbo.demo_sales",
        "key": {"sale_id": 7},
        "values": None,
        "limits": None,
    }
    assert deleted["operation"] == "delete"


def test_sql_healthcheck_reports_probe_result(monkeypatch: Any) -> None:
    sql = _Sql()
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime(sql))
    assert asyncio.run(tasks.sql_healthcheck("req-1", resource_id="demo-sales")) == {
        "request_id": "req-1",
        "resource_id": "demo-sales",
        "sql_ok": True,
        "latency_ms": 1.25,
    }
    assert sql.healthcheck_calls == ["demo-sales"]


def test_mutation_and_healthcheck_validation_and_error_propagation(
    monkeypatch: Any,
) -> None:
    sql = _Sql()
    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime(sql))
    cases = [
        lambda: tasks.sql_update("", resource_id="demo-sales", table="dbo.demo_sales"),
        lambda: tasks.sql_update("bad id", resource_id="demo-sales", table="dbo.demo_sales"),
        lambda: tasks.sql_update("req-1", resource_id="", table="dbo.demo_sales"),
        lambda: tasks.sql_update("req-1", resource_id="BAD", table="dbo.demo_sales"),
    ]
    for call in cases:
        with pytest.raises(PluginError) as excinfo:
            asyncio.run(call())
        assert excinfo.value.code == "INVALID_INPUT"
    with pytest.raises(PluginError) as excinfo:
        asyncio.run(tasks.sql_delete("", resource_id="demo-sales", table="dbo.demo_sales"))
    assert excinfo.value.code == "INVALID_INPUT"
    with pytest.raises(PluginError) as excinfo:
        asyncio.run(tasks.sql_healthcheck("", resource_id="demo-sales"))
    assert excinfo.value.code == "INVALID_INPUT"
    with pytest.raises(PluginError) as excinfo:
        asyncio.run(tasks.sql_healthcheck("req-1", resource_id="BAD"))
    assert excinfo.value.code == "INVALID_INPUT"

    class _DeniedSql(_Sql):
        async def mutate(self, **kwargs: Any) -> dict[str, Any]:
            raise PluginError("E_SQL_POLICY", "SQL update is disabled")

        async def healthcheck(self, resource_id: str) -> dict[str, Any]:
            raise PluginError("E_AUTHORIZATION", "Resource is not authorized")

    monkeypatch.setattr(tasks, "get_runtime", lambda: _Runtime(_DeniedSql()))
    with pytest.raises(PluginError) as excinfo:
        asyncio.run(
            tasks.sql_update(
                "req-1",
                resource_id="demo-sales",
                table="dbo.demo_sales",
                key={"sale_id": 1},
                values={"territory": "north"},
            )
        )
    assert excinfo.value.code == "E_SQL_POLICY"
    with pytest.raises(PluginError) as excinfo:
        asyncio.run(tasks.sql_healthcheck("req-1", resource_id="demo-sales"))
    assert excinfo.value.code == "E_AUTHORIZATION"


def test_data_transform_and_export_forward_contract(monkeypatch: Any) -> None:
    runtime = _Runtime()
    monkeypatch.setattr(tasks, "get_runtime", lambda: runtime)
    output = asyncio.run(
        tasks.data_transform(
            "req-1",
            correlation_id="corr-1",
            idempotency_key="idem-1",
            requester="ops/dl",
            artifact_id="art_source",
            operations=[{"op": "limit", "count": 2}],
            output_format="jsonl",
            compression="gzip",
            destination_id="local-artifacts",
            expires_in_seconds=3600,
            limits={"max_rows": 10},
        )
    )
    assert runtime.artifacts.transform_calls == [
        {
            "task_type": "comex.data.transform",
            "idempotency_key": "idem-context",
            "request_id": "req-1",
            "artifact_id": "art_source",
            "operations": [{"op": "limit", "count": 2}],
            "output_format": "jsonl",
            "compression": "gzip",
            "destination_id": "local-artifacts",
            "expires_in_seconds": 3600,
            "limits": {"max_rows": 10},
        }
    ]
    assert output == TRANSFORM_MANIFEST
    exported = asyncio.run(
        tasks.data_export(
            "req-2",
            artifact_id="art_source",
            destination_id="local-artifacts",
            output_format="csv",
        )
    )
    assert runtime.artifacts.export_calls == [
        {
            "task_type": "comex.data.export",
            "idempotency_key": "idem-context",
            "request_id": "req-2",
            "artifact_id": "art_source",
            "destination_id": "local-artifacts",
            "output_format": "csv",
            "compression": None,
            "expires_in_seconds": None,
            "limits": None,
        }
    ]
    assert exported == EXPORT_MANIFEST


def test_data_transform_and_export_validate_required_fields(monkeypatch: Any) -> None:
    runtime = _Runtime()
    monkeypatch.setattr(tasks, "get_runtime", lambda: runtime)
    cases = [
        lambda: tasks.data_transform("", artifact_id="art_source", operations=[]),
        lambda: tasks.data_transform("bad id", artifact_id="art_source", operations=[]),
        lambda: tasks.data_transform("req-1", artifact_id="", operations=[]),
        lambda: tasks.data_export("", artifact_id="art_source", destination_id="local-artifacts"),
        lambda: tasks.data_export("req-1", artifact_id="", destination_id="local-artifacts"),
        lambda: tasks.data_export("req-1", artifact_id="art_source", destination_id=""),
    ]
    for call in cases:
        with pytest.raises(PluginError) as excinfo:
            asyncio.run(call())
        assert excinfo.value.code == "INVALID_INPUT"

    class _DeniedArtifacts(_Artifacts):
        async def transform(self, **kwargs: Any) -> dict[str, Any]:
            raise PluginError("E_DATA_PROCESSING", "Selected column is missing")

        async def export(self, **kwargs: Any) -> dict[str, Any]:
            raise PluginError("E_AUTHORIZATION", "Storage destination is not authorized")

    monkeypatch.setattr(
        tasks, "get_runtime", lambda: _Runtime(artifacts=_DeniedArtifacts())
    )
    with pytest.raises(PluginError) as excinfo:
        asyncio.run(
            tasks.data_transform(
                "req-1",
                artifact_id="art_source",
                operations=[{"op": "select", "columns": ["missing"]}],
            )
        )
    assert excinfo.value.code == "E_DATA_PROCESSING"
    with pytest.raises(PluginError) as excinfo:
        asyncio.run(
            tasks.data_export("req-1", artifact_id="art_source", destination_id="local-artifacts")
        )
    assert excinfo.value.code == "E_AUTHORIZATION"
