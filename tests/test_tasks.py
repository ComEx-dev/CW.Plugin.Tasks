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
    "task_types": ["comex.worker.healthcheck", "comex.sql.query"],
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


class _Health:
    def facts(self) -> dict[str, Any]:
        return dict(HEALTH_FACTS)


class _Result:
    def report(self, output: dict[str, Any]) -> dict[str, Any]:
        return output


class _Context:
    correlation_id: str | None = "corr-context"


class _Sql:
    def __init__(self, result: dict[str, Any] | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self.result = dict(SQL_RESULT if result is None else result)

    async def query(self, resource_id: str, **kwargs: Any) -> dict[str, Any]:
        self.calls.append({"resource_id": resource_id, **kwargs})
        return dict(self.result)


class _Runtime:
    def __init__(self, sql: _Sql | None = None) -> None:
        self.health = _Health()
        self.result = _Result()
        self.context = _Context()
        self.sql = sql or _Sql()


def test_manifest_declares_healthcheck_and_sql_query() -> None:
    root = Path(__file__).resolve().parents[1]
    manifest = json.loads((root / "plugin.json").read_text(encoding="utf-8"))
    assert manifest["id"] == "cw.plugin.tasks"
    assert manifest["repo"] == "ComEx-dev/CW.Plugin.Tasks"
    assert manifest["task_types"] == ["comex.worker.healthcheck", "comex.sql.query"]
    assert manifest["entry_point"] == "tasks.py"
    assert "resource_id: str" in manifest["inputs"]
    assert "rows: list[list]" in manifest["outputs"]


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
