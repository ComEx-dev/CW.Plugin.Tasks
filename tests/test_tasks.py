from __future__ import annotations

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
    "task_types": ["comex.worker.healthcheck"],
    "concurrency": 1,
    "resources": ["demo-sales"],
    "conductor_connected": True,
}


class _Health:
    def facts(self) -> dict[str, Any]:
        return dict(HEALTH_FACTS)


class _Result:
    def report(self, output: dict[str, Any]) -> dict[str, Any]:
        return output


class _Runtime:
    health = _Health()
    result = _Result()


def test_manifest_declares_healthcheck() -> None:
    root = Path(__file__).resolve().parents[1]
    manifest = json.loads((root / "plugin.json").read_text(encoding="utf-8"))
    assert manifest["id"] == "cw.plugin.tasks"
    assert manifest["repo"] == "ComEx-dev/CW.Plugin.Tasks"
    assert manifest["task_types"] == ["comex.worker.healthcheck"]
    assert manifest["entry_point"] == "tasks.py"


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
        "re",
        "conductor.client.worker.worker_task",
        "comex_worker.plugin_api",
    }
