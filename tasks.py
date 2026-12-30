import re

from conductor.client.worker.worker_task import worker_task

from comex_worker.plugin_api import PluginError, get_runtime

_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


@worker_task(task_definition_name="comex.worker.healthcheck", register_task_def=True)
def worker_healthcheck(request_id: str) -> dict:
    if not isinstance(request_id, str) or not _REQUEST_ID_RE.fullmatch(request_id):
        raise PluginError("INVALID_INPUT", "request_id is invalid")
    runtime = get_runtime()
    return runtime.result.report({"request_id": request_id, **runtime.health.facts()})
