# CW.Plugin.Tasks

ComEx-Worker plugin that delivers task types through the documented runtime
API. It owns `comex.worker.healthcheck`, which reports bounded, secret-free
worker health facts.

## Install

```bash
comex-worker plugin install cw.plugin.tasks
```

`task_types` in `plugin.json` is the single source of truth for ownership and
worker assignment; install adds every declared type to the selected worker.

## Task input

- `request_id: str` — validated identifier, matching `^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`.

## Output

`request_id` plus `runtime.health.facts()`:

- `worker_id`, `host_id`, `version`, `status`, `task_types`, `concurrency`,
  `resources`, `conductor_connected`.

All values come from the documented `comex_worker.plugin_api` runtime API; the
plugin imports no private worker modules and never reads worker state directly.

## Local test

```bash
uv sync --extra dev
uv run pytest
```
