# CW.Plugin.Tasks

ComEx-Worker plugin that delivers task types through the documented runtime
API. It owns `comex.worker.healthcheck`, which reports bounded, secret-free
worker health facts, and `comex.sql.query`, which runs bounded inline read
queries through the worker's policy-aware SQL service.

## Install

```bash
comex-worker plugin install cw.plugin.tasks
```

`task_types` in `plugin.json` is the single source of truth for ownership and
worker assignment; install adds every declared type to the selected worker.

## Task inputs and outputs

### `comex.worker.healthcheck`

- Input: `request_id: str`, matching `^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`.
- Output: `request_id` plus `runtime.health.facts()` — `worker_id`, `host_id`,
  `version`, `status`, `task_types`, `concurrency`, `resources`,
  `conductor_connected`.

### `comex.sql.query`

Preserves the `comex.sql.query` request contract: `request_id`, optional
`correlation_id`, `idempotency_key`, `requester`, then `resource_id` and exactly
one of `template_id`/`sql`, with `template_version`, `parameters`,
`output_format` (`json`), and `limits`.

Output: `request_id`, `correlation_id`, `resource_id`, `mode` (`template` or
`restricted`), `template_id`, `template_version`, `procedure` (always null),
`columns`, `rows`, `row_count`, `duration_ms`.

The plugin forwards the query to `runtime.sql.query`, so the worker enforces its
SQL policy, registered template validation, resource authorization, worker
limits and inline result rules. Policy denials surface as `PluginError` with the
worker error code (`E_SQL_POLICY`, `E_AUTHORIZATION`, `E_VALIDATION`,
`E_RESOURCE_LIMIT`, and so on).

All values come from the documented `comex_worker.plugin_api` runtime API; the
plugin imports no private worker modules and never reads worker state directly.

## Local test

```bash
uv sync --extra dev
uv run pytest
```
