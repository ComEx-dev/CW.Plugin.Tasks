# CW.Plugin.Tasks

ComEx-Worker plugin that delivers task types through the documented runtime
API. It owns `comex.worker.healthcheck`, `comex.sql.query`,
`comex.sql.extract` and `comex.sql.procedure`.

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

### `comex.sql.extract`

Preserves the `comex.sql.extract` request contract: the shared request labels
and SQL source fields, plus `output_format` (`jsonl`/`csv`/`parquet`),
`compression`, `destination_id`, `expires_in_seconds`, `watermark` and
`limits`.

Output: the stored artifact manifest (`artifact_id`, `artifact_ref`,
`destination_id`, `format`, `compression`, `row_count`, `size_bytes`, `sha256`,
`schema`, `extracted_at`, `processing_duration_ms`, `expires_at`, `resource_id`,
`request_id`, `template_id`, `template_version`, `procedure`, `mode`,
`watermark`, `source_artifacts`, `operation`, `transform_operations`). The
artifact ID is deterministic from the task type and idempotency key.

### `comex.sql.procedure`

Preserves the `comex.sql.procedure` request contract: shared request labels,
`resource_id`, `procedure`, `arguments`, optional `destination_id`,
`output_format`, `compression`, `expires_in_seconds` and `limits`. Only
procedures listed by the worker's SQL policy run.

Without `destination_id` the output is the inline result (`request_id`,
`correlation_id`, `resource_id`, `mode`, `template_id`, `template_version`,
`procedure`, `columns`, `rows`, `row_count`, `duration_ms`). With a
`destination_id` the output is the stored artifact manifest.

All task types use `runtime.sql` so the worker enforces its SQL policy,
registered template validation, resource authorization, limits, destination
authorization, format/compression validation, artifact cleanup and idempotency.
Policy denials surface as `PluginError` with the worker error code.

All values come from the documented `comex_worker.plugin_api` runtime API; the
plugin imports no private worker modules and never reads worker state directly.

## Local test

```bash
uv sync --extra dev
uv run pytest
```

### `comex.sql.update`, `comex.sql.upsert`, `comex.sql.delete`

These mutation task types use the policy-aware `runtime.sql.mutate` service.
Each request carries the shared labels plus `resource_id`, an allowlisted
`schema.name` `table`, a non-empty `key` object, optional `limits`
(`timeout_seconds`), and `values` for update/upsert (forbidden for delete).
`key` and `values` are column-to-scalar objects with validated identifiers;
all values are bound parameters.

Output: `request_id`, `correlation_id`, `resource_id`, `operation`
(`update`/`upsert`/`delete`), `table`, `affected_rows`, `duration_ms`.

Mutation permissions fail closed before any connector is opened:
`allow_updates`, `allow_upserts` and `allow_deletes` must be enabled in the SQL
policy and the target table must be in `allowed_tables`. Upsert builds a
parameterized T-SQL `MERGE`.

### `comex.sql.healthcheck`

Input: `request_id`, `resource_id`. Output: `request_id`, `resource_id`,
`sql_ok`, `latency_ms`. The worker runs its fixed read-only connectivity probe
against the authorized resource.

### `comex.data.transform`

Preserves the `comex.data.transform` request contract: shared request labels,
`artifact_id`, `operations`, optional `output_format`, `compression`,
`destination_id`, `expires_in_seconds` and `limits`. The worker reads a locally
stored artifact, applies bounded streaming `select`/`rename`/`filter`/`limit`
operations and writes a new artifact with the source artifact's resource scope,
destination authorization, format/compression validation, limits, deterministic
artifact ID and cleanup-on-failure.

Output: the stored artifact manifest with `mode` and `operation` `transform`,
`source_artifacts` and `transform_operations`.

### `comex.data.export`

Preserves the `comex.data.export` request contract: shared request labels,
`artifact_id`, `destination_id`, optional `output_format`, `compression`,
`expires_in_seconds` and `limits`. It re-encodes the locally stored artifact to
an approved destination through `runtime.artifacts.export`.

Output: the stored artifact manifest with `mode` and `operation` `export`,
`source_artifacts` and empty `transform_operations`.
