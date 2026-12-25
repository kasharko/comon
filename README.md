# CoMon

CoMon is a home network diagnostics project. The current demo simulates
one operation with a fake clock. It sends no network traffic and saves
no recordings.

## Run the demo

Use [uv](https://docs.astral.sh/uv/) with Python 3.12 or 3.13.
To keep the virtual environment outside the checkout, set
`UV_PROJECT_ENVIRONMENT` to a dedicated absolute path before running uv.

```sh
uv sync --locked --group dev --python 3.13
uv run --locked python -m comon demo
```

```text
Synthetic demo (offline)
Connection time = 10 ms
Total time = 30 ms
```

## Observation model

Each attempt produces one immutable observation identified by its session
UUID and sequence number (starting at 1). It records the probe ID, outcome,
last confirmed stage and one value per registered metric, including units.
Missing values use `None`. A measured zero stays zero.

Session metadata includes the device UUID, synthetic flag, schema and app
versions, and a SHA-256 hash of compact UTF-8 JSON with sorted object keys.
Array order matters. `installation_id(state_dir)` creates or reads a random
UUID in a private state directory. The demo uses a disposable ID in memory.

Observations carry OS, preset and probe versions, target and connection
details, and the last confirmed stage. The experiment arm records the plan.
Actual reuse is tracked separately and can be unknown. A retry links to
the preceding failure by sequence number and keeps its own metrics.

Scheduled, start and finish timestamps use UTC. Duration and lateness use
local monotonic milliseconds. The demo clock pauses during simulated sleep.
A discrepancy greater than 250 ms after accounting for reported sleep
flags a possible clock jump. Synchronization defaults to unknown. Idle time
is unknown across sleep or without a previous finish for the target and
family. Skipped work has no start or measured duration.

## Portable observations

`comon.interchange.encode_observation` returns a single JSON string.
`decode_observation` validates it with Pydantic and restores the immutable
observation. Schema `1.0` uses UTC timestamps ending in `Z`, explicit
`null` for missing values and a 64 KiB limit per UTF-8 record. Unknown
versions are rejected. See the [synthetic example](tests/fixtures/observation-v1.json).

## Development

```sh
uv run --locked ruff format --check .
uv run --locked ruff check .
uv run --locked mypy src
uv run --locked pytest -m "not live and not browser"
uv build --wheel --out-dir build-codex
```

The wheel requires Pydantic 2.12 or later within major version 2. After installation, run `comon --help` or `comon demo`.
