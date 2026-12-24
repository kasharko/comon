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

## Development

```sh
uv run --locked ruff format --check .
uv run --locked ruff check .
uv run --locked mypy src
uv run --locked pytest -m "not live and not browser"
uv build --wheel --out-dir build-codex
```

The wheel has no third-party runtime dependencies. After installation,
run `comon --help` or `comon demo`.
