# Contributing

Bug fixes, tests, and docs improvements are welcome.

## Setup

```bash
git clone git@github.com:ofershap/fastapi-resumable-stream.git
cd fastapi-resumable-stream
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Before opening a PR

```bash
ruff check .
pytest
```

Tests run against [`fakeredis`](https://github.com/cunla/fakeredis-py) — no real Redis instance needed.

## Guidelines

- Keep the core (`context.py`, `registry.py`, `stop.py`) free of a hard FastAPI dependency — it should work with any ASGI framework.
- New behavior needs a test in `tests/`.
- Open an issue first for anything beyond a small fix.
