# Repository Guide

## General


## Workflow & Dependencies
- Always run Python, scripts, and tools via `uv run` (for example, `uv run pytest`). Do not run bare `python` or `pip`.
- Manage dependencies with `uv add` and `uv remove`.
- Never edit `uv.lock` manually; let `uv` update it.
- Ask before adding new production dependencies.

## Quality Checks
- Run tests: `uv run pytest`
- Run linter: `uv run ruff check .` and `uv run pyright`
- Check formatting: `uv run ruff format --check .`

## Project Structure & Safety
- Application code is in `src/`; tests are in `tests/`.
- Never read, print, or commit secrets or `.env` files.
