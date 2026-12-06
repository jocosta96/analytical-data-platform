# AGENTS.md

## Project Overview
- **Name:** `analytical-data-platform`
- **Purpose:** Analytical data pipelines, lineage tracking, and semantic/vector search workflows.
- **Stack:** Python 3.11, Apache Airflow 3.4+, OpenLineage, `sentence-transformers`, `uv`, Docker.

## Development & Tooling Commands
Always use `uv` for dependency management and running commands:
- **Sync dependencies:** `uv sync`
- **Add runtime dependency:** `uv add <package>`
- **Add dev dependency:** `uv add --dev <package>`
- **Run tests:** `uv run pytest`
- **Lint & format check:** `uv run ruff check . && uv run ruff format --check .`
- **Auto-fix lint & format:** `uv run ruff check --fix . && uv run ruff format .`

## Core Engineering Standards
- **Idempotency & Determinism:** All pipeline tasks and backfills must be safe to re-run for the same execution date without duplicating records or corrupting state.
- **Data Quality & Lineage:** Validate schemas and critical invariants before downstream writes; preserve OpenLineage metadata across task boundaries.
- **Type Hints & Simplicity:** Use explicit Python 3.11+ type annotations (`list[str]`, `dict[str, Any]`) on public functions and avoid premature abstractions.
- **Testing:** Every new pipeline transformation, filtering rule, or search utility must include unit tests in `tests/` covering edge cases and empty inputs.

## Repository Conventions
- Keep `AGENTS.md` concise and limited to universal project facts.
- Place file-specific or domain-specific coding guardrails in `.cursor/rules/*.mdc` using targeted `globs`.
- Place multi-step workflows and playbooks in `.cursor/skills/<skill-name>/SKILL.md`.
- Invoke `/devils-advocate` before major architectural changes and `/continuous-improvement` after resolving tricky bugs or correcting agent behavior.
