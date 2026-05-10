# Contributing to ARIA

Thank you for your interest in contributing! ARIA is an open-source project and welcomes contributions of all kinds — bug reports, feature requests, documentation improvements, and code.

## Getting Started

### Prerequisites

- Python 3.11+
- Node.js 20+
- Git

### Local Development Setup

```bash
git clone https://github.com/BhanuTejP/aria-airflow.git
cd aria-airflow

# Backend
cp .env.example .env
# Edit .env — set AIRFLOW_ADAPTER=mock for local dev without Airflow
pip install -e ".[dev]"
uvicorn assistant_plugin.app:create_app --factory --port 8081 --reload

# Frontend (separate terminal)
cd frontend
npm install
npm run dev
```

The API will be at `http://localhost:8081` and the dev UI at `http://localhost:5173`.

## How to Contribute

### Reporting Bugs

Open an issue using the **Bug Report** template. Include:
- Your Python/Airflow version
- The `AIRFLOW_ADAPTER` you're using
- Steps to reproduce
- Expected vs actual behavior

### Suggesting Features

Open an issue using the **Feature Request** template. Check existing issues first to avoid duplicates.

### Submitting Pull Requests

1. Fork the repo and create a branch from `main`
2. Name your branch: `feat/short-description` or `fix/short-description`
3. Write tests for any new behaviour
4. Ensure all checks pass:
   ```bash
   ruff check backend/
   mypy backend/
   pytest
   ```
5. Open a PR against `main` with a clear description of what and why

### Code Style

- Python: `ruff` for linting, `mypy` for type checking (config in `pyproject.toml`)
- TypeScript: standard Vite/React conventions
- Keep functions small and focused
- No comments explaining *what* the code does — only *why* when non-obvious

## Project Structure

```
backend/assistant_plugin/
├── adapters/        # Airflow data source abstraction (mock, ORM, REST)
├── api/v1/          # FastAPI route handlers
├── orchestration/   # Intent router + 7 workflow implementations
├── security/        # RBAC, secrets redaction
├── services/        # Business logic, LLM client, log analysis
├── storage/         # Session store (memory/Redis), audit log
└── utils/           # Text utilities, token counting, log parsing
```

## Commit Messages

Use [Conventional Commits](https://www.conventionalcommits.org/):

```
feat: add support for DAG code analysis
fix: handle missing dag_run rows in run investigation
docs: update quick start instructions
chore: bump openai to 1.51.0
```

## Questions?

Open a **Question** issue — we're happy to help.
