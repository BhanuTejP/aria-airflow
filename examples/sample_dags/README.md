# Sample DAGs

These DAGs demonstrate ARIA's ability to detect and explain common Airflow problems.

| File | What it demonstrates |
|---|---|
| `broken_import_dag.py` | Import error detection — ARIA surfaces this from the `import_error` table |

## How to use

1. Copy a sample DAG to your Airflow `dags/` folder
2. Open ARIA and ask a natural language question about the problem

### Example prompts for `broken_import_dag.py`

> "Are there any DAGs with import errors?"

> "Why is broken_import_dag not showing up?"

> "Show me all DAG parse errors"

ARIA will query the `import_error` table and explain the error in plain English.
