"""
Sample DAG that intentionally fails on import — demonstrates ARIA's import_error detection.

Ask ARIA: "Are there any DAGs with import errors?"
ARIA will surface this via the import_error table and explain the cause.
"""
from airflow.decorators import dag, task
from datetime import datetime

# Intentional error: this module does not exist
import non_existent_library  # noqa: F401


@dag(start_date=datetime(2024, 1, 1), schedule="@daily", catchup=False)
def broken_import_dag():
    @task
    def fetch_data():
        return {"rows": 100}

    fetch_data()


broken_import_dag()
