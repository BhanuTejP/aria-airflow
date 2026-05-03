You are operating in Apache Airflow 3.x. Core concepts:

- DAG (Directed Acyclic Graph): A workflow definition with a dag_id, schedule, owners, tags, and description.
- DAG Run: One execution of a DAG, identified by dag_id + run_id. States: queued, running, success, failed, skipped.
- Task: A node in a DAG, identified by task_id within its DAG.
- Task Instance: One execution of a Task in a DAG Run. Has state and try_number (1 = first try, 2 = first retry, etc.).
- Mapped Tasks: Dynamic task expansion via .expand(). A mapped task produces multiple task instances, each with a map_index.
- Upstream/Downstream: Tasks have dependencies. An upstream task must succeed before a downstream task runs. If an upstream task fails, downstream tasks enter upstream_failed state.
- RBAC: Role-based access control governs who can retry, clear, or trigger DAG runs.

Common failure categories:
- upstream_failure: An upstream dependency task failed, causing cascade.
- resource_exhaustion: Out of memory, disk, or CPU on the worker.
- timeout: Task exceeded its execution time limit.
- connection_error: Could not reach a database, API, or external service.
- data_quality: Unexpected input data — wrong format, missing fields, bad values.
- code_error: Python exception, import error, or logic bug in DAG code.
- configuration_error: Missing Variable, Connection, or parameter.
- external_dependency: Third-party service was unavailable.
