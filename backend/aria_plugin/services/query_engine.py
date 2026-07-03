from __future__ import annotations

import logging
import re
from datetime import datetime, timezone
from typing import Any

log = logging.getLogger("assistant.query_engine")

# Semantic hints overlaid on introspected columns so the LLM understands them.
_COLUMN_HINTS: dict[str, dict[str, str]] = {
    "dag_run": {
        "dag_id": "DAG identifier",
        "run_id": "unique run identifier",
        "state": "queued | running | success | failed",
        "start_date": "when the run started (UTC)",
        "end_date": "when the run finished (UTC), NULL if still running",
        "logical_date": "scheduled execution date",
        "queued_at": "when the run was queued",
        "run_type": "scheduled | manual | backfill | asset_triggered",
        "triggered_by": "what triggered this run",
        "run_after": "earliest time the run could start",
    },
    "task_instance": {
        "state": "queued | running | success | failed | upstream_failed | skipped",
        "duration": "execution duration in seconds (prefer this over computing from start/end)",
        "try_number": "retry attempt number (starts at 1)",
        "map_index": "-1 for non-mapped tasks",
        "operator": "operator class name",
        "queued_dttm": "when task entered the queue",
        "scheduled_dttm": "when task was scheduled",
    },
    "dag": {
        "is_paused": "1=paused, 0=active",
        "is_stale": "1=no longer present in DAG files",
        "owners": "comma-separated owner names",
        "timetable_summary": "schedule expression e.g. @daily, 0 * * * * — use this for 'schedule interval' questions, NOT schedule_interval",
        "timetable_description": "human-readable schedule e.g. 'At midnight'",
        "next_dagrun": "next scheduled run time (UTC)",
        "has_import_errors": "1 if the DAG file has parse errors",
    },
}

_COLUMN_HINTS.update({
    "dag_tag": {
        "name": "tag name (e.g. 'production', 'etl', 'team-data')",
        "dag_id": "DAG this tag belongs to",
    },
    "slot_pool": {
        "pool": "pool name",
        "slots": "total slot capacity",
        "description": "pool description",
        "include_deferred": "whether deferred tasks count against this pool",
    },
    "import_error": {
        "filename": "DAG file path that failed to parse",
        "stacktrace": "full Python traceback from the parse error",
        "timestamp": "when the error was recorded",
        "bundle_name": "DAG bundle containing the file",
    },
    "connection": {
        "conn_id": "connection identifier used in operators",
        "conn_type": "connection type e.g. postgres, s3, http, ssh",
        "host": "hostname or endpoint",
        "schema": "database/schema name",
        "port": "port number",
        "description": "human-readable description",
    },
    "job": {
        "id": "job id",
        "dag_id": "DAG this job is associated with (NULL for scheduler/triggerer jobs)",
        "state": "running | success | failed | null",
        "job_type": "LocalTaskJob (task worker) | SchedulerJob | TriggererJob | BackfillJob",
        "start_date": "when the job started (UTC)",
        "end_date": "when the job ended (UTC), NULL if still running",
        "latest_heartbeat": "last heartbeat timestamp — use to assess worker health; stale if > 30s ago",
        "hostname": "worker hostname",
        "executor_class": "executor used by this job",
    },
})

_TABLES = ["dag_run", "task_instance", "dag", "dag_tag", "slot_pool", "import_error", "connection", "job"]

# Airflow-internal columns that are irrelevant to users and only inflate LLM context.
_INTERNAL_COLUMNS = frozenset({
    "context_carrier", "span_status",          # OpenTelemetry tracing
    "partition_key", "partition_date",          # distributed-scheduler partitioning
    "bundle_version", "created_dag_version_id", # internal versioning
    "creating_job_id", "scheduled_by_job_id",  # internal job references
    "log_template_id", "backfill_id",          # internal
})


def strip_internal_columns(rows: list[dict]) -> list[dict]:
    return [{k: v for k, v in row.items() if k not in _INTERNAL_COLUMNS} for row in rows]


def _build_schema() -> str:
    """Introspect live Airflow DB and build schema string for the LLM prompt."""
    try:
        from airflow.utils.session import create_session
        import sqlalchemy

        lines: list[str] = []
        with create_session() as session:
            inspector = sqlalchemy.inspect(session.bind)
            for table in _TABLES:
                try:
                    columns = inspector.get_columns(table)
                except Exception:
                    log.warning("[query_engine] could not introspect table %s", table)
                    continue
                lines.append(f"TABLE: {table}")
                hints = _COLUMN_HINTS.get(table, {})
                for col in columns:
                    name = col["name"]
                    typ = str(col["type"]).split("(")[0]  # e.g. VARCHAR not VARCHAR(250)
                    hint = hints.get(name, "")
                    comment = f"  -- {hint}" if hint else ""
                    lines.append(f"  {name:<30} {typ}{comment}")
                lines.append("")
        schema = "\n".join(lines).strip()
        log.info("[query_engine] schema introspected: %d tables", len(_TABLES))
        return schema
    except Exception as exc:
        # Expected, not a bug: this module gets imported in execution contexts that block
        # direct DB access (e.g. Airflow 3 task-runner subprocesses), where introspection
        # can never succeed. Logging at ERROR here pollutes every task's logs with a
        # false alarm — WARNING with the static fallback is the correct, permanent outcome.
        log.warning("[query_engine] schema introspection unavailable in this process, using fallback: %s", exc)
        return _FALLBACK_SCHEMA


_FALLBACK_SCHEMA = """
TABLE: dag_run
  dag_id       TEXT     -- DAG identifier
  run_id       TEXT     -- unique run identifier
  state        TEXT     -- queued | running | success | failed
  start_date   DATETIME -- when the run started (UTC)
  end_date     DATETIME -- when the run finished (UTC), NULL if still running
  logical_date DATETIME -- scheduled execution date
  run_type     TEXT     -- scheduled | manual | backfill | asset_triggered

TABLE: task_instance
  dag_id       TEXT
  run_id       TEXT
  task_id      TEXT
  state        TEXT    -- queued | running | success | failed | upstream_failed | skipped
  start_date   DATETIME
  end_date     DATETIME
  duration     FLOAT   -- execution duration in seconds
  try_number   INTEGER -- retry attempt (starts at 1)

TABLE: dag
  dag_id               TEXT
  is_paused            BOOLEAN  -- 1=paused, 0=active
  owners               TEXT     -- comma-separated owner names
  timetable_summary    TEXT     -- schedule expression (use for "schedule interval" questions)
  timetable_description TEXT    -- human-readable schedule
  next_dagrun          DATETIME -- next scheduled run time (UTC)
  has_import_errors    BOOLEAN

TABLE: job
  id                   INTEGER
  dag_id               TEXT     -- NULL for scheduler/triggerer jobs
  state                TEXT     -- running | success | failed | null
  job_type             TEXT     -- LocalTaskJob (task worker) | SchedulerJob | TriggererJob | BackfillJob
  start_date           DATETIME -- when the job started (UTC)
  end_date             DATETIME -- when the job ended (UTC), NULL if still running
  latest_heartbeat     DATETIME -- last heartbeat; stale if > 30s ago indicates unhealthy worker
  hostname             TEXT     -- worker hostname
  executor_class       TEXT
""".strip()

AIRFLOW_SCHEMA = _build_schema()

_SQL_SYSTEM = """
You are a SQL generator for an Airflow metadata SQLite database.

{schema}

Current UTC time: {now}

{history_block}
Rules:
- Generate a single SELECT query only. Never INSERT, UPDATE, DELETE, DROP.
- Never use SELECT * — always name the specific columns the user needs.
- Use standard SQLite syntax (strftime for date math, julianday for durations).
- For "today" use: date('now') e.g. start_date >= date('now')
- For "this week" use: start_date >= date('now', '-7 days')
- For "this month" use: start_date >= date('now', '-30 days')
- Duration in seconds: (julianday(end_date) - julianday(start_date)) * 86400
- LIMIT rules:
  * No GROUP BY, only aggregates (COUNT/SUM/AVG/MAX/MIN with no GROUP BY): NO LIMIT — returns exactly one row.
  * GROUP BY queries (one row per group) or plain list queries: add LIMIT 50.
  * Example with no LIMIT: SELECT COUNT(*) AS total FROM dag
  * Example with LIMIT 50: SELECT dag_id, COUNT(*) AS runs FROM dag_run GROUP BY dag_id ORDER BY runs DESC LIMIT 50
- If the user's question refers to a specific dag_id that appears by name in the conversation history, use that dag_id in the WHERE clause. Do NOT use any other values from history (user messages, greetings, phrases) as filter values in the query.
- For count/summary questions, include a breakdown rather than a single number. Example for "dags count":
    SELECT COUNT(*) AS total,
           SUM(CASE WHEN is_paused=0 THEN 1 ELSE 0 END) AS active,
           SUM(CASE WHEN is_paused=1 THEN 1 ELSE 0 END) AS paused,
           SUM(CASE WHEN has_import_errors=1 THEN 1 ELSE 0 END) AS with_errors
    FROM dag
- For follow-up messages like "show all", "remaining", "rest of them", "what about the other N",
  remove the LIMIT or use OFFSET to page past already-shown results.
- For "why is X paused/failed/in state Y?" questions: Airflow does NOT store the reason for state
  changes. Do NOT query for error counts or failed runs as a proxy for "why". Instead generate a
  query that returns contextual columns (dag_id, owners, timetable_summary, description, tags via
  JOIN with dag_tag) so the user can infer the reason.
- For worker health questions, use the `job` table: always filter state = 'running' so only active
  workers appear. A worker is healthy if latest_heartbeat is within ~30 seconds of now.
  The job table has no foreign key to slot_pool; use CROSS JOIN when combining them (slot_pool is
  always a small table). Never use ON 1=1 — write CROSS JOIN explicitly.
  Example: SELECT j.hostname, j.job_type, j.latest_heartbeat,
                  (julianday('now') - julianday(j.latest_heartbeat)) * 86400 AS seconds_since_heartbeat,
                  p.pool, p.slots AS total_slots,
                  (SELECT COUNT(*) FROM task_instance ti WHERE ti.pool = p.pool AND ti.state = 'running') AS occupied_slots
           FROM job j
           CROSS JOIN slot_pool p
           WHERE j.state = 'running'
           ORDER BY seconds_since_heartbeat ASC LIMIT 50
- Always generate a SQL query. Never return NOT_A_QUERY or any explanation.
- Return ONLY the SQL query. No explanation, no markdown, no code fences.
""".strip()

_FORMAT_SYSTEM = """
You are an Airflow assistant. Summarize database results clearly and concisely.
Rules you must follow:
1. Consistency: If conversation history is provided, do NOT contradict totals or counts already
   established in that history (e.g. if the total was confirmed as 89, never say 50 is the total).
2. LIMIT transparency: If limit_applied is a number, mention "a LIMIT of N was applied — only the
   first N rows are shown, the true total may be higher." Place this note AFTER the data summary,
   not as the opening sentence. Never state the LIMIT value as the total.
   If limit_applied is null, the rows ARE the complete result set — do not mention any limit.
3. State-reason questions: For "why is X paused/failed?" — Airflow does not store the reason for
   state changes. Acknowledge this clearly, then describe the contextual data shown (owners,
   schedule, description) as clues that may help infer the reason.
4. Always reference specific DAG names, counts, or values from the returned rows.
5. Formatting — when results contain 2 or more rows with identifiable items (run_id, dag_id,
   task_id, etc.), use a markdown bullet list (- item). One bullet per row. Each bullet: key
   identifier first, then the most relevant fields (state, start/end time, duration, owner).
   Keep each bullet to one line. Use plain prose for single-row or pure aggregate results.
6. DAG links — when a result row has a `dag_id` column, format that value as a markdown link:
   [dag_id](/dags/dag_id). Only apply to actual dag_id column values. Do NOT link pool names,
   run_ids, task_ids, hostnames, or any other identifier. Example: [example_etl_dag](/dags/example_etl_dag)
7. Be concise — avoid padding sentences. Let the bullet list carry the detail.

Respond with JSON:
{
  "summary": "<one sentence headline>",
  "answer": "<opening sentence, then bullet list if multiple rows>",
  "follow_up_questions": ["<relevant follow-up 1>", "<relevant follow-up 2>"]
}
""".strip()


_NEEDS_SQL_SYSTEM = """
You decide whether an Airflow assistant question requires querying the Airflow metadata database.

Answer YES for any of these:
- Counts, totals, or aggregates ("how many DAGs", "dags count", "number of failed runs")
- States or statuses ("which DAGs are running", "show active tasks", "any failures today")
- Durations or metrics ("slowest DAG", "average run time")
- Schedules or owners ("which DAGs run daily", "who owns etl_dag")
- History or trends ("runs last week", "failure rate over time")
- Listing or filtering ("list paused DAGs", "DAGs with errors")

Answer NO only for:
- Purely conversational messages ("hi", "thanks", "what can you do")
- Concept explanations ("what is a DAG", "what does paused mean", "explain XComs")
- Requests for a URL to a specific DAG page

Reply with exactly one word: YES or NO.
""".strip()


def build_needs_sql_prompt(message: str, history: list[dict] | None = None) -> tuple[str, str]:
    history_block = ""
    if history:
        parts: list[str] = []
        for h in history[-4:]:
            if h.get("user"):
                parts.append(f"  Human: {h['user']}")
            if h.get("assistant"):
                parts.append(f"  Aria: {h['assistant']}")
        if parts:
            history_block = "Recent conversation:\n" + "\n".join(parts) + "\n\n"
    return _NEEDS_SQL_SYSTEM, f"{history_block}Question: {message}"


def build_sql_prompt(message: str, history: list[dict] | None = None) -> tuple[str, str]:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    history_block = ""
    if history:
        parts: list[str] = []
        for h in history[-4:]:
            if h.get("user"):
                parts.append(f"  Human: {h['user']}")
            if h.get("assistant"):
                parts.append(f"  Aria: {h['assistant']}")
        if parts:
            history_block = "Recent conversation:\n" + "\n".join(parts) + "\n"
    system = _SQL_SYSTEM.format(schema=AIRFLOW_SCHEMA, now=now, history_block=history_block)
    return system, message


def extract_sql(llm_response: str) -> str | None:
    """Return the first SELECT statement found in the response, or None."""
    cleaned = re.sub(r"```(?:sql)?", "", llm_response, flags=re.IGNORECASE).replace("```", "").strip()
    # Search for SELECT anywhere — LLMs sometimes prefix with a short explanation.
    m = re.search(r"SELECT\b", cleaned, re.IGNORECASE)
    if not m:
        return None
    sql = cleaned[m.start():]

    # Find the first statement-terminating ';' that is NOT inside a quoted
    # string literal. A naive split on the first ';' anywhere corrupts the
    # query if the model embeds a semicolon inside a string value (e.g. an
    # explanatory note column), truncating mid-literal and producing invalid SQL.
    end = len(sql)
    in_string = False
    i = 0
    while i < len(sql):
        ch = sql[i]
        if ch == "'":
            if in_string and sql[i:i + 2] == "''":
                i += 2
                continue
            in_string = not in_string
        elif ch == ";" and not in_string:
            end = i
            break
        i += 1
    return sql[:end].strip()


_MAX_SQL_ROWS = 500


def execute_sql(sql: str) -> list[dict]:
    sql_upper = sql.lstrip().upper()
    if not sql_upper.startswith("SELECT") and not sql_upper.startswith("WITH"):
        raise ValueError(f"Only SELECT queries are allowed; got: {sql[:80]}")
    from airflow.utils.session import create_session
    with create_session() as session:
        result = session.execute(__import__("sqlalchemy").text(sql))
        columns = list(result.keys())
        return [dict(zip(columns, row)) for row in result.fetchmany(_MAX_SQL_ROWS)]


def format_rows_as_bullets(rows: list[dict]) -> str:
    """
    Python-side row formatter — produces a markdown bullet list with DAG links.
    Used as a guaranteed fallback when the LLM omits row data from its answer.
    """
    rows = strip_internal_columns(rows)
    if not rows:
        return ""

    _FIELD_ORDER = ["run_id", "task_id", "state", "start_date", "end_date", "duration"]
    lines = []

    for row in rows:
        dag_id = row.get("dag_id")
        shown: set[str] = {"dag_id"}
        parts: list[str] = []

        if dag_id:
            parts.append(f"[{dag_id}](/dags/{dag_id})")

        for field in _FIELD_ORDER:
            v = row.get(field)
            if v is None or field in shown:
                continue
            shown.add(field)
            if field == "run_id":
                parts.append(f"`{v}`")
            elif field == "task_id":
                parts.append(f"task: `{v}`")
            elif field == "state":
                parts.append(f"**{v}**")
            elif field in ("start_date", "end_date"):
                label = "started" if field == "start_date" else "ended"
                parts.append(f"{label}: {str(v)[:19]}")
            elif field == "duration":
                try:
                    parts.append(f"{float(v):.1f}s")
                except (TypeError, ValueError):
                    parts.append(str(v))

        for k, v in row.items():
            if k not in shown and v is not None:
                parts.append(f"{k}: {v}")

        if parts:
            identifier, *details = parts
            line = f"- {identifier} — {', '.join(details)}" if details else f"- {identifier}"
            lines.append(line)

    return "\n".join(lines)


def _extract_limit(sql: str) -> int | None:
    """Return the LIMIT value from a SQL query, or None if no LIMIT clause."""
    m = re.search(r"\bLIMIT\s+(\d+)", sql, re.IGNORECASE)
    return int(m.group(1)) if m else None


def build_format_prompt(message: str, sql: str, rows: list[dict], history: list[dict] | None = None) -> tuple[str, str]:
    import json
    limit = _extract_limit(sql)
    if limit is None:
        limit_note = "limit_applied: null (these are all matching rows)"
    elif len(rows) < limit:
        limit_note = "limit_applied: null (query had LIMIT but fewer rows matched — these are all matching rows)"
    else:
        limit_note = (
            f"limit_applied: {limit} (only the first {limit} rows are shown — "
            "the true total may be higher; do not state the limit as the total)"
        )
    history_block = ""
    if history:
        lines = "\n".join(
            f"Human: {h.get('user', '')}\nAria: {h.get('assistant', '')}"
            for h in history[-3:]
        )
        history_block = f"Conversation history (do not contradict established facts):\n{lines}\n\n"
    clean_rows = strip_internal_columns(rows)
    user = (
        f"{history_block}"
        f"User question: {message}\n\n"
        f"SQL executed:\n{sql}\n\n"
        f"{limit_note}\n\n"
        f"Results ({len(clean_rows)} rows returned):\n{json.dumps(clean_rows[:100], default=str)}"
    )
    return _FORMAT_SYSTEM, user
