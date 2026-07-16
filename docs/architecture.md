# ARIA — Architecture

## Overview

ARIA is an Airflow plugin that embeds an AI assistant directly into the Airflow UI. It processes natural language questions from data engineers and routes them through a set of specialized workflows that query the Airflow database, fetch task logs, and call an LLM provider to generate answers.

Beyond Q&A, ARIA is a **human-in-the-loop agentic operator**: it can propose remediation actions (retry failed tasks, clear downstream, apply a code fix and retry), execute them after an explicit approval turn, validate the outcome, and report back — without ever mutating Airflow state unapproved.

## High-Level Component Diagram

```mermaid
flowchart TB
    subgraph UI["Airflow UI (Browser)"]
        Chat["React Chat Panel"]
        Widget["Floating Widget\n(page injection)"]
    end

    subgraph Backend["ARIA Backend (FastAPI)"]
        API["REST API\n/v1/chat  /v1/actions\n/v1/analytics  /v1/models  /v1/health"]
        Agentic["Agentic Interceptor\npending-action approval\n(before intent routing)"]
        Router["Intent Router\nrules + heuristics + LLM fallback\n10 intents"]
        subgraph Workflows
            W1["nl_query\nNL → SQL → results"]
            W2["log_analysis\nfetch + classify logs"]
            W3["run_investigation\ncorrelate DB + logs\n+ propose remediation"]
            W4["cross_run_analytics\naggregations + trends"]
            W5["safe_action\nretry / clear / fix"]
            W6["recommendation\nbest-practice advice"]
            W7["knowledge_qa\ngeneral Airflow Q&A"]
            W8["fact_lookup\nsingle-fact answers"]
            W9["general_chat\ngreetings, small talk"]
        end
        Poller["Action Poller\nbackground outcome tracking\n+ SSE progress stream"]
        Security["Security Layer\nRBAC + secrets redaction\n+ approval turn + audit"]
        Session["Session Store\nInMemory (default)\nor Redis"]
    end

    subgraph DataSources["Data Sources"]
        AF_DB[("Airflow DB\nSQLite / Postgres")]
        AF_Logs["Task Logs\nAirflow REST API"]
        LLM["LLM Provider\nOpenRouter / Ollama\nGroq / Together AI"]
    end

    Chat-->API
    Widget-->API
    API-->Security
    Security-->Agentic
    Agentic-->Router
    Router-->W1 & W2 & W3 & W4 & W5 & W6 & W7 & W8 & W9
    Agentic-->Poller
    W1 & W3 & W4 & W5 & W8-->AF_DB
    W2 & W3-->AF_Logs
    W1 & W2 & W3 & W4 & W5 & W6 & W7 & W8 & W9-->LLM
    API-->Session
```

## Intent Classification

Routing is hybrid — deterministic rules and keyword heuristics handle high-confidence patterns; an LLM classifier is the fallback for ambiguous messages. Every routing decision is logged with its source (`rule` / `heuristic` / `llm`) and confidence.

| Intent | Example prompt | Data sources |
|---|---|---|
| nl_query | "Show me all failed DAGs today" | Airflow DB |
| fact_lookup | "What's the schedule of etl_customers?" | Airflow DB |
| log_analysis | "Why did my_dag fail?" | Task logs |
| run_investigation | "What went wrong with run_id X?" | DB + logs |
| cross_run_analytics | "Which DAG has the highest failure rate?" | Airflow DB |
| safe_action | "Retry the failed task in my_dag" | Airflow REST API |
| action_followup | "Did it work?" (after an executed action) | Airflow DB |
| recommendation | "How should I set retries for a critical DAG?" | LLM knowledge |
| knowledge_qa | "What is the difference between sensors and hooks?" | LLM knowledge |
| general_chat | "Hi!" | — |

## Agentic Action Loop

When `ASSISTANT_AGENTIC_ACTIONS_ENABLED=true`, ARIA runs a cross-turn approval state machine:

```
Turn N:   user asks about failures
          → run_investigation / nl_query answers
          → a remediation proposal is parked in the session
            ("I can retry the failed tasks — proceed? (yes / no)")

Turn N+1: the agentic interceptor checks the reply BEFORE intent routing
          ├─ approval   → RBAC re-check → re-validate targets → execute
          │               → immediate validation → background poller
          ├─ rejection  → proposal cleared ("Okay, no changes made.")
          ├─ clarifying question → answered normally; the proposal stays
          │               parked and is re-surfaced ("still pending — yes/no?")
          └─ new action request → old proposal replaced

Later:    "did it work?" → action_followup re-queries live state
          (or the UI subscribes to GET /v1/chat/actions/stream for
          server-sent progress events from the background poller)
```

### Action registry (allow-list)

Only registered action types can ever be proposed or executed agentically (`orchestration/agentic_actions.py`):

| Action | What it does | Extra confirmation copy |
|---|---|---|
| `retry_failed` | Retry the failed task(s) in a run | — |
| `clear_downstream` | Clear failed task(s) and re-run everything downstream | warns that completed downstream results are recomputed |
| `apply_fix_and_retry` | Apply a suggested code fix to the DAG source file, wait for Airflow to reparse it, then retry | warns that it writes to disk (a timestamped `.bak` backup is kept), and that the fix is syntax-checked but not guaranteed logically correct |

### Guardrails (non-negotiable)

1. **Explicit approval turn** — no action executes in the same turn it is proposed.
2. **RBAC enforced at execution** — approval is necessary, not sufficient; the permission check runs again at execution time.
3. **TTL** — pending actions expire (`ASSISTANT_ACTION_TOKEN_TTL_SECONDS`); a stale "yes" cannot fire.
4. **Single-consume** — a proposal is cleared the moment it is approved, rejected, or superseded; concurrent approvals execute at most once (per-session locking on the LangGraph engine, atomic get+clear on the builtin one).
5. **Targets re-validated at execution** — the proposal's task list is re-checked against live state; tasks that succeeded in the meantime are dropped, and if nothing is still failed the action becomes a no-op instead of firing.
6. **Confirmation detection is conservative** — a deterministic classifier only treats a message as approve/reject when it is essentially *only* a confirmation; anything substantive ("ok why did it fail?") routes as a normal question. An optional LLM disambiguation fallback for short ambiguous replies is off by default.
7. **GET endpoints are non-mutating** — `GET /chat/stream` can neither execute actions nor park proposals, so browser prefetch or proxy replays cannot cause side effects.
8. **Feature-flagged** — `ASSISTANT_AGENTIC_ACTIONS_ENABLED=false` by default.
9. **Audited end-to-end** — the proposing turn, the approval, and the execution outcome (`executed` / `partial` / `failed` / `denied` / `noop`) share a `pending_action_id`, so the trail is joinable across audit rows. Action outcomes are only readable by the user who approved them.

### Execution engines

The approval state machine has two interchangeable engines behind one interface (`orchestration/agentic/base.py`); the observable behavior is contract-tested for parity:

- **builtin** (default) — a hand-rolled, explicit state machine backed by the session store. No extra dependencies.
- **langgraph** (`ASSISTANT_AGENTIC_ENGINE=langgraph`, requires the `[agentic]` extra) — models the approval pause with LangGraph's `interrupt()` primitive and a checkpointer. Checkpoints are deleted on resolution and swept on expiry so memory stays bounded.

> **Single-worker requirement:** the SSE progress hub and the LangGraph checkpointer are in-process. Run with one worker (`WEB_CONCURRENCY=1`) when agentic features are enabled; ARIA logs a startup `WARNING` if a multi-worker deployment is detected. A Redis-backed hub/checkpointer is the planned path to horizontal scale.

## Adapter Pattern

ARIA abstracts all Airflow data access behind a common `AirflowAdapter` interface:

```
AirflowAdapter (base)
├── MockAdapter      — in-memory fixtures, no Airflow required (default for dev)
├── RestAdapter      — calls Airflow REST API (recommended for production)
└── OrmAdapter       — direct SQLAlchemy access to Airflow DB
```

Set `AIRFLOW_ADAPTER=mock|rest|orm` in `.env`.

`apply_fix_and_retry` requires filesystem access to the DAG source, so it is only supported by adapters that can reach the file (ORM adapter; the mock adapter simulates it). After writing a fix, the adapter polls `DagModel.last_parsed_time` (bounded wait) so the retry runs the new code, not the stale parse.

## LLM Provider Abstraction

All LLM calls go through an OpenAI-compatible interface:

```
LLMService
├── OpenAIAdapter    — OpenRouter, Groq, Together AI, OpenAI
└── OllamaAdapter    — local models via Ollama
```

## Security Architecture

Four layers protect all operations:

1. **Secrets redaction** — Airflow connection strings, API keys, and passwords are stripped from all context before being sent to an LLM provider
2. **RBAC check** — action execution verifies the requesting user has the required Airflow permission, both at propose time and again at execution time
3. **Explicit approval** — agentic actions require a separate human approval turn (see guardrails above); the legacy `/v1/actions` endpoints use one-time confirmation tokens that expire in 300 seconds
4. **Audit trail** — every request is recorded (intent, routing source, model, latency, tokens, redactions), and action records link proposal → approval → outcome via `pending_action_id`

### Airflow API Authentication

All calls from ARIA to the Airflow REST API use a static Bearer token read from `AIRFLOW_API_TOKEN` in `.env`. No token is auto-generated at runtime.

If the token is missing, invalid, or expired, ARIA returns a clear error message to the user rather than falling back to any internal credential. To resolve auth failures, update `AIRFLOW_API_TOKEN` in `.env` and restart Airflow.

```
AIRFLOW_API_TOKEN=<your_airflow_api_token>
```

The ORM adapter uses the same token for REST API calls (task logs, DAG source). Token decoding (for RBAC role extraction from the requesting user's JWT) is a separate read-only operation and does not generate new tokens.

## Session Management

- **InMemorySessionStore** (default) — fast, no dependencies, lost on restart
- **RedisSessionStore** — persistent across restarts, required for multi-worker deployments

The session store holds conversation history (bounded by `ASSISTANT_SESSION_MAX_EXCHANGES`), parked pending actions, and executed-action outcomes — all subject to the session TTL.

Enable Redis: set `SESSION_STORE_BACKEND=redis` and `REDIS_URL=redis://localhost:6379/0` in `.env`.

## Frontend Injection

ARIA ships two frontend builds:

- **Main UI** (`static/index.html`) — full chat panel served at `/aria/` by the Airflow plugin
- **Widget** (`static/widget.js`) — self-contained floating bubble injected into every Airflow page via the plugin's `appbuilder_views`, enabling chat from any page without navigation

The chat UI renders safe-action buttons on proposals and subscribes to `GET /v1/chat/actions/stream` (SSE) to show live progress while the background poller tracks an executed action's outcome.
