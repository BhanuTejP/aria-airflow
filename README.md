<div align="center">

# ARIA
### Airflow Runtime Intelligence Assistant

**The human-in-the-loop AI agent for Apache Airflow**

Ask questions about your pipelines in plain English. Get instant answers from your live Airflow data — and let ARIA fix what's broken, with your explicit approval on every action.

[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![Airflow 3.x](https://img.shields.io/badge/airflow-3.x-017CEE.svg)](https://airflow.apache.org/)
[![License](https://img.shields.io/badge/license-Apache%202.0-green.svg)](LICENSE)

</div>

---

## What is ARIA?

ARIA is an open-source AI assistant plugin for Apache Airflow 3.x. It embeds a chat interface directly into the Airflow UI — no separate tool, no context switching.

Ask it anything about your pipelines:

```
"Show me all DAGs that failed in the last 24 hours"
"Why did etl_customers fail at 3am?"
"Which DAG has the highest failure rate this week?"
"Retry the failed task in my_pipeline"
```

ARIA queries your live Airflow database, fetches task logs, and uses an LLM to give you answers in plain English.

It doesn't stop at answers. ARIA is an **agentic operator**: it diagnoses a failure, proposes a remediation, executes it after you approve, and then verifies the outcome —

```
You:   what are the failed dags today?
ARIA:  <lists failed DAGs + diagnosis>
       I can retry the failed task(s) — 3 task(s) across 2 run(s).
       Want me to proceed? (yes / no)
You:   yes
ARIA:  Retrying… ✅ Triggered retry on asset_produces_1, example_failed_dag.
       I'll confirm the outcome — ask "did it work?" in a moment.
You:   did it work?
ARIA:  asset_produces_1 → success, example_failed_dag → running.
```

The hard rule: **ARIA never mutates Airflow state without an explicit approval turn.**

![ARIA agentic demo — diagnose, approve, fix, verify](docs/assets/aria-agentic-demo.gif)

*Recorded from a live run of the real backend — diagnosis, approval state machine, code fix, retry, and outcome polling are all the actual code paths. See [docs/demo.md](docs/demo.md) to reproduce it.*

---

## Features

- **Natural language queries** — translate plain English into SQL against your live Airflow DB (7 tables covered)
- **Log analysis** — fetch and classify task logs automatically, extract root cause and suggested fix
- **Run investigation** — correlate DB run data + task logs into a single diagnosis, with a remediation proposal attached
- **Analytics** — failure rates, SLA trends, slow tasks — in plain English
- **Agentic actions (human-in-the-loop)** — propose → approve → execute → verify. Retry failed tasks, clear-and-rerun downstream, or **apply a suggested code fix to the DAG file and retry** — each behind an explicit approval turn, RBAC, and a full audit trail
- **Outcome tracking** — a background poller streams live progress into the chat (SSE); ask "did it work?" anytime
- **Swappable agent engine** — a dependency-free builtin state machine by default, or LangGraph (`interrupt()`-based) via an optional extra — same behavior, parity-tested
- **Any LLM** — works with OpenRouter (free tier available), Ollama (local), Groq, Together AI, or any OpenAI-compatible endpoint
- **Display settings** — per-user toggles (confidence badge, evidence, recommendations, follow-up questions, citations, debug info) persisted in the browser; no restart needed

---

## Architecture

```mermaid
flowchart LR
    User["Data Engineer"] --> Chat["React Chat UI\n(Airflow Plugin)"]
    Chat --> API["FastAPI\n/v1/chat"]
    API --> Agentic["Agentic Interceptor\napproval state machine"]
    Agentic --> Router["Intent Router\nrules + heuristics + LLM\n10 intents"]
    Router --> NL["nl_query"]
    Router --> Log["log_analysis"]
    Router --> Inv["run_investigation"]
    Router --> Ana["cross_run_analytics"]
    Router --> Act["safe_action"]
    Router --> Rec["recommendation"]
    Router --> QA["knowledge_qa"]
    Agentic --> Poll["Action Poller\nSSE progress"]
    NL & Log & Inv & Ana & Act & Rec & QA --> LLM["LLM Provider\nOpenRouter · Ollama\nGroq · Together AI"]
    NL & Inv & Ana & Act --> DB[("Airflow DB")]
    Log & Inv --> Logs["Task Logs"]
```

See [docs/architecture.md](docs/architecture.md) for the full component breakdown, including the agentic approval loop and its guardrails.

---

## Safety Model

Agentic actions are powerful, so they are fenced in — every guardrail below is enforced in code and covered by tests:

- **Explicit approval turn** — an action is never executed in the same turn it's proposed; ARIA asks, you answer
- **Allow-listed actions only** — `retry_failed`, `clear_downstream`, `apply_fix_and_retry`; nothing else can be proposed or executed agentically
- **RBAC at execution** — your approval is necessary but not sufficient; the permission check runs again when the action fires
- **Proposals expire and are single-use** — a stale or duplicate "yes" can't fire an action, even from concurrent requests
- **Targets re-validated at execution** — tasks that recovered between proposal and approval are skipped; if nothing is still failed, nothing runs
- **Conservative confirmation detection** — "ok why did it fail?" is treated as a question, not an approval; the proposal stays pending until you answer it, reject it, or it expires
- **GET endpoints never mutate** — prefetch/proxy replays can't execute or park anything
- **DAG file edits are guarded** — `apply_fix_and_retry` keeps a timestamped `.bak` backup, syntax-checks the new file before writing, warns you in the proposal, and waits for Airflow to reparse before retrying
- **Audited end-to-end** — proposal, approval, and outcome share one `pending_action_id` in the audit trail
- **Off by default** — set `ASSISTANT_AGENTIC_ACTIONS_ENABLED=true` to opt in per deployment

---

## Quick Start

### Prerequisites

- Python 3.11+
- Node.js 20+
- Apache Airflow 3.x (or use the built-in MockAdapter for local dev)

### 1. Install the plugin

```bash
git clone https://github.com/BhanuTejP/aria-airflow.git
cd aria-airflow
pip install -e .
# Airflow auto-discovers the plugin on next startup
```

### 2. Configure

```bash
cp .env.example .env
```

Edit `.env` — the only required field to get started:

```bash
# Get a free key at https://openrouter.ai/keys
LLM_API_KEY=sk-or-...

# Use mock adapter for local dev without a real Airflow instance
AIRFLOW_ADAPTER=mock
```

### 3. Run the backend (standalone dev mode)

```bash
uvicorn aria_plugin.app:create_app --factory --port 8081 --reload
```

API health check: `http://localhost:8081/v1/health`

### 4. Run the frontend (dev server)

```bash
cd frontend
npm install
npm run dev
```

Chat UI available at: `http://localhost:5173`

### 5. Plugin mode (with real Airflow)

```bash
pip install -e .
# Restart Airflow webserver
airflow webserver
```

ARIA is available at `http://localhost:8080/aria/` and as a floating widget on every Airflow page.

---

## LLM Providers

ARIA works with any OpenAI-compatible API. Change two env vars to switch providers:

| Provider | `LLM_BASE_URL` | Key source |
|---|---|---|
| OpenRouter (default) | `https://openrouter.ai/api/v1` | [openrouter.ai/keys](https://openrouter.ai/keys) — free tier available |
| Ollama (local) | Set `OLLAMA_ENABLED=true` | No key needed — set `OLLAMA_BASE_URL=http://localhost:11434` |
| Groq | `https://api.groq.com/openai/v1` | [console.groq.com](https://console.groq.com) |
| Together AI | `https://api.together.xyz/v1` | [api.together.ai](https://api.together.ai) |
| OpenAI | `https://api.openai.com/v1` | [platform.openai.com](https://platform.openai.com) |

---

## Configuration

**LLM**

| Variable | Default | Description |
|---|---|---|
| `LLM_API_KEY` | — | API key for your LLM provider |
| `LLM_BASE_URL` | `https://openrouter.ai/api/v1` | OpenAI-compatible endpoint |
| `LLM_DEFAULT_MODEL` | `meta-llama/llama-3.1-8b-instruct:free` | Model name |
| `ASSISTANT_MAX_CONTEXT_TOKENS` | `80000` | Max tokens sent to the LLM per request |

**Airflow**

| Variable | Default | Description |
|---|---|---|
| `AIRFLOW_ADAPTER` | `mock` | `mock` · `rest` · `orm` |
| `AIRFLOW_BASE_URL` | `http://localhost:8080` | Airflow webserver URL (rest/orm adapter) |
| `AIRFLOW_API_TOKEN` | — | Airflow REST API token (orm adapter) |

**Sessions & storage**

| Variable | Default | Description |
|---|---|---|
| `SESSION_STORE_BACKEND` | `memory` | `memory` · `redis` |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis URL (if using redis backend) |
| `ASSISTANT_SESSION_MAX_EXCHANGES` | `20` | Max conversation turns per session |
| `ASSISTANT_SESSION_TTL_SECONDS` | `7200` | Session expiry in seconds |

**Security**

| Variable | Default | Description |
|---|---|---|
| `ASSISTANT_ENABLE_ACTIONS` | `true` | Enable trigger/retry/clear actions |
| `ASSISTANT_ACTION_TOKEN_TTL_SECONDS` | `300` | Confirmation token expiry in seconds |

**Agentic actions** (human-in-the-loop approval workflow)

| Variable | Default | Description |
|---|---|---|
| `ASSISTANT_AGENTIC_ACTIONS_ENABLED` | `false` | Enable the approval-based action workflow |
| `ASSISTANT_AGENTIC_ENGINE` | `builtin` | `builtin` (default) or `langgraph` (requires `[agentic]` extra) |
| `ASSISTANT_AGENTIC_POLL_INTERVAL_SECONDS` | `5.0` | How often the background poller checks action outcome |
| `ASSISTANT_AGENTIC_POLL_MAX_ATTEMPTS` | `12` | Maximum polling attempts before giving up |
| `ASSISTANT_AGENTIC_LLM_DISAMBIGUATION_ENABLED` | `false` | LLM fallback to classify short ambiguous replies to a proposal (the default path is fully deterministic) |

> **Single-worker requirement.** When `ASSISTANT_AGENTIC_ACTIONS_ENABLED=true` or
> `ASSISTANT_AGENTIC_ENGINE=langgraph`, the server **must run with a single worker**
> (`WEB_CONCURRENCY=1`). The progress hub (`ActionProgressHub`) and the LangGraph
> `MemorySaver` are both in-process only. Under multiple uvicorn/gunicorn workers, an
> SSE subscription or a proposal-resume turn can land on a different worker → the channel
> or checkpoint is not found, causing a silent proposal loss or a 404.
> A Redis-backed pub/sub hub and shared checkpointer are planned as a follow-up; the
> interfaces are already abstracted to make the swap straightforward.
> ARIA logs a `WARNING` at startup if both agentic features and multiple workers are detected.

**Response content**

| Variable | Default | Description |
|---|---|---|
| `ASSISTANT_MAX_FOLLOW_UP_QUESTIONS` | `3` | Number of follow-up questions the LLM generates (1–5) |
| `ASSISTANT_EVIDENCE_MAX_DETAIL_CHARS` | `2000` | Truncates log snippet detail fields to reduce payload size |
| `ASSISTANT_SHOW_CITATIONS` | `true` | Set to `false` to skip citation generation and save LLM output tokens |
| `ASSISTANT_CONFIDENCE_SCORING_ENABLED` | `true` | Set to `false` to skip the confidence scoring pass |

**Ollama (local LLM)**

| Variable | Default | Description |
|---|---|---|
| `OLLAMA_ENABLED` | `false` | Use local Ollama instead of API |
| `OLLAMA_BASE_URL` | `http://localhost:11434` | Ollama server URL |
| `OLLAMA_DEFAULT_MODEL` | — | Leave blank to auto-select the first available model |
| `OLLAMA_MAX_TOKENS` | `1024` | Cap response length (lower = faster on CPU-only machines) |

See `.env.example` for the full list with comments.

---

## Roadmap

| Phase | Status | Goal |
|---|---|---|
| **Phase 1** — AI Copilot | ✅ Complete | NL chat, hybrid intent routing, log analysis, Redis sessions, Airflow plugin |
| **Phase 2** — Agentic Operator | ✅ Complete | Human-in-the-loop actions (retry / clear downstream / apply-fix-and-retry), approval state machine, outcome polling + SSE progress, optional LangGraph engine, end-to-end audit |
| **Phase 3** — Scale & Depth | 🔄 Planned | Redis-backed progress hub + checkpointer (multi-worker), more action types (mark success), conversation summarization, token-usage display |
| **Phase 4** — Autonomous DAG Engineer | 📋 Planned | NL-to-DAG generation, predictive failure detection, multi-tenant enterprise |

---

## Contributing

Contributions are welcome! Read [CONTRIBUTING.md](CONTRIBUTING.md) to get started.

**Good first issues:** look for the `good first issue` label on the [issues page](https://github.com/BhanuTejP/aria-airflow/issues).

---

## License

Apache 2.0 — see [LICENSE](LICENSE).
