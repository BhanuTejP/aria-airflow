<div align="center">

# ARIA
### Airflow Runtime Intelligence Assistant

**The AI Copilot for Apache Airflow**

Ask questions about your pipelines in plain English. Get instant answers from your live Airflow data.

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

---

## Features

- **Natural language queries** — translate plain English into SQL against your live Airflow DB (7 tables covered)
- **Log analysis** — fetch and classify task logs automatically, extract root cause and suggested fix
- **Run investigation** — correlate DB run data + task logs into a single diagnosis
- **Analytics** — failure rates, SLA trends, slow tasks — in plain English
- **Safe actions** — trigger, retry, or clear DAG runs with human-in-the-loop confirmation
- **Any LLM** — works with OpenRouter (free tier available), Ollama (local), Groq, Together AI, or any OpenAI-compatible endpoint
- **Display settings** — per-user toggles (confidence badge, evidence, recommendations, follow-up questions, citations, debug info) persisted in the browser; no restart needed

---

## Architecture

```mermaid
flowchart LR
    User["Data Engineer"] --> Chat["React Chat UI\n(Airflow Plugin)"]
    Chat --> API["FastAPI\n/v1/chat"]
    API --> Router["Intent Router\n7 intents"]
    Router --> NL["nl_query"]
    Router --> Log["log_analysis"]
    Router --> Inv["run_investigation"]
    Router --> Ana["analytics"]
    Router --> Act["safe_action"]
    Router --> Rec["recommendation"]
    Router --> QA["knowledge_qa"]
    NL & Log & Inv & Ana & Act & Rec & QA --> LLM["LLM Provider\nOpenRouter · Ollama\nGroq · Together AI"]
    NL & Inv & Ana & Act --> DB[("Airflow DB")]
    Log & Inv --> Logs["Task Logs"]
```

See [docs/architecture.md](docs/architecture.md) for the full component breakdown.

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
| **Phase 1** — AI Copilot | ✅ Complete | NL chat, 7-intent routing, log analysis, Redis sessions, Airflow plugin |
| **Phase 2** — Intelligent Assistant | 🔄 Planned | LangGraph multi-step reasoning, DAG code analysis, LangSmith observability |
| **Phase 3** — Autonomous DAG Engineer | 📋 Planned | NL-to-DAG generation, auto-fix suggestions, human-in-the-loop approval |
| **Phase 4** — Self-Healing Platform | 📋 Planned | Predictive failure detection, autonomous remediation, multi-tenant enterprise |

---

## Contributing

Contributions are welcome! Read [CONTRIBUTING.md](CONTRIBUTING.md) to get started.

**Good first issues:** look for the `good first issue` label on the [issues page](https://github.com/BhanuTejP/aria-airflow/issues).

---

## License

Apache 2.0 — see [LICENSE](LICENSE).
