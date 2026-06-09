# ARIA — Architecture

## Overview

ARIA is an Airflow plugin that embeds an AI chat assistant directly into the Airflow UI. It processes natural language questions from data engineers and routes them through a set of specialized workflows that query the Airflow database, fetch task logs, and call an LLM provider to generate answers.

## High-Level Component Diagram

```mermaid
flowchart TB
    subgraph UI["Airflow UI (Browser)"]
        Chat["React Chat Panel"]
        Widget["Floating Widget\n(page injection)"]
    end

    subgraph Backend["ARIA Backend (FastAPI)"]
        API["REST API\n/v1/chat  /v1/actions\n/v1/analytics  /v1/context"]
        Router["Intent Router\nclassifies user message\ninto one of 7 intents"]
        subgraph Workflows
            W1["nl_query\nNL → SQL → results"]
            W2["log_analysis\nfetch + classify logs"]
            W3["run_investigation\ncorrelate DB + logs"]
            W4["analytics\naggregations + trends"]
            W5["safe_action\ntrigger/retry/clear"]
            W6["recommendation\nbest-practice advice"]
            W7["knowledge_qa\ngeneral Airflow Q&A"]
        end
        Security["Security Layer\nRBAC + secrets redaction\n+ confirmation tokens"]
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
    Security-->Router
    Router-->W1
    Router-->W2
    Router-->W3
    Router-->W4
    Router-->W5
    Router-->W6
    Router-->W7
    W1-->AF_DB
    W2-->AF_Logs
    W3-->AF_DB
    W3-->AF_Logs
    W4-->AF_DB
    W5-->AF_DB
    W1-->LLM
    W2-->LLM
    W3-->LLM
    W4-->LLM
    W5-->LLM
    W6-->LLM
    W7-->LLM
    API-->Session
```

## Intent Classification

| Intent | Example prompt | Data sources |
|---|---|---|
| nl_query | "Show me all failed DAGs today" | Airflow DB |
| log_analysis | "Why did my_dag fail?" | Task logs |
| run_investigation | "What went wrong with run_id X?" | DB + logs |
| analytics | "Which DAG has the highest failure rate?" | Airflow DB |
| safe_action | "Retry the failed task in my_dag" | Airflow REST API |
| recommendation | "How should I set retries for a critical DAG?" | LLM knowledge |
| knowledge_qa | "What is the difference between sensors and hooks?" | LLM knowledge |

## Adapter Pattern

ARIA abstracts all Airflow data access behind a common `AirflowAdapter` interface:

```
AirflowAdapter (base)
├── MockAdapter      — in-memory fixtures, no Airflow required (default for dev)
├── RestAdapter      — calls Airflow REST API (recommended for production)
└── OrmAdapter       — direct SQLAlchemy access to Airflow DB
```

Set `AIRFLOW_ADAPTER=mock|rest|orm` in `.env`.

## LLM Provider Abstraction

All LLM calls go through an OpenAI-compatible interface:

```
LLMService
├── OpenAIAdapter    — OpenRouter, Groq, Together AI, OpenAI
└── OllamaAdapter    — local models via Ollama
```

## Security Architecture

Three layers protect all operations:

1. **Secrets redaction** — Airflow connection strings, API keys, and passwords are stripped from all context before being sent to an LLM provider
2. **RBAC check** — Action endpoints (`/v1/actions`) verify the requesting user has the required Airflow role
3. **Confirmation tokens** — Destructive actions (trigger, retry, clear) require a one-time token that expires in 300 seconds, preventing accidental execution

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

Enable Redis: set `SESSION_STORE_BACKEND=redis` and `REDIS_URL=redis://localhost:6379/0` in `.env`.

## Frontend Injection

ARIA ships two frontend builds:

- **Main UI** (`static/index.html`) — full chat panel served at `/aria/` by the Airflow plugin
- **Widget** (`static/widget.js`) — self-contained floating bubble injected into every Airflow page via the plugin's `appbuilder_views`, enabling chat from any page without navigation
