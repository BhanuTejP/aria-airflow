# Ollama Setup & User Guide

This guide covers running the Airflow Assistant with a **local Ollama server** instead of a cloud LLM provider — no API key, no internet required for inference.

---

## What Was Added (ollama branch)

| Feature | Detail |
|---|---|
| `OllamaAdapter` | Connects to local Ollama via OpenAI-compatible `/v1` endpoint |
| Dynamic model list | Model selector auto-populates from Ollama's installed models |
| `OLLAMA_MAX_TOKENS` | Caps response length to reduce latency on CPU-only machines |
| Intent routing fix | Nav-page questions no longer incorrectly route to DAG-context workflows |
| Analytics time parsing | "last week" / "last month" / "last 3 days" parsed from natural language |
| `get_dag_runs` date filter | All adapters now support `start_date` cutoff for accurate windowed queries |
| NL-to-ORM query engine | LLM selects a query tool → ORM executes against Airflow DB → LLM formats answer |
| Widget injection | Flask Blueprint injects `widget.js` into all Airflow pages (floating AI button) |

---

## 1. Install Ollama

### Option A — Native (same machine as the backend)
Download from https://ollama.com and install.

### Option B — WSL2 (backend runs in WSL2, no admin access on Windows)

**Step 1:** Download the Linux binary via your Windows browser:
```
https://github.com/ollama/ollama/releases/latest
→ download: ollama-linux-amd64.tar.zst
```
If 7-Zip is available, extract it on Windows to get the `bin/ollama` binary.

**Step 2:** Copy binary into WSL2 and make it executable:
```bash
cp /mnt/c/Users/<your-username>/Downloads/bin/ollama ~/ollama
chmod +x ~/ollama
```

**Step 3:** Copy your existing Windows models to WSL2 (avoids re-downloading):
```bash
mkdir -p ~/.ollama
cp -r /mnt/c/Users/<your-username>/.ollama/models ~/.ollama/
```

**Step 4:** Start Ollama in WSL2:
```bash
~/ollama serve &
```

Verify it's running:
```bash
curl http://localhost:11434/api/tags
```

> **Note:** You must start `~/ollama serve` every time you open a new WSL2 session, before starting Airflow.

---

## 2. Pull a Model

```bash
~/ollama pull llama3.2          # 3.2B — recommended for structured output
~/ollama pull gemma3:270m       # 270M — fast but too small for JSON tasks
```

Check what's installed:
```bash
curl http://localhost:11434/api/tags
```

### Model recommendations

| Model | Size | Use case |
|---|---|---|
| `llama3.2:latest` | 3.2B / ~2GB | General questions, analytics — recommended |
| `gemma3:270m` | 270M / ~300MB | Quick factual answers only (not reliable for structured output) |
| `codellama:7b` | 7B / ~4GB | Code-related Airflow questions |

---

## 3. Configure `.env`

Add these lines to your `.env` file:

```env
# Enable Ollama — takes priority over LLM_API_KEY/LLM_BASE_URL
OLLAMA_ENABLED=true
OLLAMA_BASE_URL=http://localhost:11434
OLLAMA_DEFAULT_MODEL=llama3.2:latest

# Lower this if responses are too slow (CPU-only inference)
OLLAMA_MAX_TOKENS=1024
```

Leave `LLM_API_KEY` as-is (it is ignored when `OLLAMA_ENABLED=true`).

### If Airflow runs in WSL2 but Ollama is on Windows (not recommended)

You need Ollama to accept connections from WSL2:
- Set `OLLAMA_HOST=0.0.0.0:11434` as a Windows environment variable and restart Ollama
- Find the Windows host IP from WSL2: `cat /etc/resolv.conf | grep nameserver`
- Set `OLLAMA_BASE_URL=http://<that-ip>:11434` in your `.env`

The simpler approach is to install Ollama inside WSL2 (see Section 1 Option B).

---

## 4. Build the Widget (Airflow Page Injection)

To show the AI button on all Airflow pages:

```bash
cd frontend
npm install        # first time only
npm run build:widget
```

This outputs `backend/assistant_plugin/static/widget.js`.
Restart Airflow after building — the Flask Blueprint will inject the script automatically.

---

## 5. Restart Airflow

Restart the Airflow API server so it picks up the new `.env` settings.

Verify the models endpoint returns Ollama models:
```bash
curl http://localhost:8080/assistant/v1/models
```

Expected response:
```json
{
  "models": [
    {"id": "llama3.2:latest", "label": "llama3.2:latest"},
    {"id": "gemma3:270m",     "label": "gemma3:270m"}
  ],
  "default": "llama3.2:latest",
  "provider": "ollama",
  "ollama_reachable": true
}
```

---

## 6. Using the Assistant

Open the assistant at `http://localhost:8080/assistant/ui/` or click the floating AI button on any Airflow page.

### Model selector

The dropdown shows all locally installed Ollama models. Select the model before sending a message.

- Use `llama3.2:latest` for most questions
- Responses take 30–90 seconds on CPU-only machines — this is normal

---

## 7. What the Assistant Can Answer

### General questions (any page)

| Question | Intent routed |
|---|---|
| "Which version of Airflow are we using?" | `fact_lookup` |
| "What is our retry policy?" | `knowledge_qa` |
| "What best practices should I follow?" | `knowledge_qa` |

### DAG & run questions (navigate to a DAG page first)

| Question | Intent routed |
|---|---|
| "Why did this run fail?" | `run_investigation` |
| "Show me the error in the logs" | `log_analysis` |
| "What should I do to recover?" | `recommendation` |
| "Retry the failed task" | `safe_action` |

### Analytics (any page)

| Question | Intent routed | Time parsing |
|---|---|---|
| "Which DAGs failed last week?" | `cross_run_analytics` | 7 days |
| "How many runs failed last month?" | `cross_run_analytics` | 30 days |
| "Show unstable DAGs over the last 14 days" | `cross_run_analytics` | 14 days |
| "Failure trends over the last 3 months" | `cross_run_analytics` | 90 days |

### Direct database queries (requires `AIRFLOW_ADAPTER=orm`)

| Question | Query tool used |
|---|---|
| "Which DAG failed first today?" | `tool_first_failure_today` |
| "How many DAGs failed this week?" | `tool_failed_runs` |
| "What is currently running?" | `tool_currently_running` |
| "Slowest DAG runs this month" | `tool_slowest_runs` |
| "How many runs succeeded vs failed today?" | `tool_run_counts_by_state` |
| "Which tasks failed in dag `etl_sales`?" | `tool_task_failures` |
| "Summary for dag `etl_sales` this week" | `tool_dag_run_summary` |

---

## 8. How the NL-to-ORM Query Engine Works

When you ask a direct database question with `AIRFLOW_ADAPTER=orm`:

```
User: "Which DAG failed first today?"
         │
         ▼
[Step 1] LLM Tool Selection
  System prompt includes:
  - Airflow DB schema (DagRun, TaskInstance, DagModel fields)
  - 8 available query tools with descriptions and parameters
  - Current UTC time

  LLM responds:
  { "tool": "tool_first_failure_today", "params": {} }
         │
         ▼
[Step 2] ORM Query Execution
  AirflowOrmAdapter.tool_first_failure_today()
  → SELECT * FROM dag_run
    WHERE state = 'failed'
    AND start_date >= today_midnight_utc
    ORDER BY start_date ASC LIMIT 1
         │
         ▼
[Step 3] Answer Formatting
  LLM receives raw DB results + original question
  → "The first DAG to fail today was etl_sales_pipeline at 02:14 UTC"
```

---

## 9. Troubleshooting

### "Models unavailable" in the dropdown

- Confirm Ollama is running: `curl http://localhost:11434/api/tags`
- Check backend logs for the exact error (look for `Failed to fetch Ollama models`)
- If running Airflow in WSL2 and Ollama on Windows — see Section 3 for host IP setup

### Slow responses

- CPU-only inference is slow. Lower `OLLAMA_MAX_TOKENS` to 512 for faster replies
- `gemma3:270m` is faster but unreliable for structured questions — use `llama3.2:latest`

### "APIConnectionError: Connection error"

- Ollama is not running or not reachable at `OLLAMA_BASE_URL`
- If in WSL2: start Ollama with `~/ollama serve &` before starting Airflow
- If Docker: use `http://host.docker.internal:11434` as `OLLAMA_BASE_URL`

### "ORM adapter required"

- Direct DB queries require `AIRFLOW_ADAPTER=orm` in `.env`
- With `mock` or `rest`, these queries are not available

### "Partial result — context required" on nav page

- Some questions need DAG context (run investigation, log analysis, safe actions)
- Navigate to a specific DAG or DAG run page first, then ask

### Widget not appearing on Airflow pages

- Run `npm run build:widget` in the `frontend/` directory
- Restart Airflow after building
- Check browser console for script load errors

---

## 10. Keeping Ollama Running

Ollama does not auto-start in WSL2. Add this to your WSL2 startup routine:

```bash
# Add to ~/.bashrc or start manually before launching Airflow
~/ollama serve > /tmp/ollama.log 2>&1 &
```

Or start Airflow with a helper script that starts Ollama first:

```bash
#!/bin/bash
~/ollama serve &
sleep 2
airflow standalone
```
