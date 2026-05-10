# Security Policy

## Supported Versions

| Version | Supported |
|---------|-----------|
| 0.1.x   | ✅ Yes    |

## Reporting a Vulnerability

**Please do not open a public GitHub issue for security vulnerabilities.**

Email the maintainer at **bhanutej.pothireddy@gmail.com** with:

- A description of the vulnerability
- Steps to reproduce
- Potential impact
- Any suggested fix (optional)

You will receive a response within 48 hours. If the vulnerability is confirmed, a patch will be released as quickly as possible and you will be credited in the release notes (unless you prefer to remain anonymous).

## Security Design Notes

ARIA includes several built-in security controls:

- **Secrets redaction** — LLM context and log excerpts are scrubbed for passwords, API keys, and tokens before being sent to any LLM provider
- **RBAC** — Action endpoints (trigger, retry, clear) check Airflow role permissions before executing
- **Confirmation tokens** — Destructive actions require a one-time token that expires in 5 minutes
- **Audit log** — All actions are recorded with user, timestamp, and outcome
- **No data retention** — ARIA does not store conversation data outside of the configured session backend (in-memory by default)
