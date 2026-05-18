from __future__ import annotations

import re


def slugify(text: str) -> str:
    text = text.lower().strip()
    text = re.sub(r"[^\w\s-]", "", text)
    return re.sub(r"[\s_-]+", "-", text)


def truncate(text: str, max_length: int, suffix: str = "...") -> str:
    if len(text) <= max_length:
        return text
    return text[: max_length - len(suffix)] + suffix


def extract_dag_id_from_url(url_path: str) -> str | None:
    match = re.search(r"/dags/([^/]+)", url_path)
    return match.group(1) if match else None


def extract_run_id_from_url(url_path: str) -> str | None:
    match = re.search(r"/dagRuns/([^/]+)", url_path)
    if not match:
        match = re.search(r"/runs/([^/]+)", url_path)
    return match.group(1) if match else None
