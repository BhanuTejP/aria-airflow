from __future__ import annotations

import re

_REDACT_LABEL = "[REDACTED]"

_PATTERNS: list[re.Pattern[str]] = [
    re.compile(r"AKIA[0-9A-Z]{16}", re.ASCII),
    re.compile(r"(?i)(aws_secret_access_key|secret_key)\s*[=:]\s*\S+"),
    re.compile(r"Bearer\s+[A-Za-z0-9\-._~+/]+=*", re.ASCII),
    re.compile(r"ey[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}"),
    re.compile(r"(?i)(password|passwd|pwd|secret|token|api[-_]?key)\s*[=:]\s*\S+"),
    re.compile(
        r"(?i)(postgresql|mysql|mongodb|redis|amqp|sqlite)\+?\w*://"
        r"[^:@\s]+:[^@\s]+@[^\s]+"
    ),
    re.compile(r"(?i)(key|token|secret|credential)\s*=\s*[A-Za-z0-9+/]{20,}={0,2}"),
]


class SecretsRedactor:
    def redact(self, text: str) -> str:
        result, _ = self.redact_with_count(text)
        return result

    def redact_with_count(self, text: str) -> tuple[str, int]:
        count = 0
        result = text
        for pattern in _PATTERNS:
            new_result, n = pattern.subn(_REDACT_LABEL, result)
            count += n
            result = new_result
        return result, count
