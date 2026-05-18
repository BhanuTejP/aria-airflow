from __future__ import annotations

import re
from dataclasses import dataclass, field

_TRACEBACK_START = re.compile(r"^Traceback \(most recent call last\)", re.MULTILINE)
_EXCEPTION_LINE = re.compile(r"^\w+Error:|^\w+Exception:", re.MULTILINE)
_TIMEOUT_PATTERN = re.compile(r"timeout|time.?limit|SIGTERM|signal 15", re.IGNORECASE)
_CONNECTION_PATTERN = re.compile(r"connection refused|could not connect|connection error|unreachable", re.IGNORECASE)


@dataclass
class ParsedLog:
    has_traceback: bool = False
    exception_types: list[str] = field(default_factory=list)
    is_timeout: bool = False
    is_connection_error: bool = False
    error_lines: list[str] = field(default_factory=list)


def parse_log(log: str) -> ParsedLog:
    result = ParsedLog()
    result.has_traceback = bool(_TRACEBACK_START.search(log))
    result.exception_types = [m.group(0).rstrip(":") for m in _EXCEPTION_LINE.finditer(log)]
    result.is_timeout = bool(_TIMEOUT_PATTERN.search(log))
    result.is_connection_error = bool(_CONNECTION_PATTERN.search(log))
    result.error_lines = [
        line for line in log.splitlines()
        if re.search(r"ERROR|CRITICAL|Exception|Error:", line, re.IGNORECASE)
    ]
    return result
