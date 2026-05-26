from __future__ import annotations

from aria_plugin.models.responses import ConfidenceLevel, EvidenceItem


class ConfidenceScorer:
    def score(self, llm_output: dict, evidence: list[EvidenceItem]) -> str:
        llm_conf = llm_output.get("confidence", "low")
        if not evidence:
            return ConfidenceLevel.LOW.value
        if len(evidence) == 1 and llm_conf == "high":
            return ConfidenceLevel.MEDIUM.value
        # Upgrade low → medium when actual log content was retrieved; the LLM had
        # real evidence to reason from, even if it expressed residual uncertainty.
        has_log_content = any(e.source == "log" and e.detail for e in evidence)
        if llm_conf == "low" and has_log_content:
            return ConfidenceLevel.MEDIUM.value
        return llm_conf if llm_conf in ("high", "medium", "low") else ConfidenceLevel.LOW.value
