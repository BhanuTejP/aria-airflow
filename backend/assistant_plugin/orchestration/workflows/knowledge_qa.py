from __future__ import annotations

from assistant_plugin.models.requests import PageContext
from assistant_plugin.models.responses import (
    Citation, EvidenceItem, KnowledgeAnswerResponse, PartialResponse,
)
from assistant_plugin.orchestration.confidence_scorer import ConfidenceScorer
from assistant_plugin.orchestration.output_validator import StructuredOutputValidator
from assistant_plugin.orchestration.prompt_assembler import PromptAssembler
from assistant_plugin.orchestration.workflows.base import BaseWorkflow
from assistant_plugin.services.knowledge_service import KnowledgeService


class KnowledgeQAWorkflow(BaseWorkflow):
    def __init__(
        self,
        knowledge_service: KnowledgeService,
        llm_service,
        prompt_assembler: PromptAssembler,
        output_validator: StructuredOutputValidator,
        confidence_scorer: ConfidenceScorer,
        model: str = "",
    ) -> None:
        super().__init__(llm_service, prompt_assembler, output_validator, confidence_scorer, model=model)
        self._knowledge_svc = knowledge_service

    async def execute(
        self, message: str, page_context: PageContext, session_id: str, history: list[dict]
    ) -> KnowledgeAnswerResponse | PartialResponse:
        completed: list[str] = []
        try:
            results = await self._knowledge_svc.search_runbooks(message, limit=3)
            completed.append("knowledge_retrieval")

            context_data = {
                "retrieved_documents": [
                    {"title": r.title, "source": r.source, "excerpt": r.excerpt}
                    for r in results
                ],
            }
            evidence = [
                EvidenceItem(fact=f"Retrieved {len(results)} documents from knowledge base", source="knowledge_service")
            ]

            raw = await self._llm.call_summary(intent="knowledge_qa", context=context_data, user_message=message, history=history, model=self._model)
            completed.append("llm_call")
            parsed = raw if isinstance(raw, dict) else self._validator.parse_or_repair(str(raw), "knowledge_qa")
            confidence = self._scorer.score(parsed, evidence)

            citations = [Citation(title=r.title, source=r.source, excerpt=r.excerpt) for r in results]

            return KnowledgeAnswerResponse(
                summary=parsed.get("summary", ""),
                answer=parsed.get("answer", ""),
                confidence=confidence if results else "low",
                evidence=evidence,
                citations=citations,
                source_documents=[r.source for r in results],
                follow_up_questions=parsed.get("follow_up_questions", []),
            )
        except Exception as exc:
            return self._error_partial(exc, completed)
