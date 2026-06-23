from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Annotated, Any, Literal, Union

from pydantic import BaseModel, ConfigDict, Field


class ResponseType(str, Enum):
    FACT_ANSWER = "fact_answer"
    RUN_INVESTIGATION = "run_investigation"
    LOG_ANALYSIS = "log_analysis"
    ANALYTICS_SUMMARY = "analytics_summary"
    RECOMMENDATION = "recommendation"
    KNOWLEDGE_ANSWER = "knowledge_answer"
    ACTION_PLAN = "action_plan"
    CONFIRMATION_REQUIRED = "confirmation_required"
    PERMISSION_DENIED = "permission_denied"
    PARTIAL_RESPONSE = "partial_response"
    ERROR = "error"


class ConfidenceLevel(str, Enum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    NOT_APPLICABLE = "not_applicable"


class EvidenceItem(BaseModel):
    fact: str
    source: str
    detail: str | None = None  # multiline content (e.g. log snippet) rendered as code block


class EntityRef(BaseModel):
    type: str
    id: str
    display_name: str


class Recommendation(BaseModel):
    text: str
    priority: str
    rationale: str


class AlternativeConsidered(BaseModel):
    action: str
    reason_not_chosen: str


class SafeActionSpec(BaseModel):
    action_type: str
    label: str
    description: str
    requires_confirmation: bool = True


class Citation(BaseModel):
    title: str
    source: str
    excerpt: str | None = None


class DebugMetadata(BaseModel):
    model_used: str | None = None
    latency_ms: float | None = None
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    services_called: list[str] = Field(default_factory=list)
    redactions_applied: int = 0
    validation_repair_attempted: bool = False
    intent: str | None = None
    routing_source: str | None = None
    routing_confidence: float | None = None


class BaseAssistantResponse(BaseModel):
    model_config = ConfigDict(use_enum_values=True)

    response_type: ResponseType
    summary: str
    answer: str
    confidence: ConfidenceLevel = ConfidenceLevel.NOT_APPLICABLE
    evidence: list[EvidenceItem] = Field(default_factory=list)
    entities: list[EntityRef] = Field(default_factory=list)
    recommendations: list[Recommendation] = Field(default_factory=list)
    safe_actions: list[SafeActionSpec] = Field(default_factory=list)
    follow_up_questions: list[str] = Field(default_factory=list)
    citations: list[Citation] = Field(default_factory=list)
    debug_metadata: DebugMetadata | None = None
    # Set when a background action poller is tracking this turn's executed action;
    # the client subscribes to GET /chat/actions/stream?session_id=<this> for live progress.
    action_stream_session: str | None = None


class FailedTaskSummary(BaseModel):
    task_id: str
    try_number: int
    state: str
    duration_seconds: float | None = None


class LogSnippet(BaseModel):
    task_id: str
    try_number: int
    content: str
    extracted_at: str = ""


class FactAnswerResponse(BaseAssistantResponse):
    response_type: Literal[ResponseType.FACT_ANSWER] = ResponseType.FACT_ANSWER
    query_rows: list[dict] = Field(default_factory=list)


class RunInvestigationResponse(BaseAssistantResponse):
    response_type: Literal[ResponseType.RUN_INVESTIGATION] = ResponseType.RUN_INVESTIGATION
    dag_id: str
    dag_run_id: str
    failed_tasks: list[FailedTaskSummary] = Field(default_factory=list)
    likely_root_cause: str = ""
    probable_failure_category: str = "unknown"
    resolution_steps: list[str] = Field(default_factory=list)
    supporting_log_snippets: list[LogSnippet] = Field(default_factory=list)
    # Exact per-DAG remediation targets ({dag_id, run_id, task_ids}) for the agentic
    # approval workflow — preserves the (dag_id, run_id) grouping that failed_tasks flattens.
    action_targets: list[dict] = Field(default_factory=list)


class LogAnalysisResponse(BaseAssistantResponse):
    response_type: Literal[ResponseType.LOG_ANALYSIS] = ResponseType.LOG_ANALYSIS
    detected_patterns: list[str] = Field(default_factory=list)
    error_classification: str = ""
    stack_trace_summary: str = ""


class RankedEntity(BaseModel):
    entity_id: str
    entity_type: str
    rank: int
    score: float
    label: str
    detail: str


class AnalyticsSummaryResponse(BaseAssistantResponse):
    response_type: Literal[ResponseType.ANALYTICS_SUMMARY] = ResponseType.ANALYTICS_SUMMARY
    time_window_days: int = 30
    ranked_entities: list[RankedEntity] = Field(default_factory=list)
    trend_direction: str = "stable"
    dominant_failure_patterns: list[str] = Field(default_factory=list)


class RecommendationResponse(BaseAssistantResponse):
    response_type: Literal[ResponseType.RECOMMENDATION] = ResponseType.RECOMMENDATION
    decision_rationale: str = ""
    alternatives_considered: list[AlternativeConsidered] = Field(default_factory=list)


class KnowledgeAnswerResponse(BaseAssistantResponse):
    response_type: Literal[ResponseType.KNOWLEDGE_ANSWER] = ResponseType.KNOWLEDGE_ANSWER
    source_documents: list[str] = Field(default_factory=list)


class DryRunPlan(BaseModel):
    affected_dag_id: str
    affected_run_id: str
    affected_task_ids: list[str]
    action_description: str
    estimated_impact: str
    is_reversible: bool


class ActionPlanResponse(BaseAssistantResponse):
    response_type: Literal[ResponseType.ACTION_PLAN] = ResponseType.ACTION_PLAN
    action_type: str
    dry_run_plan: DryRunPlan
    required_confirmation: bool = True
    impacted_entities: list[EntityRef] = Field(default_factory=list)
    rollback_guidance: str | None = None
    confirmation_token: str = ""


class ConfirmationRequiredResponse(BaseAssistantResponse):
    response_type: Literal[ResponseType.CONFIRMATION_REQUIRED] = ResponseType.CONFIRMATION_REQUIRED
    pending_action: ActionPlanResponse
    expires_at: datetime


class PermissionDeniedResponse(BaseAssistantResponse):
    response_type: Literal[ResponseType.PERMISSION_DENIED] = ResponseType.PERMISSION_DENIED
    required_permission: str
    user_roles: list[str] = Field(default_factory=list)


class PartialResponse(BaseAssistantResponse):
    response_type: Literal[ResponseType.PARTIAL_RESPONSE] = ResponseType.PARTIAL_RESPONSE
    completed_steps: list[str] = Field(default_factory=list)
    failed_step: str = ""
    deterministic_data: dict[str, Any] = Field(default_factory=dict)


class ErrorResponse(BaseAssistantResponse):
    response_type: Literal[ResponseType.ERROR] = ResponseType.ERROR
    error_code: str
    detail: str


AssistantResponse = Annotated[
    Union[
        FactAnswerResponse,
        RunInvestigationResponse,
        LogAnalysisResponse,
        AnalyticsSummaryResponse,
        RecommendationResponse,
        KnowledgeAnswerResponse,
        ActionPlanResponse,
        ConfirmationRequiredResponse,
        PermissionDeniedResponse,
        PartialResponse,
        ErrorResponse,
    ],
    Field(discriminator="response_type"),
]

_RESPONSE_TYPE_MAP = {
    ResponseType.FACT_ANSWER: FactAnswerResponse,
    ResponseType.RUN_INVESTIGATION: RunInvestigationResponse,
    ResponseType.LOG_ANALYSIS: LogAnalysisResponse,
    ResponseType.ANALYTICS_SUMMARY: AnalyticsSummaryResponse,
    ResponseType.RECOMMENDATION: RecommendationResponse,
    ResponseType.KNOWLEDGE_ANSWER: KnowledgeAnswerResponse,
    ResponseType.ACTION_PLAN: ActionPlanResponse,
    ResponseType.CONFIRMATION_REQUIRED: ConfirmationRequiredResponse,
    ResponseType.PERMISSION_DENIED: PermissionDeniedResponse,
    ResponseType.PARTIAL_RESPONSE: PartialResponse,
    ResponseType.ERROR: ErrorResponse,
}


def parse_assistant_response(data: dict[str, Any]) -> BaseAssistantResponse:
    rt = ResponseType(data.get("response_type", "error"))
    cls = _RESPONSE_TYPE_MAP.get(rt, ErrorResponse)
    return cls.model_validate(data)
