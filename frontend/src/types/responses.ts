export type ResponseType =
  | 'fact_answer'
  | 'run_investigation'
  | 'log_analysis'
  | 'analytics_summary'
  | 'recommendation'
  | 'knowledge_answer'
  | 'action_plan'
  | 'confirmation_required'
  | 'permission_denied'
  | 'partial_response'
  | 'error';

export type ConfidenceLevel = 'high' | 'medium' | 'low' | 'not_applicable';

export interface EvidenceItem {
  fact: string;
  source: string;
  detail?: string;
}

export interface EntityRef {
  type: string;
  id: string;
  display_name: string;
}

export interface Recommendation {
  text: string;
  priority: 'high' | 'medium' | 'low';
  rationale: string;
}

export interface SafeActionSpec {
  action_type: string;
  label: string;
  description: string;
  requires_confirmation: boolean;
}

export interface Citation {
  title: string;
  source: string;
  excerpt?: string;
}

export interface DebugMetadata {
  model_used?: string;
  latency_ms?: number;
  prompt_tokens?: number;
  completion_tokens?: number;
  services_called: string[];
  redactions_applied: number;
  intent?: string;
}

export interface BaseResponse {
  response_type: ResponseType;
  summary: string;
  answer: string;
  confidence: ConfidenceLevel;
  evidence: EvidenceItem[];
  entities: EntityRef[];
  recommendations: Recommendation[];
  safe_actions: SafeActionSpec[];
  follow_up_questions: string[];
  citations: Citation[];
  debug_metadata?: DebugMetadata;
  /** Set when a background action poller is tracking this turn's executed action.
   *  Subscribe to GET /chat/actions/stream?session_id=<this> for live progress. */
  action_stream_session?: string | null;
}

export interface FailedTaskSummary {
  task_id: string;
  try_number: number;
  state: string;
  duration_seconds?: number;
}

export interface LogSnippet {
  task_id: string;
  try_number: number;
  content: string;
  extracted_at: string;
}

export interface RunInvestigationResponse extends BaseResponse {
  response_type: 'run_investigation';
  dag_id: string;
  dag_run_id: string;
  failed_tasks: FailedTaskSummary[];
  likely_root_cause: string;
  probable_failure_category: string;
  resolution_steps: string[];
  supporting_log_snippets: LogSnippet[];
}

export interface AnalyticsSummaryResponse extends BaseResponse {
  response_type: 'analytics_summary';
  time_window_days: number;
  ranked_entities: Array<{ entity_id: string; rank: number; score: number; label: string; detail: string }>;
  trend_direction: 'improving' | 'degrading' | 'stable';
  dominant_failure_patterns: string[];
}

export interface DryRunPlan {
  affected_dag_id: string;
  affected_run_id: string;
  affected_task_ids: string[];
  action_description: string;
  estimated_impact: string;
  is_reversible: boolean;
}

export interface ActionPlanResponse extends BaseResponse {
  response_type: 'action_plan';
  action_type: string;
  dry_run_plan: DryRunPlan;
  required_confirmation: boolean;
  confirmation_token: string;
  rollback_guidance?: string;
}

export interface ConfirmationRequiredResponse extends BaseResponse {
  response_type: 'confirmation_required';
  pending_action: ActionPlanResponse;
  expires_at: string;
}

export interface PermissionDeniedResponse extends BaseResponse {
  response_type: 'permission_denied';
  required_permission: string;
  user_roles: string[];
}

export interface PartialResponse extends BaseResponse {
  response_type: 'partial_response';
  completed_steps: string[];
  failed_step: string;
}

export interface ErrorResponse extends BaseResponse {
  response_type: 'error';
  error_code: string;
  detail: string;
}

export type AssistantResponse =
  | BaseResponse
  | RunInvestigationResponse
  | AnalyticsSummaryResponse
  | ActionPlanResponse
  | ConfirmationRequiredResponse
  | PermissionDeniedResponse
  | PartialResponse
  | ErrorResponse;
