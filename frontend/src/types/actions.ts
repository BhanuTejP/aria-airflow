export interface ActionDryRunRequest {
  action_type: 'retry_failed' | 'clear_downstream' | 'trigger_dag';
  dag_id: string;
  dag_run_id: string;
  task_ids: string[];
  session_id: string;
}

export interface ActionConfirmRequest {
  confirmation_token: string;
  session_id: string;
}

export interface ActionResult {
  success: boolean;
  action_type: string;
  dag_id: string;
  run_id: string;
  task_ids: string[];
}
