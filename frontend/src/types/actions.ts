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

export interface ActionProgressTarget {
  dag_id: string;
  run_id: string;
  succeeded: string[];
  in_progress: string[];
  still_failed: string[];
  unknown: string[];
  run_state: string | null;
}

/** One progress frame streamed from GET /chat/actions/stream while the background
 *  poller tracks an executed action toward its outcome. */
export interface ActionProgressEvent {
  attempt: number;
  done: boolean;
  targets: ActionProgressTarget[];
  summary: string;
}
