export type PageType = 'nav' | 'dag' | 'dag_run' | 'task' | 'task_instance';

export interface PageContext {
  page_type: PageType;
  dag_id?: string;
  dag_run_id?: string;
  task_id?: string;
  try_number?: number;
  map_index?: number;
}

export function parsePageContextFromUrl(): PageContext {
  const path = window.location.pathname;
  const dagMatch = path.match(/\/dags\/([^/]+)/);
  const runMatch = path.match(/\/dagRuns\/([^/]+)/) || path.match(/\/runs\/([^/]+)/);
  const taskMatch = path.match(/\/tasks\/([^/]+)/);

  const dag_id = dagMatch?.[1];
  const dag_run_id = runMatch?.[1];
  const task_id = taskMatch?.[1];

  let page_type: PageType = 'nav';
  if (task_id) page_type = 'task_instance';
  else if (dag_run_id) page_type = 'dag_run';
  else if (dag_id) page_type = 'dag';

  return { page_type, dag_id, dag_run_id, task_id };
}
