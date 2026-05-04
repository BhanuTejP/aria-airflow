import type { PageType } from '../../types/context';

interface QuickAction {
  label: string;
  message: string;
}

const ACTIONS: Record<PageType, QuickAction[]> = {
  nav: [
    { label: 'Show unstable DAGs', message: 'Which DAGs are most unstable in the last 14 days?' },
    { label: 'Top failing tasks', message: 'Which tasks fail most frequently?' },
  ],
  dag: [
    { label: 'Explain DAG', message: 'What does this DAG do?' },
    { label: 'Frequent failures', message: 'Show common failure patterns for this DAG' },
    { label: 'Recommend next step', message: 'What should I do next?' },
  ],
  dag_run: [
    { label: 'Explain failure', message: 'Why did this DAG run fail?' },
    { label: 'Compare with last success', message: 'What changed from the last successful run?' },
    { label: 'Recommend recovery', message: 'What is the safest recovery path?' },
  ],
  task: [
    { label: 'Summarize logs', message: 'Summarize the logs for this task' },
    { label: 'Classify error', message: 'What error is in this task log?' },
  ],
  task_instance: [
    { label: 'Summarize logs', message: 'Summarize the logs for this task instance' },
    { label: 'Retry task', message: 'Retry this failed task' },
  ],
};

interface Props {
  pageType: PageType;
  onAction: (message: string) => void;
}

export function QuickActionsBar({ pageType, onAction }: Props) {
  const actions = ACTIONS[pageType] ?? [];
  if (!actions.length) return null;
  return (
    <div
      style={{
        display: 'flex',
        flexWrap: 'wrap',
        gap: 6,
        padding: '8px 12px',
        borderBottom: '1px solid var(--color-border)',
      }}
    >
      {actions.map((a) => (
        <button
          key={a.label}
          onClick={() => onAction(a.message)}
          style={{
            padding: '4px 10px',
            fontSize: 12,
            border: '1px solid var(--color-border)',
            borderRadius: 4,
            background: 'transparent',
            cursor: 'pointer',
            color: 'var(--color-text)',
            whiteSpace: 'nowrap',
          }}
        >
          {a.label}
        </button>
      ))}
    </div>
  );
}
