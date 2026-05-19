interface QuickAction {
  label: string;
  message: string;
}

const ACTIONS: QuickAction[] = [
  { label: 'Show unstable DAGs', message: 'Which DAGs are most unstable in the last 14 days?' },
  { label: 'Top failing tasks', message: 'Which tasks fail most frequently?' },
  { label: 'Recent failures', message: 'Show me DAG runs that failed in the last 24 hours' },
  { label: 'Long-running tasks', message: 'Which tasks are taking longer than usual?' },
];

interface Props {
  onAction: (message: string) => void;
}

export function QuickActionsBar({ onAction }: Props) {
  return (
    <div
      style={{
        flexShrink: 0,
        display: 'flex',
        flexWrap: 'wrap',
        gap: 6,
        padding: '8px 12px',
        borderBottom: '1px solid var(--color-border)',
      }}
    >
      {ACTIONS.map((a) => (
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
