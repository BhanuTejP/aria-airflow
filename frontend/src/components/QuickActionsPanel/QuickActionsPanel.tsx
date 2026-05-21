import { useState, useRef } from 'react';
import './QuickActionsPanel.css';

interface QuickAction {
  label: string;
  message: string;
  needsDagId?: boolean;
}

interface ActionGroup {
  title: string;
  actions: QuickAction[];
}

const GROUPS: ActionGroup[] = [
  {
    title: 'Health',
    actions: [
      { label: 'Show unstable DAGs', message: 'Which DAGs are most unstable in the last 14 days?' },
      { label: 'Worker health summary', message: 'Give me a summary of worker health and slot pool usage' },
      { label: 'DAGs missing SLAs', message: 'Which DAGs are missing SLA definitions?' },
    ],
  },
  {
    title: 'Failures',
    actions: [
      { label: 'Recent failures', message: 'Show DAG runs that failed in the last 24 hours' },
      { label: 'Failures + root cause', message: 'Did any DAGs fail in the last 24 hours? If yes, what is the reason for the failure?' },
      { label: 'Top failing tasks', message: 'Which tasks fail most frequently?' },
      { label: 'Retry storms', message: 'Which tasks are retrying excessively?' },
      { label: 'Upstream dependency failures', message: 'Show upstream_failed task instances for', needsDagId: true },
    ],
  },
  {
    title: 'Performance',
    actions: [
      { label: 'Long-running tasks', message: 'Which tasks are taking longer than usual?' },
      { label: 'Queue delays', message: 'Which tasks have been queued the longest?' },
      { label: 'Slowest DAGs today', message: 'Which DAGs had the slowest run times today?' },
    ],
  },
  {
    title: 'Debugging',
    actions: [
      { label: 'Explain this error log', message: 'Explain the error log for', needsDagId: true },
      { label: 'What changed before failures?', message: 'What changed before recent failures for', needsDagId: true },
      { label: 'Compare failed vs successful run', message: 'Compare a failed vs successful run for', needsDagId: true },
    ],
  },
];

interface Props {
  onAction: (message: string) => void;
  compact?: boolean;
}

export function QuickActionsPanel({ onAction, compact = false }: Props) {
  const [activeAction, setActiveAction] = useState<QuickAction | null>(null);
  const [dagId, setDagId] = useState('');
  const inputRef = useRef<HTMLInputElement>(null);

  const handleChipClick = (action: QuickAction) => {
    if (!action.needsDagId) {
      onAction(action.message);
      return;
    }
    if (activeAction?.label === action.label) {
      setActiveAction(null);
      setDagId('');
    } else {
      setActiveAction(action);
      setDagId('');
      setTimeout(() => inputRef.current?.focus(), 0);
    }
  };

  const handleSubmit = () => {
    if (!activeAction || !dagId.trim()) return;
    onAction(`${activeAction.message} dag_id: ${dagId.trim()}`);
    setActiveAction(null);
    setDagId('');
  };

  return (
    <div className={`qap${compact ? ' qap--compact' : ' qap--full'}`}>
      <p className="qap__hint">Ask a question or pick a quick action below.</p>
      <div className="qap__grid">
        {GROUPS.map((group) => (
          <div key={group.title} className="qap__group">
            <div className="qap__group-title">{group.title}</div>
            <div className="qap__chips">
              {group.actions.map((action) => (
                <button
                  key={action.label}
                  className={`qap__chip${activeAction?.label === action.label ? ' qap__chip--active' : ''}`}
                  onClick={() => handleChipClick(action)}
                >
                  {action.label}
                  {action.needsDagId && <span className="qap__chip-dag">dag</span>}
                </button>
              ))}
            </div>
          </div>
        ))}
      </div>
      {activeAction && (
        <div className="qap__dag-row">
          <span className="qap__dag-label">dag_id:</span>
          <input
            ref={inputRef}
            className="qap__dag-input"
            value={dagId}
            onChange={(e) => setDagId(e.target.value)}
            onKeyDown={(e) => e.key === 'Enter' && handleSubmit()}
            placeholder="e.g. my_etl_dag"
            autoComplete="off"
            spellCheck={false}
          />
          <button className="qap__dag-send" onClick={handleSubmit} disabled={!dagId.trim()}>
            →
          </button>
        </div>
      )}
    </div>
  );
}
