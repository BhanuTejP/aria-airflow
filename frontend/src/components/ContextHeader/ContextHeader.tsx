import type { PageContext } from '../../types/context';

interface Props {
  context: PageContext;
}

export function ContextHeader({ context }: Props) {
  const { dag_id, dag_run_id, task_id } = context;
  if (!dag_id && !dag_run_id && !task_id) return null;

  return (
    <div
      style={{
        padding: '6px 12px',
        borderBottom: '1px solid var(--color-border)',
        fontSize: 11,
        color: 'var(--color-text-muted)',
        display: 'flex',
        alignItems: 'center',
        gap: 4,
        overflow: 'hidden',
        whiteSpace: 'nowrap',
        textOverflow: 'ellipsis',
      }}
    >
      {dag_id && <span>{dag_id}</span>}
      {dag_run_id && <><span style={{ opacity: 0.4 }}>·</span><span>{dag_run_id.slice(-16)}</span></>}
      {task_id && <><span style={{ opacity: 0.4 }}>·</span><span>{task_id}</span></>}
    </div>
  );
}
