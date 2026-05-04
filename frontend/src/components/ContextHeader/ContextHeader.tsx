import type { PageContext } from '../../types/context';

interface Props {
  context: PageContext;
}

export function ContextHeader({ context }: Props) {
  return (
    <div
      style={{
        padding: '8px 12px',
        borderBottom: '1px solid var(--color-border)',
        fontSize: 12,
        color: 'var(--color-text-muted)',
      }}
    >
      <strong style={{ textTransform: 'uppercase', letterSpacing: 1 }}>{context.page_type}</strong>
      {context.dag_id && <span> · {context.dag_id}</span>}
      {context.dag_run_id && <span> · {context.dag_run_id.slice(-16)}</span>}
      {context.task_id && <span> · {context.task_id}</span>}
    </div>
  );
}
