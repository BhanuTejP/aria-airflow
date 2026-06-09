import type { Citation } from '../../types/responses';
import { useUISettings } from '../../hooks/useUISettings';

interface Props {
  citations: Citation[];
}

export function CitationsSection({ citations }: Props) {
  const { settings } = useUISettings();
  if (!settings.showCitations || !citations.length) return null;
  return (
    <details style={{ marginTop: 10 }}>
      <summary style={{ fontSize: 12, cursor: 'pointer', color: 'var(--color-text-muted)' }}>
        Citations ({citations.length})
      </summary>
      <ul style={{ margin: '6px 0 0 0', paddingLeft: 16, fontSize: 12 }}>
        {citations.map((c, i) => (
          <li key={i} style={{ marginBottom: 4 }}>
            <strong>{c.title}</strong>
            {c.source && (
              <span style={{ color: 'var(--color-text-muted)', marginLeft: 6 }}>— {c.source}</span>
            )}
            {c.excerpt && (
              <div style={{ fontSize: 11, color: 'var(--color-text-muted)', marginTop: 2 }}>
                {c.excerpt}
              </div>
            )}
          </li>
        ))}
      </ul>
    </details>
  );
}
