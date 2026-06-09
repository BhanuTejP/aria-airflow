import type { EvidenceItem } from '../../types/responses';
import { useUISettings } from '../../hooks/useUISettings';

interface Props {
  evidence: EvidenceItem[];
}

export function EvidenceSection({ evidence }: Props) {
  const { settings } = useUISettings();
  if (!settings.showEvidence || !evidence.length) return null;
  return (
    <details style={{ marginTop: 10 }} open={settings.autoExpandEvidence}>
      <summary style={{ fontSize: 12, cursor: 'pointer', color: 'var(--color-text-muted)' }}>
        Evidence ({evidence.length})
      </summary>
      <ul style={{ margin: '6px 0 0 0', paddingLeft: 16, fontSize: 12 }}>
        {evidence.map((e, i) =>
          e.detail ? (
            <li key={i} style={{ marginBottom: 6 }}>
              <details>
                <summary style={{ cursor: 'pointer' }}>
                  <em>{e.source}:</em> {e.fact}
                </summary>
                <pre
                  style={{
                    margin: '6px 0 0 0',
                    padding: '8px 10px',
                    background: 'var(--color-bg-secondary, #f5f5f5)',
                    borderRadius: 4,
                    fontSize: 11,
                    overflowX: 'auto',
                    whiteSpace: 'pre-wrap',
                    wordBreak: 'break-word',
                    maxHeight: 300,
                    overflowY: 'auto',
                  }}
                >
                  {e.detail}
                </pre>
              </details>
            </li>
          ) : (
            <li key={i}>
              <em>{e.source}:</em> {e.fact}
            </li>
          )
        )}
      </ul>
    </details>
  );
}
