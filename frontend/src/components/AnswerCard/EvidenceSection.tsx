import type { EvidenceItem } from '../../types/responses';

interface Props {
  evidence: EvidenceItem[];
}

export function EvidenceSection({ evidence }: Props) {
  if (!evidence.length) return null;
  return (
    <details style={{ marginTop: 10 }}>
      <summary
        style={{ fontSize: 12, cursor: 'pointer', color: 'var(--color-text-muted)' }}
      >
        Evidence ({evidence.length})
      </summary>
      <ul style={{ margin: '6px 0 0 0', paddingLeft: 16, fontSize: 12 }}>
        {evidence.map((e, i) => (
          <li key={i}>
            <em>{e.source}:</em> {e.fact}
          </li>
        ))}
      </ul>
    </details>
  );
}
