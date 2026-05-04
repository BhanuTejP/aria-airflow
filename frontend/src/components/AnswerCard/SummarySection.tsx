import type { ConfidenceLevel } from '../../types/responses';

const CONFIDENCE_COLOR: Record<ConfidenceLevel, string> = {
  high: 'var(--color-success)',
  medium: 'var(--color-warning)',
  low: 'var(--color-error)',
  not_applicable: 'var(--color-text-muted)',
};

interface Props {
  summary: string;
  answer: string;
  confidence: ConfidenceLevel;
}

export function SummarySection({ summary, answer, confidence }: Props) {
  return (
    <div>
      <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginBottom: 8 }}>
        <strong style={{ fontSize: 14 }}>{summary}</strong>
        <span
          style={{
            fontSize: 11,
            color: CONFIDENCE_COLOR[confidence],
            border: `1px solid ${CONFIDENCE_COLOR[confidence]}`,
            borderRadius: 3,
            padding: '1px 5px',
          }}
        >
          {confidence}
        </span>
      </div>
      <p style={{ fontSize: 13, margin: 0, lineHeight: 1.6, whiteSpace: 'pre-wrap' }}>{answer}</p>
    </div>
  );
}
