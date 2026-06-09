import type { ConfidenceLevel } from '../../types/responses';
import { Markdown } from '../Markdown/Markdown';
import { useUISettings } from '../../hooks/useUISettings';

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
  const { settings } = useUISettings();
  return (
    <div>
      <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginBottom: 8 }}>
        <strong style={{ fontSize: 14 }}>{summary}</strong>
        {settings.showConfidence && confidence !== 'not_applicable' && (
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
        )}
      </div>
      <Markdown>{answer}</Markdown>
    </div>
  );
}
