import type { Recommendation } from '../../types/responses';
import { useUISettings } from '../../hooks/useUISettings';

const PRIORITY_COLOR: Record<'high' | 'medium' | 'low', string> = {
  high: 'var(--color-error)',
  medium: 'var(--color-warning)',
  low: 'var(--color-text-muted)',
};

interface Props {
  recommendations: Recommendation[];
}

export function RecommendationsSection({ recommendations }: Props) {
  const { settings } = useUISettings();
  if (!settings.showRecommendations || !recommendations.length) return null;
  return (
    <div style={{ marginTop: 10 }}>
      <strong style={{ fontSize: 12 }}>Recommendations</strong>
      <ul style={{ margin: '6px 0 0 0', paddingLeft: 16, fontSize: 13 }}>
        {recommendations.map((r, i) => (
          <li key={i} style={{ marginBottom: 4 }}>
            <span style={{ color: PRIORITY_COLOR[r.priority] }}>[{r.priority}]</span> {r.text}
            {r.rationale && (
              <div style={{ fontSize: 11, color: 'var(--color-text-muted)' }}>{r.rationale}</div>
            )}
          </li>
        ))}
      </ul>
    </div>
  );
}
