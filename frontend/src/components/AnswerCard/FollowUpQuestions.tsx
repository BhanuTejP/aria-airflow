import { useUISettings } from '../../hooks/useUISettings';

interface Props {
  questions: string[];
  onAsk: (q: string) => void;
}

export function FollowUpQuestions({ questions, onAsk }: Props) {
  const { settings } = useUISettings();
  if (!settings.showFollowUpQuestions || !questions.length) return null;
  const visible = questions.slice(0, settings.maxFollowUpQuestions);
  return (
    <div style={{ marginTop: 10 }}>
      <strong style={{ fontSize: 11, color: 'var(--color-text-muted)' }}>Follow-up questions</strong>
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6, marginTop: 4 }}>
        {visible.map((q, i) => (
          <button
            key={i}
            onClick={() => onAsk(q)}
            style={{
              fontSize: 12,
              padding: '3px 8px',
              border: '1px solid var(--color-border)',
              borderRadius: 4,
              background: 'transparent',
              cursor: 'pointer',
              color: 'var(--color-link)',
            }}
          >
            {q}
          </button>
        ))}
      </div>
    </div>
  );
}
