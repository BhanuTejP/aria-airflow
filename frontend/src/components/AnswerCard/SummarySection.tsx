import { useState } from 'react';
import type { ConfidenceLevel } from '../../types/responses';
import { Markdown } from '../Markdown/Markdown';
import { useUISettings } from '../../hooks/useUISettings';

const CONFIDENCE_COLOR: Record<ConfidenceLevel, string> = {
  high: 'var(--color-success)',
  medium: 'var(--color-warning)',
  low: 'var(--color-error)',
  not_applicable: 'var(--color-text-muted)',
};

function CopyIcon() {
  return (
    <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
      <rect x="9" y="9" width="13" height="13" rx="2" ry="2" />
      <path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1" />
    </svg>
  );
}

function CheckIcon() {
  return (
    <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round">
      <polyline points="20 6 9 17 4 12" />
    </svg>
  );
}

interface Props {
  summary: string;
  answer: string;
  confidence: ConfidenceLevel;
}

export function SummarySection({ summary, answer, confidence }: Props) {
  const { settings } = useUISettings();
  const [copied, setCopied] = useState(false);

  function handleCopy() {
    const text = summary ? `${summary}\n\n${answer}` : answer;
    navigator.clipboard.writeText(text).then(() => {
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    });
  }

  return (
    <div>
      <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginBottom: 8 }}>
        <strong style={{ fontSize: 14, flex: 1 }}>{summary}</strong>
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
        <button
          onClick={handleCopy}
          title={copied ? 'Copied!' : 'Copy'}
          style={{
            background: 'none',
            border: 'none',
            cursor: 'pointer',
            padding: '2px 5px',
            borderRadius: 4,
            color: copied ? 'var(--color-success)' : 'var(--color-text-muted)',
            transition: 'color 0.2s',
            display: 'flex',
            alignItems: 'center',
          }}
        >
          {copied ? <CheckIcon /> : <CopyIcon />}
        </button>
      </div>
      <Markdown>{answer}</Markdown>
    </div>
  );
}
