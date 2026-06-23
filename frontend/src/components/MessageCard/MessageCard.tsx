import { useState } from 'react';
import type { Message } from '../../hooks/useAssistant';
import { AnswerCard } from '../AnswerCard/AnswerCard';

interface Props {
  message: Message;
  sessionId: string;
  onFollowUp: (q: string) => void;
  onConfirmAction: (token: string) => void;
}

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

function UserBubble({ content }: { content: string }) {
  const [copied, setCopied] = useState(false);
  const [hovered, setHovered] = useState(false);

  function handleCopy() {
    navigator.clipboard.writeText(content).then(() => {
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    });
  }

  return (
    <div
      style={{ textAlign: 'right', marginBottom: 10 }}
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
    >
      <div style={{ display: 'inline-flex', alignItems: 'center', gap: 6, maxWidth: '80%' }}>
        <button
          onClick={handleCopy}
          title="Copy question"
          style={{
            background: 'none',
            border: 'none',
            cursor: 'pointer',
            padding: '2px 4px',
            color: copied ? 'var(--color-success)' : 'var(--color-text-muted)',
            transition: 'opacity 0.15s, color 0.2s',
            flexShrink: 0,
            opacity: hovered || copied ? 1 : 0,
            pointerEvents: hovered || copied ? 'auto' : 'none',
            display: 'flex',
            alignItems: 'center',
          }}
        >
          {copied ? <CheckIcon /> : <CopyIcon />}
        </button>
        <span
          style={{
            display: 'inline-block',
            padding: '8px 12px',
            borderRadius: 16,
            background: 'var(--color-primary)',
            color: '#fff',
            fontSize: 13,
          }}
        >
          {content}
        </span>
      </div>
    </div>
  );
}

export function MessageCard({ message, sessionId, onFollowUp, onConfirmAction }: Props) {
  if (message.role === 'user') {
    return <UserBubble content={message.content} />;
  }
  return (
    <div style={{ marginBottom: 12 }}>
      {message.response ? (
        <AnswerCard
          response={message.response}
          sessionId={sessionId}
          onFollowUp={onFollowUp}
          onConfirmAction={onConfirmAction}
        />
      ) : (
        <p style={{ fontSize: 13, whiteSpace: 'pre-wrap', margin: 0 }}>{message.content}</p>
      )}
    </div>
  );
}
