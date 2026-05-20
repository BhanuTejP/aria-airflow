import { useEffect, useRef } from 'react';
import type { Message } from '../../hooks/useAssistant';
import { MessageCard } from '../MessageCard/MessageCard';

interface Props {
  messages: Message[];
  sessionId: string;
  isLoading: boolean;
  onFollowUp: (q: string) => void;
  onConfirmAction: (token: string) => void;
}

export function ConversationHistory({ messages, sessionId, isLoading, onFollowUp, onConfirmAction }: Props) {
  const bottomRef = useRef<HTMLDivElement>(null);
  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [messages.length, isLoading]);

  return (
    <div style={{ flex: 1, overflowY: 'auto', padding: 12 }}>
      {messages.map((m) => (
        <MessageCard
          key={m.id}
          message={m}
          sessionId={sessionId}
          onFollowUp={onFollowUp}
          onConfirmAction={onConfirmAction}
        />
      ))}
      {isLoading && <ThinkingIndicator />}
      <div ref={bottomRef} />
    </div>
  );
}

function ThinkingIndicator() {
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: 6, padding: '8px 4px', marginBottom: 8 }}>
      <span style={{ fontSize: 11, color: 'var(--color-text-muted)', fontStyle: 'italic' }}>
        ARIA is thinking
      </span>
      <span style={{ display: 'flex', gap: 3, alignItems: 'center' }}>
        {[0, 1, 2].map((i) => (
          <span
            key={i}
            style={{
              width: 5,
              height: 5,
              borderRadius: '50%',
              background: 'var(--color-primary)',
              display: 'inline-block',
              animation: 'aria-pulse 1.2s ease-in-out infinite',
              animationDelay: `${i * 0.2}s`,
              opacity: 0.4,
            }}
          />
        ))}
      </span>
      <style>{`
        @keyframes aria-pulse {
          0%, 80%, 100% { opacity: 0.3; transform: scale(0.8); }
          40% { opacity: 1; transform: scale(1.2); }
        }
      `}</style>
    </div>
  );
}
