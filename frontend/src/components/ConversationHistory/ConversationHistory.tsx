import { useEffect, useRef } from 'react';
import type { Message } from '../../hooks/useAssistant';
import { MessageCard } from '../MessageCard/MessageCard';

interface Props {
  messages: Message[];
  sessionId: string;
  onFollowUp: (q: string) => void;
  onConfirmAction: (token: string) => void;
}

export function ConversationHistory({ messages, sessionId, onFollowUp, onConfirmAction }: Props) {
  const bottomRef = useRef<HTMLDivElement>(null);
  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [messages.length]);

  if (!messages.length) {
    return (
      <div
        style={{
          flex: 1,
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
          color: 'var(--color-text-muted)',
          fontSize: 13,
        }}
      >
        Ask a question about your DAGs, runs, or tasks.
      </div>
    );
  }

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
      <div ref={bottomRef} />
    </div>
  );
}
