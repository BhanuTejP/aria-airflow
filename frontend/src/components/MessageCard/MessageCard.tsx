import type { Message } from '../../hooks/useAssistant';
import { AnswerCard } from '../AnswerCard/AnswerCard';

interface Props {
  message: Message;
  sessionId: string;
  onFollowUp: (q: string) => void;
  onConfirmAction: (token: string) => void;
}

export function MessageCard({ message, sessionId, onFollowUp, onConfirmAction }: Props) {
  if (message.role === 'user') {
    return (
      <div style={{ textAlign: 'right', marginBottom: 10 }}>
        <span
          style={{
            display: 'inline-block',
            maxWidth: '80%',
            padding: '8px 12px',
            borderRadius: 16,
            background: 'var(--color-primary)',
            color: '#fff',
            fontSize: 13,
          }}
        >
          {message.content}
        </span>
      </div>
    );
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
        <p style={{ fontSize: 13 }}>{message.content}</p>
      )}
    </div>
  );
}
