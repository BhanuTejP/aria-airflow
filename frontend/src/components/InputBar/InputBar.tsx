import { useState, type KeyboardEvent } from 'react';

interface Props {
  onSend: (msg: string) => void;
  isLoading: boolean;
}

export function InputBar({ onSend, isLoading }: Props) {
  const [text, setText] = useState('');

  const submit = () => {
    const trimmed = text.trim();
    if (trimmed && !isLoading) {
      onSend(trimmed);
      setText('');
    }
  };

  const onKey = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      submit();
    }
  };

  return (
    <div
      style={{
        padding: '8px 12px',
        borderTop: '1px solid var(--color-border)',
        display: 'flex',
        gap: 8,
        alignItems: 'flex-end',
      }}
    >
      <textarea
        value={text}
        onChange={(e) => setText(e.target.value)}
        onKeyDown={onKey}
        rows={2}
        disabled={isLoading}
        placeholder="Ask about your DAGs, runs, or tasks…"
        style={{
          flex: 1,
          resize: 'none',
          padding: '6px 10px',
          borderRadius: 6,
          border: '1px solid var(--color-border)',
          fontSize: 13,
          background: 'var(--color-bg)',
          color: 'var(--color-text)',
          fontFamily: 'inherit',
        }}
      />
      <button
        onClick={submit}
        disabled={isLoading || !text.trim()}
        style={{
          padding: '6px 14px',
          borderRadius: 6,
          border: 'none',
          background: 'var(--color-primary)',
          color: '#fff',
          cursor: 'pointer',
          fontSize: 13,
          opacity: isLoading ? 0.6 : 1,
        }}
      >
        {isLoading ? '…' : 'Send'}
      </button>
    </div>
  );
}
