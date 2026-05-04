import type { AssistantResponse, ConfirmationRequiredResponse } from '../../types/responses';

interface Props {
  response: AssistantResponse;
  sessionId: string;
  onConfirm: (token: string) => void;
}

export function SafeActionsSection({ response, onConfirm }: Props) {
  if (response.response_type !== 'confirmation_required') return null;
  const cr = response as ConfirmationRequiredResponse;
  return (
    <div
      style={{
        marginTop: 10,
        padding: 10,
        border: '1px solid var(--color-warning)',
        borderRadius: 6,
      }}
    >
      <strong style={{ fontSize: 12 }}>Action requires confirmation</strong>
      <p style={{ fontSize: 12, margin: '4px 0' }}>{cr.pending_action.answer}</p>
      <p style={{ fontSize: 11, color: 'var(--color-text-muted)', margin: '2px 0 8px' }}>
        Expires: {new Date(cr.expires_at).toLocaleTimeString()}
      </p>
      <button
        onClick={() => onConfirm(cr.pending_action.confirmation_token)}
        style={{
          padding: '6px 14px',
          background: 'var(--color-warning)',
          border: 'none',
          borderRadius: 4,
          cursor: 'pointer',
          fontSize: 13,
        }}
      >
        Confirm &amp; Execute
      </button>
    </div>
  );
}
