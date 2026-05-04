import { useEffect, useState } from 'react';
import { getHealth } from '../../services/api';

export function ConnectionStatus() {
  const [status, setStatus] = useState<'checking' | 'ok' | 'error'>('checking');

  useEffect(() => {
    getHealth()
      .then(() => setStatus('ok'))
      .catch(() => setStatus('error'));
  }, []);

  const color =
    status === 'ok'
      ? 'var(--color-success)'
      : status === 'error'
        ? 'var(--color-error)'
        : 'var(--color-warning)';
  const label =
    status === 'ok' ? 'Connected' : status === 'error' ? 'Disconnected' : 'Connecting…';

  return (
    <span style={{ display: 'flex', alignItems: 'center', gap: 6, fontSize: 12, color }}>
      <span
        style={{
          width: 8,
          height: 8,
          borderRadius: '50%',
          background: color,
          display: 'inline-block',
        }}
      />
      {label}
    </span>
  );
}
