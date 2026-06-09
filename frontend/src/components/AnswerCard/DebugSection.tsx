import type { DebugMetadata } from '../../types/responses';
import { useUISettings } from '../../hooks/useUISettings';

interface Props {
  debug?: DebugMetadata;
}

export function DebugSection({ debug }: Props) {
  const { settings } = useUISettings();
  if (!settings.showDebugInfo || !debug) return null;
  return (
    <details style={{ marginTop: 10 }}>
      <summary style={{ fontSize: 11, cursor: 'pointer', color: 'var(--color-text-muted)' }}>
        Debug
      </summary>
      <div
        style={{
          marginTop: 6,
          padding: '6px 10px',
          background: 'var(--color-bg-secondary, #f5f5f5)',
          borderRadius: 4,
          fontSize: 11,
          color: 'var(--color-text-muted)',
          display: 'flex',
          flexWrap: 'wrap',
          gap: '4px 16px',
        }}
      >
        {debug.intent && <span>intent: <strong>{debug.intent}</strong></span>}
        {debug.model_used && <span>model: <strong>{debug.model_used}</strong></span>}
        {debug.latency_ms != null && <span>latency: <strong>{debug.latency_ms}ms</strong></span>}
        {debug.prompt_tokens != null && <span>prompt tokens: <strong>{debug.prompt_tokens}</strong></span>}
        {debug.completion_tokens != null && <span>completion tokens: <strong>{debug.completion_tokens}</strong></span>}
        {debug.services_called.length > 0 && (
          <span>services: <strong>{debug.services_called.join(', ')}</strong></span>
        )}
        {debug.redactions_applied > 0 && (
          <span>redactions: <strong>{debug.redactions_applied}</strong></span>
        )}
      </div>
    </details>
  );
}
