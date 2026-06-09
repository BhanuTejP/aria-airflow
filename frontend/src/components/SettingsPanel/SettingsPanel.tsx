import { useEffect, useRef } from 'react';
import { useUISettings } from '../../hooks/useUISettings';

interface ToggleRowProps {
  label: string;
  checked: boolean;
  onChange: (v: boolean) => void;
}

function ToggleRow({ label, checked, onChange }: ToggleRowProps) {
  return (
    <label
      style={{
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'space-between',
        gap: 12,
        padding: '4px 0',
        fontSize: 12,
        cursor: 'pointer',
        userSelect: 'none',
      }}
    >
      <span>{label}</span>
      <input
        type="checkbox"
        checked={checked}
        onChange={(e) => onChange(e.target.checked)}
        style={{ cursor: 'pointer', accentColor: 'var(--color-primary)' }}
      />
    </label>
  );
}

interface Props {
  onClose: () => void;
}

export function SettingsPanel({ onClose }: Props) {
  const { settings, updateSettings } = useUISettings();
  const ref = useRef<HTMLDivElement>(null);

  useEffect(() => {
    function handleClick(e: MouseEvent) {
      if (ref.current && !ref.current.contains(e.target as Node)) onClose();
    }
    document.addEventListener('mousedown', handleClick);
    return () => document.removeEventListener('mousedown', handleClick);
  }, [onClose]);

  return (
    <div
      ref={ref}
      style={{
        position: 'absolute',
        top: 32,
        right: 0,
        zIndex: 200,
        background: 'var(--color-bg, #fff)',
        border: '1px solid var(--color-border, #e5e7eb)',
        borderRadius: 6,
        boxShadow: '0 4px 16px rgba(0,0,0,0.12)',
        padding: '10px 14px',
        minWidth: 220,
      }}
    >
      <strong
        style={{
          fontSize: 11,
          textTransform: 'uppercase',
          letterSpacing: '0.5px',
          color: 'var(--color-text-muted)',
        }}
      >
        Display
      </strong>

      <div style={{ marginTop: 8 }}>
        <ToggleRow
          label="Confidence badge"
          checked={settings.showConfidence}
          onChange={(v) => updateSettings({ showConfidence: v })}
        />
        <ToggleRow
          label="Evidence"
          checked={settings.showEvidence}
          onChange={(v) => updateSettings({ showEvidence: v })}
        />
        <ToggleRow
          label="Auto-expand evidence"
          checked={settings.autoExpandEvidence}
          onChange={(v) => updateSettings({ autoExpandEvidence: v })}
        />
        <ToggleRow
          label="Recommendations"
          checked={settings.showRecommendations}
          onChange={(v) => updateSettings({ showRecommendations: v })}
        />
        <ToggleRow
          label="Follow-up questions"
          checked={settings.showFollowUpQuestions}
          onChange={(v) => updateSettings({ showFollowUpQuestions: v })}
        />
        <ToggleRow
          label="Citations"
          checked={settings.showCitations}
          onChange={(v) => updateSettings({ showCitations: v })}
        />
        <ToggleRow
          label="Debug info"
          checked={settings.showDebugInfo}
          onChange={(v) => updateSettings({ showDebugInfo: v })}
        />
      </div>

      <div
        style={{
          marginTop: 8,
          paddingTop: 8,
          borderTop: '1px solid var(--color-border, #e5e7eb)',
        }}
      >
        <label style={{ fontSize: 12 }}>
          Max follow-up questions
          <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginTop: 4 }}>
            <input
              type="range"
              min={1}
              max={5}
              value={settings.maxFollowUpQuestions}
              onChange={(e) => updateSettings({ maxFollowUpQuestions: Number(e.target.value) })}
              style={{ flex: 1, accentColor: 'var(--color-primary)' } as React.CSSProperties}
            />
            <span
              style={{
                fontSize: 12,
                minWidth: 16,
                textAlign: 'center',
                color: 'var(--color-text-muted)',
              }}
            >
              {settings.maxFollowUpQuestions}
            </span>
          </div>
        </label>
      </div>
    </div>
  );
}
