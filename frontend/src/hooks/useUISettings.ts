import { createContext, useContext, useState, useCallback, createElement, type ReactNode } from 'react';

export interface UISettings {
  showConfidence: boolean;
  showEvidence: boolean;
  showFollowUpQuestions: boolean;
  showRecommendations: boolean;
  showCitations: boolean;
  showDebugInfo: boolean;
  autoExpandEvidence: boolean;
  maxFollowUpQuestions: number;
}

interface UISettingsContextValue {
  settings: UISettings;
  updateSettings: (patch: Partial<UISettings>) => void;
}

const STORAGE_KEY = 'aria_ui_settings';

export const DEFAULTS: UISettings = {
  showConfidence: true,
  showEvidence: true,
  showFollowUpQuestions: true,
  showRecommendations: true,
  showCitations: true,
  showDebugInfo: false,
  autoExpandEvidence: false,
  maxFollowUpQuestions: 3,
};

function loadSettings(): UISettings {
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    if (!raw) return DEFAULTS;
    return { ...DEFAULTS, ...JSON.parse(raw) };
  } catch {
    return DEFAULTS;
  }
}

export const UISettingsContext = createContext<UISettingsContextValue>({
  settings: DEFAULTS,
  updateSettings: () => {},
});

export function UISettingsProvider({ children }: { children: ReactNode }) {
  const [settings, setSettings] = useState<UISettings>(loadSettings);

  const updateSettings = useCallback((patch: Partial<UISettings>) => {
    setSettings((prev) => {
      const next = { ...prev, ...patch };
      try {
        localStorage.setItem(STORAGE_KEY, JSON.stringify(next));
      } catch {}
      return next;
    });
  }, []);

  return createElement(UISettingsContext.Provider, { value: { settings, updateSettings } }, children);
}

export function useUISettings() {
  return useContext(UISettingsContext);
}
