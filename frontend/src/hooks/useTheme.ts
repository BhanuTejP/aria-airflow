import { useState, useEffect } from 'react';

type Theme = 'light' | 'dark';

function detectAirflowTheme(): Theme {
  const html = document.documentElement;
  if (
    html.classList.contains('dark') ||
    html.getAttribute('data-color-mode') === 'dark' ||
    html.getAttribute('data-theme') === 'dark' ||
    html.getAttribute('color-scheme') === 'dark'
  ) {
    return 'dark';
  }
  if (window.matchMedia?.('(prefers-color-scheme: dark)').matches) {
    return 'dark';
  }
  return 'light';
}

const STORAGE_KEY = 'aria-theme';

export function useTheme(): [Theme, () => void] {
  const [theme, setTheme] = useState<Theme>(() => {
    const stored = localStorage.getItem(STORAGE_KEY) as Theme | null;
    return stored ?? detectAirflowTheme();
  });

  // Write data-plugin-theme onto <html> whenever theme changes
  useEffect(() => {
    document.documentElement.setAttribute('data-plugin-theme', theme);
  }, [theme]);

  // Keep in sync with Airflow's theme toggle (unless user has overridden manually)
  useEffect(() => {
    const sync = () => {
      if (!localStorage.getItem(STORAGE_KEY)) {
        setTheme(detectAirflowTheme());
      }
    };

    const observer = new MutationObserver(sync);
    observer.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ['class', 'data-color-mode', 'data-theme', 'color-scheme'],
    });

    const mq = window.matchMedia('(prefers-color-scheme: dark)');
    mq.addEventListener('change', sync);

    return () => {
      observer.disconnect();
      mq.removeEventListener('change', sync);
    };
  }, []);

  const toggle = () => {
    setTheme((prev) => {
      const next: Theme = prev === 'light' ? 'dark' : 'light';
      localStorage.setItem(STORAGE_KEY, next);
      return next;
    });
  };

  return [theme, toggle];
}
