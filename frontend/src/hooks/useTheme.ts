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

export function useTheme(): Theme {
  const [theme, setTheme] = useState<Theme>(detectAirflowTheme);

  useEffect(() => {
    document.documentElement.setAttribute('data-plugin-theme', theme);
  }, [theme]);

  useEffect(() => {
    const sync = () => setTheme(detectAirflowTheme());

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

  return theme;
}
