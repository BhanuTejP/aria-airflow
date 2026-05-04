import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { AssistantPanel } from './components/AssistantPanel/AssistantPanel';
import './styles/variables.css';
import './styles/global.css';

function mountWidget() {
  if (document.getElementById('airflow-assistant-widget')) return;
  const container = document.createElement('div');
  container.id = 'airflow-assistant-widget';
  document.body.appendChild(container);
  createRoot(container).render(
    <StrictMode>
      <AssistantPanel initialOpen={false} />
    </StrictMode>,
  );
}

document.readyState === 'loading'
  ? document.addEventListener('DOMContentLoaded', mountWidget)
  : mountWidget();
