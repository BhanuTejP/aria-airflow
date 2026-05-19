import { useState, useCallback } from 'react';
import { usePageContext } from '../../hooks/usePageContext';
import { useAssistant } from '../../hooks/useAssistant';
import { useModels } from '../../hooks/useModels';
import { useTheme } from '../../hooks/useTheme';
import { ContextHeader } from '../ContextHeader/ContextHeader';
import { QuickActionsBar } from '../QuickActionsBar/QuickActionsBar';
import { ConversationHistory } from '../ConversationHistory/ConversationHistory';
import { InputBar } from '../InputBar/InputBar';
import { ConnectionStatus } from '../ConnectionStatus/ConnectionStatus';
import './AssistantPanel.css';

interface AssistantPanelProps {
  initialOpen?: boolean;
}

export function AssistantPanel({ initialOpen = true }: AssistantPanelProps) {
  const [open, setOpen] = useState(initialOpen);
  const [fullscreen, setFullscreen] = useState(false);
  const [selectedModel, setSelectedModel] = useState('');
  const [theme, toggleTheme] = useTheme();
  const pageContext = usePageContext();
  const { messages, isLoading, error, sessionId, sendMessage, confirmPendingAction, reset } =
    useAssistant(pageContext);
  const { models, defaultModel, loading: modelsLoading } = useModels();

  const handleSend = useCallback(
    (text: string) => sendMessage(text, selectedModel || defaultModel),
    [sendMessage, selectedModel, defaultModel],
  );

  const handleConfirm = (token: string) => {
    void confirmPendingAction({ confirmation_token: token, session_id: sessionId });
  };

  return (
    <>
      {!open && (
        <button
          className="assistant-toggle"
          onClick={() => setOpen(true)}
          aria-label="Open ARIA"
        >
          ARIA
        </button>
      )}
      {open && (
        <div
          className={`assistant-panel${fullscreen ? ' assistant-panel--fullscreen' : ''}`}
          role="complementary"
          aria-label="ARIA"
        >
          <div className="assistant-panel__header">
            <span className="assistant-panel__title">ARIA</span>
            <ConnectionStatus />
            <div className="assistant-panel__actions">
              <button
                onClick={() => setFullscreen((f) => !f)}
                className="assistant-panel__fullscreen"
                title={fullscreen ? 'Exit full screen' : 'Full screen'}
              >
                {fullscreen ? '⤡' : '⤢'}
              </button>
              <button
                onClick={toggleTheme}
                className="assistant-panel__theme"
                title={`Switch to ${theme === 'dark' ? 'light' : 'dark'} mode`}
              >
                {theme === 'dark' ? '☀' : '☽'}
              </button>
              <button onClick={reset} className="assistant-panel__reset" title="Reset conversation">
                ↺
              </button>
              <button
                onClick={() => setOpen(false)}
                className="assistant-panel__close"
                aria-label="Close"
              >
                ×
              </button>
            </div>
          </div>
          <div className="assistant-panel__body">
            <ContextHeader context={pageContext} />
            <QuickActionsBar pageType={pageContext.page_type} onAction={handleSend} />
            {error && <div className="assistant-panel__error">{error}</div>}
            <ConversationHistory
              messages={messages}
              sessionId={sessionId}
              onFollowUp={handleSend}
              onConfirmAction={handleConfirm}
            />
            <InputBar
              onSend={handleSend}
              isLoading={isLoading}
              models={models}
              defaultModel={defaultModel}
              modelsLoading={modelsLoading}
              onModelChange={setSelectedModel}
              hasModel={!modelsLoading && !!(selectedModel || defaultModel)}
            />
          </div>
        </div>
      )}
    </>
  );
}
