import { useState, useCallback } from 'react';
import { usePageContext } from '../../hooks/usePageContext';
import { useAssistant } from '../../hooks/useAssistant';
import { useModels } from '../../hooks/useModels';
import { ContextHeader } from '../ContextHeader/ContextHeader';
import { QuickActionsBar } from '../QuickActionsBar/QuickActionsBar';
import { ConversationHistory } from '../ConversationHistory/ConversationHistory';
import { InputBar } from '../InputBar/InputBar';
import { ConnectionStatus } from '../ConnectionStatus/ConnectionStatus';
import { ModelSelector } from '../ModelSelector/ModelSelector';
import './AssistantPanel.css';

interface AssistantPanelProps {
  initialOpen?: boolean;
}

export function AssistantPanel({ initialOpen = true }: AssistantPanelProps) {
  const [open, setOpen] = useState(initialOpen);
  const [selectedModel, setSelectedModel] = useState('');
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
        <div className="assistant-panel" role="complementary" aria-label="ARIA">
          <div className="assistant-panel__header">
            <span className="assistant-panel__title">ARIA</span>
            <ModelSelector
              models={models}
              defaultModel={defaultModel}
              loading={modelsLoading}
              onChange={setSelectedModel}
            />
            <ConnectionStatus />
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
          <ContextHeader context={pageContext} />
          <QuickActionsBar pageType={pageContext.page_type} onAction={handleSend} />
          {error && <div className="assistant-panel__error">{error}</div>}
          <ConversationHistory
            messages={messages}
            sessionId={sessionId}
            onFollowUp={handleSend}
            onConfirmAction={handleConfirm}
          />
          <InputBar onSend={handleSend} isLoading={isLoading} />
        </div>
      )}
    </>
  );
}
