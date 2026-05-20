import { useState, useCallback, useEffect } from 'react';
import { useAssistant } from '../../hooks/useAssistant';
import { useModels } from '../../hooks/useModels';
import { useTheme } from '../../hooks/useTheme';
import { QuickActionsPanel } from '../QuickActionsPanel/QuickActionsPanel';
import { ConversationHistory } from '../ConversationHistory/ConversationHistory';
import { InputBar } from '../InputBar/InputBar';
import { ConnectionStatus } from '../ConnectionStatus/ConnectionStatus';
import './AssistantPanel.css';

export function AssistantPanel() {
  const [selectedModel, setSelectedModel] = useState('');
  useTheme();
  const { messages, isLoading, error, sessionId, sendMessage, confirmPendingAction, reset } =
    useAssistant();
  const { models, defaultModel, loading: modelsLoading } = useModels();

  useEffect(() => {
    if (defaultModel && !selectedModel) setSelectedModel(defaultModel);
  }, [defaultModel]);

  const handleSend = useCallback(
    (text: string) => sendMessage(text, selectedModel || defaultModel),
    [sendMessage, selectedModel, defaultModel],
  );

  const handleConfirm = (token: string) => {
    void confirmPendingAction({ confirmation_token: token, session_id: sessionId });
  };

  return (
    <div className="assistant-panel" role="main" aria-label="ARIA">
      <div className="assistant-panel__header">
        <span className="assistant-panel__title">ARIA</span>
        <ConnectionStatus />
        <div className="assistant-panel__actions">
          <button onClick={reset} className="assistant-panel__reset" title="Reset conversation">
            ↺
          </button>
        </div>
      </div>
      <div className="assistant-panel__body">
        {error && <div className="assistant-panel__error">{error}</div>}
        {messages.length === 0 ? (
          <QuickActionsPanel onAction={handleSend} />
        ) : (
          <ConversationHistory
            messages={messages}
            sessionId={sessionId}
            onFollowUp={handleSend}
            onConfirmAction={handleConfirm}
          />
        )}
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
  );
}
