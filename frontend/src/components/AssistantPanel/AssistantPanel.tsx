import { useState, useCallback, useEffect, useRef } from 'react';
import { useAssistant } from '../../hooks/useAssistant';
import { useModels } from '../../hooks/useModels';
import { useTheme } from '../../hooks/useTheme';
import { UISettingsProvider } from '../../hooks/useUISettings';
import { QuickActionsPanel } from '../QuickActionsPanel/QuickActionsPanel';
import { ConversationHistory } from '../ConversationHistory/ConversationHistory';
import { InputBar } from '../InputBar/InputBar';
import { ConnectionStatus } from '../ConnectionStatus/ConnectionStatus';
import { SettingsPanel } from '../SettingsPanel/SettingsPanel';
import './AssistantPanel.css';

export function AssistantPanel() {
  const [selectedModel, setSelectedModel] = useState('');
  const [actionsOpen, setActionsOpen] = useState(true);
  const [settingsOpen, setSettingsOpen] = useState(false);
  useTheme();
  const { messages, isLoading, error, sessionId, sendMessage, cancel, confirmPendingAction, reset } =
    useAssistant();
  const { models, defaultModel, loading: modelsLoading } = useModels();
  const prevMsgLen = useRef(0);

  useEffect(() => {
    if (defaultModel && !selectedModel) setSelectedModel(defaultModel);
  }, [defaultModel]);

  useEffect(() => {
    if (messages.length === 1 && prevMsgLen.current === 0) setActionsOpen(false);
    if (messages.length === 0 && prevMsgLen.current > 0) setActionsOpen(true);
    prevMsgLen.current = messages.length;
  }, [messages.length]);

  const handleSend = useCallback(
    (text: string) => sendMessage(text, selectedModel || defaultModel),
    [sendMessage, selectedModel, defaultModel],
  );

  const handleConfirm = (token: string) => {
    void confirmPendingAction({ confirmation_token: token, session_id: sessionId });
  };

  const hasMessages = messages.length > 0;

  return (
    <UISettingsProvider>
      <div className="assistant-panel" role="main" aria-label="ARIA">
        <div className="assistant-panel__header">
          <span className="assistant-panel__title">ARIA</span>
          <ConnectionStatus />
          <div className="assistant-panel__actions">
            <button onClick={reset} className="assistant-panel__reset" title="Reset conversation">
              ↺
            </button>
            <div style={{ position: 'relative' }}>
              <button
                onClick={() => setSettingsOpen((o) => !o)}
                className="assistant-panel__reset"
                title="Display settings"
                aria-label="Display settings"
              >
                ⚙
              </button>
              {settingsOpen && <SettingsPanel onClose={() => setSettingsOpen(false)} />}
            </div>
          </div>
        </div>
        <div className="assistant-panel__body">
          {error && <div className="assistant-panel__error">{error}</div>}

          <div className={`ap-accordion${actionsOpen && !hasMessages ? ' ap-accordion--full' : ''}`}>
            <button
              className="ap-accordion__toggle"
              onClick={() => setActionsOpen((o) => !o)}
              aria-expanded={actionsOpen}
            >
              <span>Quick Actions</span>
              <span className={`ap-accordion__chevron${actionsOpen ? ' ap-accordion__chevron--open' : ''}`}>
                ▾
              </span>
            </button>
            {actionsOpen && <QuickActionsPanel onAction={handleSend} compact={hasMessages} />}
          </div>

          {hasMessages && (
            <ConversationHistory
              messages={messages}
              sessionId={sessionId}
              isLoading={isLoading}
              onFollowUp={handleSend}
              onConfirmAction={handleConfirm}
            />
          )}

          <InputBar
            onSend={handleSend}
            onStop={cancel}
            isLoading={isLoading}
            models={models}
            defaultModel={defaultModel}
            modelsLoading={modelsLoading}
            onModelChange={setSelectedModel}
            hasModel={!modelsLoading && !!(selectedModel || defaultModel)}
          />
        </div>
      </div>
    </UISettingsProvider>
  );
}
