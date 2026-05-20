import { useState, type KeyboardEvent } from 'react';
import { ModelSelector } from '../ModelSelector/ModelSelector';
import type { ModelOption } from '../../types/models';
import './InputBar.css';

interface Props {
  onSend: (msg: string) => void;
  onStop: () => void;
  isLoading: boolean;
  models: ModelOption[];
  defaultModel: string;
  modelsLoading: boolean;
  onModelChange: (model: string) => void;
  hasModel: boolean;
}

export function InputBar({ onSend, onStop, isLoading, models, defaultModel, modelsLoading, onModelChange, hasModel }: Props) {
  const [text, setText] = useState('');

  const canSend = hasModel && !!text.trim() && !isLoading;

  const submit = () => {
    if (canSend) {
      onSend(text.trim());
      setText('');
    }
  };

  const onKey = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      submit();
    }
  };

  return (
    <div className="input-bar">
      <div className="input-bar__shell">
        <textarea
          className="input-bar__textarea"
          value={text}
          onChange={(e) => setText(e.target.value)}
          onKeyDown={onKey}
          rows={2}
          disabled={isLoading}
          placeholder="Ask about your DAGs, runs, or tasks…"
        />
        <div className="input-bar__toolbar">
          <ModelSelector
            models={models}
            defaultModel={defaultModel}
            loading={modelsLoading}
            onChange={onModelChange}
            dropUp
          />
          {isLoading ? (
            <button
              className="input-bar__stop"
              onClick={onStop}
              title="Stop"
            >
              ■
            </button>
          ) : (
            <button
              className="input-bar__send"
              onClick={submit}
              disabled={!canSend}
              title={!hasModel ? 'Select a model first' : 'Send (Enter)'}
            >
              ↑
            </button>
          )}
        </div>
      </div>
    </div>
  );
}
