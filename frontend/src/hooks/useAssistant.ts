import { useReducer, useCallback } from 'react';
import { sendChat, confirmAction } from '../services/api';
import type { AssistantResponse } from '../types/responses';
import type { PageContext } from '../types/context';
import type { ActionConfirmRequest } from '../types/actions';

export interface Message {
  id: string;
  role: 'user' | 'assistant';
  content: string;
  response?: AssistantResponse;
  timestamp: Date;
}

interface State {
  messages: Message[];
  isLoading: boolean;
  error: string | null;
  sessionId: string;
}

type Action =
  | { type: 'ADD_USER_MSG'; text: string }
  | { type: 'ADD_ASSISTANT_MSG'; response: AssistantResponse }
  | { type: 'SET_LOADING'; value: boolean }
  | { type: 'SET_ERROR'; error: string | null }
  | { type: 'RESET' };

function reducer(state: State, action: Action): State {
  switch (action.type) {
    case 'ADD_USER_MSG':
      return {
        ...state,
        messages: [
          ...state.messages,
          { id: Date.now().toString(), role: 'user', content: action.text, timestamp: new Date() },
        ],
      };
    case 'ADD_ASSISTANT_MSG':
      return {
        ...state,
        messages: [
          ...state.messages,
          {
            id: (Date.now() + 1).toString(),
            role: 'assistant',
            content: action.response.summary,
            response: action.response,
            timestamp: new Date(),
          },
        ],
        isLoading: false,
        error: null,
      };
    case 'SET_LOADING':
      return { ...state, isLoading: action.value };
    case 'SET_ERROR':
      return { ...state, error: action.error, isLoading: false };
    case 'RESET':
      return { ...state, messages: [], error: null };
    default:
      return state;
  }
}

function generateSessionId(): string {
  return `sess_${Date.now()}_${Math.random().toString(36).slice(2, 9)}`;
}

export function useAssistant(pageContext: PageContext) {
  const [state, dispatch] = useReducer(reducer, {
    messages: [],
    isLoading: false,
    error: null,
    sessionId: generateSessionId(),
  });

  const sendMessage = useCallback(
    async (text: string, model?: string) => {
      dispatch({ type: 'ADD_USER_MSG', text });
      dispatch({ type: 'SET_LOADING', value: true });
      try {
        const response = await sendChat(text, state.sessionId, pageContext, model);
        dispatch({ type: 'ADD_ASSISTANT_MSG', response });
      } catch (err) {
        dispatch({
          type: 'SET_ERROR',
          error: err instanceof Error ? err.message : 'Unknown error',
        });
      }
    },
    [state.sessionId, pageContext],
  );

  const confirmPendingAction = useCallback(
    async (req: ActionConfirmRequest) => {
      dispatch({ type: 'SET_LOADING', value: true });
      try {
        const result = await confirmAction(req);
        const fakeResponse: AssistantResponse = {
          response_type: 'fact_answer',
          summary: `Action executed: ${result.action_type} on ${result.task_ids.length} task(s).`,
          answer: `Successfully executed ${result.action_type}.`,
          confidence: 'high',
          evidence: [],
          entities: [],
          recommendations: [],
          safe_actions: [],
          follow_up_questions: [],
          citations: [],
        };
        dispatch({ type: 'ADD_ASSISTANT_MSG', response: fakeResponse });
      } catch (err) {
        dispatch({
          type: 'SET_ERROR',
          error: err instanceof Error ? err.message : 'Action failed',
        });
      }
    },
    [state.sessionId],
  );

  const reset = useCallback(() => dispatch({ type: 'RESET' }), []);

  return { ...state, sendMessage, confirmPendingAction, reset };
}
