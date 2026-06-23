import { useReducer, useCallback, useRef } from 'react';
import { sendChat, confirmAction, streamActionProgress } from '../services/api';
import type { AssistantResponse } from '../types/responses';
import type { ActionConfirmRequest, ActionProgressEvent } from '../types/actions';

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
  | { type: 'ADD_PROGRESS_MSG'; id: string; content: string }
  | { type: 'UPDATE_PROGRESS_MSG'; id: string; content: string }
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
    case 'ADD_PROGRESS_MSG':
      return {
        ...state,
        messages: [
          ...state.messages,
          { id: action.id, role: 'assistant', content: action.content, timestamp: new Date() },
        ],
      };
    case 'UPDATE_PROGRESS_MSG':
      return {
        ...state,
        messages: state.messages.map((m) =>
          m.id === action.id ? { ...m, content: action.content } : m,
        ),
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

export function useAssistant() {
  const [state, dispatch] = useReducer(reducer, {
    messages: [],
    isLoading: false,
    error: null,
    sessionId: generateSessionId(),
  });

  const abortRef = useRef<AbortController | null>(null);
  const progressRef = useRef<EventSource | null>(null);

  const subscribeToProgress = useCallback((sessionId: string) => {
    progressRef.current?.close();
    const id = `progress_${Date.now()}`;
    dispatch({ type: 'ADD_PROGRESS_MSG', id, content: '⏳ Tracking the outcome…' });
    const render = (e: ActionProgressEvent) =>
      `${e.done ? '✅ Action outcome' : '⏳ Tracking the outcome…'}\n\n${e.summary}`;
    progressRef.current = streamActionProgress(sessionId, {
      onEvent: (e) => dispatch({ type: 'UPDATE_PROGRESS_MSG', id, content: render(e) }),
      onDone: () => { progressRef.current = null; },
      onError: () => { progressRef.current = null; },
    });
  }, []);

  const sendMessage = useCallback(
    async (text: string, model?: string) => {
      abortRef.current?.abort();
      const controller = new AbortController();
      abortRef.current = controller;

      dispatch({ type: 'ADD_USER_MSG', text });
      dispatch({ type: 'SET_LOADING', value: true });
      try {
        const response = await sendChat(text, state.sessionId, model, controller.signal);
        dispatch({ type: 'ADD_ASSISTANT_MSG', response });
        if (response.action_stream_session) {
          subscribeToProgress(response.action_stream_session);
        }
      } catch (err) {
        if (err instanceof Error && err.name === 'AbortError') {
          dispatch({ type: 'SET_LOADING', value: false });
          return;
        }
        dispatch({
          type: 'SET_ERROR',
          error: err instanceof Error ? err.message : 'Unknown error',
        });
      }
    },
    [state.sessionId, subscribeToProgress],
  );

  const cancel = useCallback(() => {
    abortRef.current?.abort();
    abortRef.current = null;
    progressRef.current?.close();
    progressRef.current = null;
    dispatch({ type: 'SET_LOADING', value: false });
  }, []);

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

  const reset = useCallback(() => {
    abortRef.current?.abort();
    abortRef.current = null;
    progressRef.current?.close();
    progressRef.current = null;
    dispatch({ type: 'RESET' });
  }, []);

  return { ...state, sendMessage, cancel, confirmPendingAction, reset };
}
