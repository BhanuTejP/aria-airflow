import type { AssistantResponse } from '../types/responses';
import type { ActionConfirmRequest, ActionResult } from '../types/actions';
import type { ModelListResponse } from '../types/models';

const BASE = '/aria/api/v1';

async function post<T>(path: string, body: unknown, signal?: AbortSignal): Promise<T> {
  const res = await fetch(`${BASE}${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    credentials: 'include',
    signal,
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ detail: res.statusText }));
    throw new Error((err as { detail?: string }).detail ?? `HTTP ${res.status}`);
  }
  return res.json();
}

async function get<T>(path: string, params?: Record<string, string>): Promise<T> {
  const url = new URL(`${BASE}${path}`, window.location.origin);
  if (params) Object.entries(params).forEach(([k, v]) => url.searchParams.set(k, v));
  const res = await fetch(url.toString(), { credentials: 'include' });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

export async function sendChat(
  message: string,
  sessionId: string,
  model?: string,
  signal?: AbortSignal,
): Promise<AssistantResponse> {
  return post<AssistantResponse>('/chat', {
    message,
    session_id: sessionId,
    ...(model ? { model } : {}),
  }, signal);
}

export async function getHealth(): Promise<{ status: string }> {
  return get('/health');
}

export async function confirmAction(req: ActionConfirmRequest): Promise<ActionResult> {
  return post<ActionResult>('/actions/confirm', req);
}

export async function getModels(): Promise<ModelListResponse> {
  return get<ModelListResponse>('/models');
}
