export function createStreamingChat(
  message: string,
  sessionId: string,
  onChunk: (chunk: string) => void,
  onDone: () => void,
  onError: (err: Error) => void,
): () => void {
  const url = new URL('/assistant/v1/chat/stream', window.location.origin);
  url.searchParams.set('message', message);
  url.searchParams.set('session_id', sessionId);

  const es = new EventSource(url.toString(), { withCredentials: true });

  es.onmessage = (event) => {
    if (event.data === '[DONE]') {
      es.close();
      onDone();
    } else {
      onChunk(event.data as string);
    }
  };

  es.onerror = () => {
    es.close();
    onError(new Error('SSE connection error'));
  };

  return () => es.close();
}
