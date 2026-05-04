import { useState, useCallback, useRef } from 'react';
import { createStreamingChat } from '../services/sse';

export function useStreamingResponse() {
  const [streamedText, setStreamedText] = useState('');
  const [isStreaming, setIsStreaming] = useState(false);
  const cancelRef = useRef<(() => void) | null>(null);

  const startStream = useCallback((message: string, sessionId: string) => {
    setStreamedText('');
    setIsStreaming(true);
    cancelRef.current = createStreamingChat(
      message,
      sessionId,
      (chunk) => setStreamedText((prev) => prev + chunk),
      () => setIsStreaming(false),
      () => setIsStreaming(false),
    );
  }, []);

  const cancelStream = useCallback(() => {
    cancelRef.current?.();
    setIsStreaming(false);
  }, []);

  return { streamedText, isStreaming, startStream, cancelStream };
}
