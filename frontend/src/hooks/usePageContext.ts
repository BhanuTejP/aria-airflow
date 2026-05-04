import { useMemo } from 'react';
import { parsePageContextFromUrl } from '../types/context';
import type { PageContext } from '../types/context';

export function usePageContext(): PageContext {
  // eslint-disable-next-line react-hooks/exhaustive-deps
  return useMemo(() => parsePageContextFromUrl(), [window.location.pathname]);
}
