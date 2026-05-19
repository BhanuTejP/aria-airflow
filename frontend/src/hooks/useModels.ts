import { useState, useEffect } from 'react';
import { getModels } from '../services/api';
import type { ModelOption } from '../types/models';

interface UseModelsResult {
  models: ModelOption[];
  defaultModel: string;
  loading: boolean;
  error: string | null;
}

export function useModels(): UseModelsResult {
  const [models, setModels] = useState<ModelOption[]>([]);
  const [defaultModel, setDefaultModel] = useState('');
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    getModels()
      .then((data) => {
        setModels(data.models);
        setDefaultModel(data.default || data.models[0]?.id || '');
      })
      .catch((err: Error) => setError(err.message))
      .finally(() => setLoading(false));
  }, []);

  return { models, defaultModel, loading, error };
}
