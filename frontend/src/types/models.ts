export interface ModelOption {
  id: string;
  label: string;
}

export interface ModelListResponse {
  models: ModelOption[];
  default: string;
}
