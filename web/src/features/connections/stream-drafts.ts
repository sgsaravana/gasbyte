export interface StreamDraft {
  namespace: string;
  stream: string;
  body: Record<string, unknown>;
  errors: string[];
}

export function streamDraftKey(namespace: string, stream: string): string {
  return `${namespace}\u0000${stream}`;
}
