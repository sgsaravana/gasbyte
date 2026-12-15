/** Append incoming log lines, keeping only the newest `max` entries. */
export function appendLogLines<T>(current: readonly T[], incoming: readonly T[], max = 2000): T[] {
  if (max <= 0) return [];
  if (incoming.length === 0) {
    return current.length > max ? current.slice(current.length - max) : [...current];
  }
  const combined = [...current, ...incoming];
  return combined.length > max ? combined.slice(combined.length - max) : combined;
}
