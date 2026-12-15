import type { TriggerSummary } from "../../api.ts";
import { SECRET_PREFIX } from "../../config-form.ts";

export function triggerDestination(trigger: TriggerSummary): string {
  if (trigger.url.startsWith(SECRET_PREFIX)) return trigger.url;
  try {
    const url = new URL(trigger.url);
    return `${url.host}${url.pathname}`;
  } catch {
    return trigger.url;
  }
}
