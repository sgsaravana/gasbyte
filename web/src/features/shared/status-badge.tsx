import { Badge as UiBadge } from "../../components/ui/badge.tsx";

export function StatusBadge({ status, label, title }: { status: string; label?: string; title?: string }) {
  const variant =
    status === "failed"
      ? "destructive"
      : ["succeeded", "active", "clean", "applied"].includes(status)
        ? "success"
        : ["running", "pending", "claimed", "paused", "warning"].includes(status)
          ? "warning"
          : status === "cancelled"
            ? "muted"
            : "secondary";
  return (
    <UiBadge variant={variant} title={title} className="gap-1.5">
      <span className="h-1.5 w-1.5 rounded-full bg-current" />
      {label ?? status}
    </UiBadge>
  );
}
