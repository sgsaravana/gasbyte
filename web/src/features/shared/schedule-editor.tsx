import { useEffect, useMemo, useState } from "react";
import type { Schedule } from "../../api.ts";
import { SelectField } from "../../components/select-field.tsx";
import { Input } from "../../components/ui/input.tsx";

const FALLBACK_TIMEZONES = [
  "UTC",
  "Asia/Singapore",
  "Asia/Hong_Kong",
  "Asia/Tokyo",
  "Asia/Seoul",
  "Asia/Kolkata",
  "Asia/Dubai",
  "Europe/London",
  "Europe/Berlin",
  "Europe/Paris",
  "America/New_York",
  "America/Chicago",
  "America/Denver",
  "America/Los_Angeles",
  "Australia/Sydney",
  "Pacific/Auckland",
];

const supportedTimezones =
  typeof Intl.supportedValuesOf === "function" ? Intl.supportedValuesOf("timeZone") : FALLBACK_TIMEZONES;
const CRON_TIMEZONES = [
  "UTC",
  "Asia/Singapore",
  ...supportedTimezones.filter((zone) => zone !== "UTC" && zone !== "Asia/Singapore"),
];

function formatCronRun(date: Date, timezone: string): string {
  return new Intl.DateTimeFormat(undefined, {
    timeZone: timezone,
    weekday: "short",
    year: "numeric",
    month: "short",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
    timeZoneName: "short",
  }).format(date);
}

export function ScheduleEditor(props: { value: Schedule; onChange: (value: Schedule) => void }) {
  const { value, onChange } = props;
  const timezones = useMemo(() => {
    const primary = ["UTC", "Asia/Singapore"];
    const rest = new Set(CRON_TIMEZONES.filter((zone) => !primary.includes(zone)));
    if (value.type === "cron" && !primary.includes(value.timezone)) rest.add(value.timezone);
    return [
      ...primary.map((zone) => ({ value: zone, label: zone, group: "Primary" })),
      ...[...rest]
        .sort((left, right) => left.localeCompare(right))
        .map((zone) => ({ value: zone, label: zone, group: "Other timezones" })),
    ];
  }, [value]);
  const [cronPreview, setCronPreview] = useState<{ runs: string[]; error: string | null }>({
    runs: [],
    error: null,
  });
  useEffect(() => {
    let cancelled = false;
    if (value.type !== "cron") {
      setCronPreview({ runs: [], error: null });
      return;
    }
    if (!value.expression.trim()) {
      setCronPreview({ runs: [], error: "Enter a cron expression." });
      return;
    }
    void import("cron-parser")
      .then(({ CronExpressionParser }) => {
        if (cancelled) return;
        try {
          const interval = CronExpressionParser.parse(value.expression, {
            currentDate: new Date(),
            tz: value.timezone,
          });
          setCronPreview({
            runs: Array.from({ length: 5 }, () => formatCronRun(interval.next().toDate(), value.timezone)),
            error: null,
          });
        } catch (caught) {
          setCronPreview({
            runs: [],
            error: caught instanceof Error ? caught.message : String(caught),
          });
        }
      })
      .catch((caught) => {
        if (!cancelled) {
          setCronPreview({
            runs: [],
            error: caught instanceof Error ? caught.message : String(caught),
          });
        }
      });
    return () => {
      cancelled = true;
    };
  }, [value]);
  return (
    <div className="grid-3">
      <label>
        Schedule
        <SelectField
          value={value.type}
          onValueChange={(mode) => {
            if (mode === "manual") onChange({ type: "manual" });
            else if (mode === "interval") onChange({ type: "interval", minutes: 15 });
            else onChange({ type: "cron", expression: "*/15 * * * *", timezone: "UTC" });
          }}
          options={[
            { value: "manual", label: "Manual" },
            { value: "interval", label: "Interval" },
            { value: "cron", label: "Cron" },
          ]}
        />
      </label>
      {value.type === "interval" ? (
        <label>
          Every (minutes)
          <Input
            type="number"
            min={1}
            value={value.minutes}
            onChange={(event) => onChange({ type: "interval", minutes: Math.max(1, Number(event.target.value) || 1) })}
          />
        </label>
      ) : null}
      {value.type === "cron" ? (
        <>
          <label>
            Cron expression
            <Input
              value={value.expression}
              onChange={(event) => onChange({ type: "cron", expression: event.target.value, timezone: value.timezone })}
            />
          </label>
          <label>
            Timezone
            <SelectField
              value={value.timezone}
              onValueChange={(timezone) => onChange({ type: "cron", expression: value.expression, timezone })}
              options={timezones}
            />
          </label>
          <div className="col-span-full">
            <p className="small muted">Next 5 runs</p>
            {cronPreview.error ? (
              <p className="small text-destructive">{cronPreview.error}</p>
            ) : (
              <ol className="mt-2 space-y-1 font-mono text-sm text-muted-foreground">
                {cronPreview.runs.map((run) => (
                  <li key={run}>{run}</li>
                ))}
              </ol>
            )}
          </div>
        </>
      ) : null}
    </div>
  );
}
