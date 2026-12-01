import { CronExpressionParser } from "cron-parser";
import { z } from "zod";
import { ConnectorError } from "./errors.ts";

export const scheduleSchema = z.discriminatedUnion("type", [
  z.object({ type: z.literal("manual") }),
  z.object({ type: z.literal("interval"), minutes: z.number().int().min(1).max(525_600) }),
  z.object({
    type: z.literal("cron"),
    expression: z.string().min(1),
    timezone: z.string().min(1).default("UTC"),
  }),
]);

export type Schedule = z.infer<typeof scheduleSchema>;

export const defaultSchedule: Schedule = { type: "manual" };

export function parseSchedule(value: unknown): Schedule {
  const parsed = scheduleSchema.safeParse(value);
  if (!parsed.success) {
    throw new ConnectorError("config", `invalid schedule: ${parsed.error.issues.map((issue) => issue.message).join("; ")}`);
  }
  if (parsed.data.type === "cron") {
    try {
      CronExpressionParser.parse(parsed.data.expression, { currentDate: new Date(), tz: parsed.data.timezone });
    } catch (error) {
      throw new ConnectorError("config", `invalid cron expression: ${error instanceof Error ? error.message : String(error)}`);
    }
  }
  return parsed.data;
}

/** Next scheduled instant strictly after `from`. Manual schedules return null. */
export function nextRunAt(schedule: Schedule, from: Date = new Date()): Date | null {
  if (schedule.type === "manual") return null;
  if (schedule.type === "interval") return new Date(from.getTime() + schedule.minutes * 60_000);
  const interval = CronExpressionParser.parse(schedule.expression, {
    currentDate: from,
    tz: schedule.timezone,
  });
  return interval.next().toDate();
}

export function describeSchedule(schedule: Schedule): string {
  if (schedule.type === "manual") return "manual";
  if (schedule.type === "interval") return `every ${schedule.minutes}m`;
  return `${schedule.expression} (${schedule.timezone})`;
}
