import { describe, expect, it } from "bun:test";
import { formatDuration, jobDuration } from "../../web/src/job-duration.ts";

describe("job duration", () => {
  it("formats sub-second, seconds, minutes, hours, and days", () => {
    expect(formatDuration(0)).toBe("0 ms");
    expect(formatDuration(76)).toBe("76 ms");
    expect(formatDuration(1500)).toBe("1.5s");
    expect(formatDuration(65_000)).toBe("1m 5s");
    expect(formatDuration(3_660_000)).toBe("1h 1m");
    expect(formatDuration(90_000_000)).toBe("1d 1h");
  });

  it("computes completed and running durations from job timestamps", () => {
    expect(
      jobDuration({
        status: "succeeded",
        started_at: "2026-12-10T07:28:30.000Z",
        finished_at: "2026-12-10T07:28:35.000Z",
      }),
    ).toBe("5.0s");
    expect(
      jobDuration(
        { status: "running", started_at: "2026-12-10T07:28:30.000Z", finished_at: null },
        new Date("2026-12-10T07:28:31.500Z").getTime(),
      ),
    ).toBe("1.5s");
    expect(
      jobDuration(
        { status: "claimed", started_at: "2026-12-10T07:28:30.000Z", finished_at: null },
        new Date("2026-12-10T07:28:31.500Z").getTime(),
      ),
    ).toBe("1.5s");
  });

  it("shows no duration for jobs that have not started or have invalid timestamps", () => {
    expect(jobDuration({ status: "pending", started_at: null, finished_at: null })).toBe("—");
    expect(
      jobDuration({
        status: "failed",
        started_at: "2026-12-10T07:28:35.000Z",
        finished_at: "2026-12-10T07:28:30.000Z",
      }),
    ).toBe("—");
  });
});
