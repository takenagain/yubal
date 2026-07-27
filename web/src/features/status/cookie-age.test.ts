import { describe, expect, test } from "bun:test";
import { formatCookieAge } from "./cookie-age";

describe("formatCookieAge", () => {
  const cases = [
    {
      ageHours: 0,
      refresh_state: "fresh",
      remaining_low_seconds: 21_600,
      remaining_high_seconds: 43_200,
      expected: "Approximately 6–12 hours remaining",
    },
    {
      ageHours: 3,
      refresh_state: "fresh",
      remaining_low_seconds: 10_800,
      remaining_high_seconds: 32_400,
      expected: "Approximately 3–9 hours remaining",
    },
    {
      ageHours: 6,
      refresh_state: "recommended",
      remaining_low_seconds: 0,
      remaining_high_seconds: 21_600,
      expected: "Refresh recommended; may have up to 6 hours remaining",
    },
    {
      ageHours: 9,
      refresh_state: "recommended",
      remaining_low_seconds: 0,
      remaining_high_seconds: 10_800,
      expected: "Refresh recommended; may have up to 3 hours remaining",
    },
    {
      ageHours: 12,
      refresh_state: "overdue",
      remaining_low_seconds: 0,
      remaining_high_seconds: 0,
      expected: "Refresh overdue",
    },
  ] as const;

  for (const testCase of cases) {
    test(`formats the ${testCase.ageHours}-hour boundary`, () => {
      expect(
        formatCookieAge({
          configured: true,
          modified_at: "2026-07-27T00:00:00Z",
          age_seconds: testCase.ageHours * 3_600,
          refresh_state: testCase.refresh_state,
          remaining_low_seconds: testCase.remaining_low_seconds,
          remaining_high_seconds: testCase.remaining_high_seconds,
        }),
      ).toBe(testCase.expected);
    });
  }

  test("reports unavailable cookies without implying a countdown", () => {
    expect(
      formatCookieAge({
        configured: false,
        modified_at: null,
        age_seconds: null,
        refresh_state: "unavailable",
        remaining_low_seconds: 0,
        remaining_high_seconds: 0,
      }),
    ).toBe("Cookies unavailable");
  });
});
