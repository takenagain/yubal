import { describe, expect, test } from "bun:test";
import { parseSubscriptionCapInput } from "./subscription-form-model";

describe("parseSubscriptionCapInput", () => {
  test("treats blank input as an uncapped subscription", () => {
    expect(parseSubscriptionCapInput("   ")).toEqual({
      maxItems: null,
      isValid: true,
      errorMessage: undefined,
    });
  });

  test("preserves a positive whole-number cap", () => {
    expect(parseSubscriptionCapInput("500")).toEqual({
      maxItems: 500,
      isValid: true,
      errorMessage: undefined,
    });
  });

  test("rejects values outside the API contract instead of coercing them", () => {
    for (const input of ["0", "-1", "1.5", "10001", "tracks"]) {
      expect(parseSubscriptionCapInput(input)).toEqual({
        maxItems: undefined,
        isValid: false,
        errorMessage:
          "Enter a whole number from 1 to 10,000, or leave blank for all tracks",
      });
    }
  });
});
