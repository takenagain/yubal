export type ParsedSubscriptionCap =
  | {
      maxItems: number | null;
      isValid: true;
      errorMessage: undefined;
    }
  | {
      maxItems: undefined;
      isValid: false;
      errorMessage: string;
    };

export function parseSubscriptionCapInput(
  input: string,
): ParsedSubscriptionCap {
  const normalized = input.trim();
  if (normalized === "") {
    return {
      maxItems: null,
      isValid: true,
      errorMessage: undefined,
    };
  }

  const maxItems = /^\d+$/.test(normalized) ? Number(normalized) : Number.NaN;
  if (!Number.isSafeInteger(maxItems) || maxItems < 1 || maxItems > 10_000) {
    return {
      maxItems: undefined,
      isValid: false,
      errorMessage:
        "Enter a whole number from 1 to 10,000, or leave blank for all tracks",
    };
  }

  return {
    maxItems,
    isValid: true,
    errorMessage: undefined,
  };
}
