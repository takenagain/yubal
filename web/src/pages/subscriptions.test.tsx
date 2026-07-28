import { describe, expect, mock, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";

mock.module("@/features/subscriptions/use-subscriptions", () => ({
  useSubscriptions: () => ({
    subscriptions: [],
    schedulerStatus: null,
    isLoading: false,
    error: null,
    addSubscription: async () => true,
    updateSubscription: async () => undefined,
    deleteSubscription: async () => undefined,
    syncSubscription: async () => undefined,
    syncAll: async () => undefined,
  }),
}));

describe("SubscriptionsPage", () => {
  test("defaults manual subscriptions to an uncapped, accessible track limit", async () => {
    const { SubscriptionsPage } = await import("./subscriptions");

    const html = renderToStaticMarkup(createElement(SubscriptionsPage));

    expect(html).toContain('aria-label="Maximum tracks per sync (optional)"');
    expect(html).toContain("Leave blank to sync all tracks");
    expect(html).toContain('placeholder="All tracks"');
    expect(html).not.toContain('value="100"');
    expect(html).toContain('aria-label="YouTube Music subscriptions"');
  });

  test("announces an invalid cap without discarding what the user typed", async () => {
    const { SubscriptionCapInput } = await import("./subscriptions");

    const html = renderToStaticMarkup(
      createElement(SubscriptionCapInput, {
        value: "0",
        onChange: () => undefined,
      }),
    );

    expect(html).toContain('value="0"');
    expect(html).toContain('aria-invalid="true"');
    expect(html).toContain(
      "Enter a whole number from 1 to 10,000, or leave blank for all tracks",
    );
  });
});
