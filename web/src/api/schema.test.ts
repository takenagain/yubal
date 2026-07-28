import { expect, test } from "bun:test";
import type { components } from "./schema";

type IsRequired<T, Key extends keyof T> =
  Record<never, never> extends Pick<T, Key> ? false : true;

test("CreateJobRequest accepts its required URL without defaulted fields", () => {
  const request: components["schemas"]["CreateJobRequest"] = {
    url: "https://music.youtube.com/playlist?list=PLtest",
  };

  expect(request).toEqual({
    url: "https://music.youtube.com/playlist?list=PLtest",
  });
});

test("durable queue responses always include deduplication outcomes", () => {
  const jobCreatedDeduplication: IsRequired<
    components["schemas"]["JobCreatedResponse"],
    "deduplicated"
  > = true;
  const subscriptionSyncDeduplication: IsRequired<
    components["schemas"]["SyncResponse"],
    "deduplicated"
  > = true;

  expect(jobCreatedDeduplication).toBe(true);
  expect(subscriptionSyncDeduplication).toBe(true);
});
