import { describe, expect, test } from "bun:test";
import {
  initialJobsConnectionState,
  reduceJobsConnectionState,
} from "./jobs-connection-state";

describe("jobs SSE connection state", () => {
  test("ends initial loading when the first connection attempt goes offline", () => {
    const offline = reduceJobsConnectionState(
      initialJobsConnectionState,
      "error",
    );

    expect(offline).toEqual({
      isLoading: false,
      isOffline: true,
    });
  });

  test("keeps loading settled while the stream reconnects", () => {
    const offline = reduceJobsConnectionState(
      initialJobsConnectionState,
      "error",
    );
    const reconnected = reduceJobsConnectionState(offline, "opened");

    expect(reconnected).toEqual({
      isLoading: false,
      isOffline: false,
    });
  });
});
