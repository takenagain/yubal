import { describe, expect, test } from "bun:test";
import { startStatusPolling } from "./use-dashboard-status";

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

describe("startStatusPolling", () => {
  test("loads immediately, prevents overlapping polls, and stops cleanly", async () => {
    const first = deferred<number>();
    const values: number[] = [];
    let calls = 0;
    let interval: (() => void) | undefined;
    let cleared = false;
    const scheduler = {
      setInterval(callback: () => void, milliseconds: number) {
        expect(milliseconds).toBe(5_000);
        interval = callback;
        return "status-interval";
      },
      clearInterval(handle: unknown) {
        expect(handle).toBe("status-interval");
        cleared = true;
      },
    };
    const load = () => {
      calls += 1;
      return calls === 1 ? first.promise : Promise.resolve(2);
    };

    const stop = startStatusPolling(load, {
      onValue: (value) => values.push(value),
      onError: () => undefined,
      scheduler,
    });

    expect(calls).toBe(1);
    interval?.();
    expect(calls).toBe(1);

    first.resolve(1);
    await first.promise;
    await Promise.resolve();
    interval?.();
    await Promise.resolve();
    await Promise.resolve();
    expect(calls).toBe(2);
    expect(values).toEqual([1, 2]);

    stop();
    interval?.();
    expect(cleared).toBe(true);
    expect(calls).toBe(2);
  });

  test("reports poll failures without stopping later refreshes", async () => {
    const errors: string[] = [];
    let interval: (() => void) | undefined;
    let calls = 0;
    const scheduler = {
      setInterval(callback: () => void) {
        interval = callback;
        return 1;
      },
      clearInterval() {},
    };

    startStatusPolling(
      () => {
        calls += 1;
        return calls === 1
          ? Promise.reject(new Error("offline"))
          : Promise.resolve("recovered");
      },
      {
        onValue: () => undefined,
        onError: (reason) =>
          errors.push(reason instanceof Error ? reason.message : "unknown"),
        scheduler,
      },
    );

    await Promise.resolve();
    await Promise.resolve();
    interval?.();
    await Promise.resolve();
    await Promise.resolve();

    expect(errors).toEqual(["offline"]);
    expect(calls).toBe(2);
  });
});
