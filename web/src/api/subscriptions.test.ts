import { afterEach, describe, expect, test } from "bun:test";
import { errorMessage } from "./errors";

const originalFetch = globalThis.fetch;
const OriginalRequest = globalThis.Request;

function installFetch(): Array<[RequestInfo | URL, RequestInit | undefined]> {
  const requests: Array<[RequestInfo | URL, RequestInit | undefined]> = [];
  Object.defineProperty(globalThis, "Request", {
    configurable: true,
    value: class TestRequest extends OriginalRequest {
      constructor(input: RequestInfo | URL, init?: RequestInit) {
        super(
          typeof input === "string" && input.startsWith("/")
            ? `http://localhost${input}`
            : input,
          init,
        );
      }
    },
  });
  globalThis.fetch = Object.assign(
    async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push([input, init]);
      return Response.json({ id: "subscription-id" }, { status: 201 });
    },
    { preconnect: originalFetch.preconnect },
  );
  return requests;
}

afterEach(() => {
  globalThis.fetch = originalFetch;
  globalThis.Request = OriginalRequest;
});

async function loadSubscriptionsApi() {
  Object.defineProperty(globalThis, "document", {
    configurable: true,
    value: { baseURI: "http://localhost/" },
  });
  try {
    return await import("./subscriptions");
  } finally {
    Reflect.deleteProperty(globalThis, "document");
  }
}

describe("subscriptions API boundary", () => {
  test("serializes uncapped and positive subscription caps exactly", async () => {
    const requests = installFetch();
    const { addSubscription } = await loadSubscriptionsApi();

    await addSubscription(
      "https://music.youtube.com/playlist?list=liked",
      null,
    );

    const request = requests[0]?.[0];
    expect(request).toBeInstanceOf(OriginalRequest);
    expect(new URL((request as Request).url).pathname).toBe(
      "/api/subscriptions",
    );
    expect(await (request as Request).json()).toEqual({
      url: "https://music.youtube.com/playlist?list=liked",
      max_items: null,
    });

    await addSubscription(
      "https://music.youtube.com/playlist?list=archive",
      500,
    );

    const cappedRequest = requests[1]?.[0] as Request;
    expect(await cappedRequest.json()).toEqual({
      url: "https://music.youtube.com/playlist?list=archive",
      max_items: 500,
    });
  });
});

describe("errorMessage", () => {
  test("returns ErrorResponse.message when present", () => {
    const body = {
      error: "authentication_required",
      message: "Authentication failed. Please re-upload your cookies.",
    };
    expect(errorMessage(body, "fallback")).toBe(
      "Authentication failed. Please re-upload your cookies.",
    );
  });

  test("returns HTTPValidationError detail[0].msg when present", () => {
    const body = { detail: [{ msg: "URL is not a supported YouTube URL" }] };
    expect(errorMessage(body, "fallback")).toBe(
      "URL is not a supported YouTube URL",
    );
  });

  test("falls back when message is empty/whitespace", () => {
    expect(errorMessage({ message: "   " }, "fallback")).toBe("fallback");
  });

  test("falls back on unknown shape", () => {
    expect(errorMessage({ unexpected: true }, "fallback")).toBe("fallback");
    expect(errorMessage(null, "fallback")).toBe("fallback");
    expect(errorMessage(undefined, "fallback")).toBe("fallback");
    expect(errorMessage("not an object", "fallback")).toBe("fallback");
  });
});
