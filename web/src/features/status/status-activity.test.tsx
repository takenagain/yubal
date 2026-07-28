import { describe, expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import type { LogEntry } from "@/api/logs";
import { StatusActivityView } from "./status-activity";

function entry(overrides: Partial<LogEntry>): LogEntry {
  return {
    entry_type: "default",
    timestamp: "12:00:00",
    level: "INFO",
    message: "",
    phase: null,
    phase_num: null,
    event_type: null,
    current: null,
    total: null,
    status: null,
    stats: null,
    file_path: null,
    file_type: null,
    track_title: null,
    track_artist: null,
    header: null,
    ...overrides,
  };
}

function renderDiagnostic(message: string, level = "ERROR"): string {
  return renderToStaticMarkup(
    <StatusActivityView
      isOffline={false}
      entries={[entry({ level, message })]}
    />,
  );
}

describe("StatusActivityView", () => {
  test("shows safe current-session activity and a fixed error category", () => {
    const html = renderToStaticMarkup(
      <StatusActivityView
        isOffline={false}
        entries={[
          entry({ entry_type: "header", message: "Current playlist" }),
          entry({
            entry_type: "progress",
            event_type: "track_download",
            current: 2,
            total: 10,
            message: "Artist — Current song",
          }),
          entry({
            level: "ERROR",
            message:
              "Failed /mnt/private/Artist/song.opus authorization: Bearer secret-token cookie=session-secret",
          }),
        ]}
      />,
    );

    expect(html).toContain("Artist — Current song");
    expect(html).toContain("Backup error");
    expect(html).toContain('role="alert"');
    expect(html).not.toContain("Failed");
    expect(html).not.toContain("/mnt/private");
    expect(html).not.toContain("secret-token");
    expect(html).not.toContain("session-secret");
  });

  test("drops every Cookie pair after the first semicolon", () => {
    const html = renderDiagnostic(
      "Cookie: primary=COOKIE_PRIMARY_SENTINEL; secondary=COOKIE_SECONDARY_SENTINEL",
      "WARNING",
    );

    expect(html).toContain("Backup warning");
    expect(html).not.toContain("COOKIE_PRIMARY_SENTINEL");
    expect(html).not.toContain("COOKIE_SECONDARY_SENTINEL");
    expect(html).not.toContain("secondary=");
  });

  test("drops quoted authorization diagnostics in full", () => {
    const html = renderDiagnostic(
      'authorization="Bearer QUOTED_AUTH_SENTINEL" request rejected',
    );

    expect(html).toContain("Backup error");
    expect(html).not.toContain("QUOTED_AUTH_SENTINEL");
    expect(html).not.toContain("request rejected");
  });

  test("drops access_token diagnostics in full", () => {
    const html = renderDiagnostic(
      "oauth failed access_token=ACCESS_TOKEN_SENTINEL",
    );

    expect(html).toContain("Backup error");
    expect(html).not.toContain("ACCESS_TOKEN_SENTINEL");
    expect(html).not.toContain("oauth failed");
  });

  test("drops raw messages from structured failed-status entries", () => {
    const html = renderToStaticMarkup(
      <StatusActivityView
        isOffline={false}
        entries={[
          entry({
            entry_type: "status",
            level: "INFO",
            status: "failed",
            message:
              "STATUS_SOURCE_SENTINEL access_token=STATUS_TOKEN_SENTINEL",
          }),
        ]}
      />,
    );

    expect(html).toContain("Backup item failed");
    expect(html).toContain('role="alert"');
    expect(html).not.toContain("STATUS_SOURCE_SENTINEL");
    expect(html).not.toContain("STATUS_TOKEN_SENTINEL");
  });

  test("drops multiline diagnostics and path sentinels in full", () => {
    const html = renderDiagnostic(
      "MULTILINE_SENTINEL\n/mnt/private/PATH_SENTINEL/song.opus\ntrailing diagnostics",
      "CRITICAL",
    );

    expect(html).toContain("Critical backup error");
    expect(html).not.toContain("MULTILINE_SENTINEL");
    expect(html).not.toContain("PATH_SENTINEL");
    expect(html).not.toContain("trailing diagnostics");
  });

  test("has accessible empty and offline states", () => {
    const empty = renderToStaticMarkup(
      <StatusActivityView entries={[]} isOffline={false} />,
    );
    const offline = renderToStaticMarkup(
      <StatusActivityView entries={[]} isOffline />,
    );

    expect(empty).toContain('role="status"');
    expect(empty).toContain("No backup activity yet");
    expect(offline).toContain('role="alert"');
    expect(offline).toContain("Activity stream is reconnecting");
  });
});
