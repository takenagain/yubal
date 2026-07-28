import { defineConfig } from "@playwright/test";
import path from "path";

const ROOT = path.resolve(__dirname, "..");
const reuseExistingServer = process.env.YUBAL_E2E_REUSE_SERVERS === "true";
const chromiumExecutable = process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH;

function serverEnv(name: string, extra: Record<string, string> = {}) {
  return {
    YUBAL_ROOT: ROOT,
    YUBAL_DATA: `/tmp/yubal-e2e-${name}/data`,
    YUBAL_CONFIG: `/tmp/yubal-e2e-${name}/config`,
    YUBAL_SCHEDULER_ENABLED: "false",
    YUBAL_LOG_LEVEL: "WARNING",
    ...extra,
  };
}

export default defineConfig({
  testDir: "./tests",
  timeout: 15_000,
  retries: 0,
  fullyParallel: false,
  use: {
    headless: true,
    launchOptions: chromiumExecutable
      ? { executablePath: chromiumExecutable }
      : undefined,
  },
  projects: [
    {
      name: "default",
      use: { baseURL: "http://127.0.0.1:8900" },
    },
    {
      name: "subfolder",
      use: { baseURL: "http://127.0.0.1:8901/yubal/" },
    },
  ],
  webServer: [
    {
      command: `uv run --package yubal-api uvicorn yubal_api.api.app:app --host 127.0.0.1 --port 8900`,
      url: "http://127.0.0.1:8900/api/health",
      reuseExistingServer,
      timeout: 30_000,
      env: serverEnv("default"),
    },
    {
      command: `uv run --package yubal-api uvicorn yubal_api.api.app:app --host 127.0.0.1 --port 8901`,
      url: "http://127.0.0.1:8901/yubal/api/health",
      reuseExistingServer,
      timeout: 30_000,
      env: serverEnv("subfolder", { YUBAL_BASE_PATH: "/yubal" }),
    },
  ],
});
