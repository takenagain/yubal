import { expect, test } from "bun:test";
import { appRoutePaths } from "./route-paths";

test("includes the dedicated status page in the router's path contract", () => {
  expect(Object.values(appRoutePaths)).toContain("/status");
});
