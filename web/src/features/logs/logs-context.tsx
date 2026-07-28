/* eslint-disable react-refresh/only-export-components */

import { createContext, useContext, type ReactNode } from "react";
import { useLogs, type UseLogsResult } from "./use-logs";

const LogsContext = createContext<UseLogsResult | null>(null);

export function LogsProvider({ children }: { children: ReactNode }) {
  const logs = useLogs();
  return <LogsContext.Provider value={logs}>{children}</LogsContext.Provider>;
}

export function useLogsContext(): UseLogsResult {
  const context = useContext(LogsContext);
  if (!context) {
    throw new Error("useLogsContext must be used within a LogsProvider");
  }
  return context;
}
