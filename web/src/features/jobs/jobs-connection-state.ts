export interface JobsConnectionState {
  isLoading: boolean;
  isOffline: boolean;
}

export type JobsConnectionEvent = "opened" | "snapshot" | "error";

export const initialJobsConnectionState: JobsConnectionState = {
  isLoading: true,
  isOffline: false,
};

export function reduceJobsConnectionState(
  state: JobsConnectionState,
  event: JobsConnectionEvent,
): JobsConnectionState {
  if (event === "error") {
    return { isLoading: false, isOffline: true };
  }
  if (event === "snapshot") {
    return { isLoading: false, isOffline: false };
  }
  return { ...state, isOffline: false };
}
