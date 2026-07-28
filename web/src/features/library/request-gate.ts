export interface LatestRequestToken {
  signal: AbortSignal;
  isCurrent: () => boolean;
  cancel: () => void;
}

export class LatestRequestGate {
  private generation = 0;
  private controller: AbortController | null = null;

  begin(): LatestRequestToken {
    this.controller?.abort();
    const controller = new AbortController();
    const generation = ++this.generation;
    this.controller = controller;

    return {
      signal: controller.signal,
      isCurrent: () =>
        !controller.signal.aborted && generation === this.generation,
      cancel: () => controller.abort(),
    };
  }

  cancel(): void {
    this.generation += 1;
    this.controller?.abort();
    this.controller = null;
  }
}
