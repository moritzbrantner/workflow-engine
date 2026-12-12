import type { WorkflowEngine, WorkflowRunRecord } from "./types.js";

/** Interval timers the ticker uses; tests inject a manual implementation. */
export type WorkflowScheduleTimers = {
  setInterval(callback: () => void, intervalMs: number): unknown;
  clearInterval(handle: unknown): void;
};

export type WorkflowScheduleTickerOptions = {
  engine: Pick<WorkflowEngine, "tick">;
  /** Clock observed on every interval; defaults to the system clock. */
  now?: () => Date;
  /** How often the clock is observed. Re-observing a minute never dispatches it twice. */
  intervalMs?: number;
  timers?: WorkflowScheduleTimers;
  /** Called with errors of an observation; the ticker keeps running. */
  onError?: (error: unknown) => void;
};

export type WorkflowScheduleTicker = {
  /** Observes the clock now and then on every interval. Calling it again has no effect. */
  start(): void;
  stop(): void;
  readonly running: boolean;
  /**
   * Observes one moment without waiting for earlier observations. Resolves with the runs the
   * observation started once they finish, or `[]` when it failed (reported through `onError`).
   */
  observe(at?: Date): Promise<WorkflowRunRecord[]>;
  /** Observations whose dispatches are still unresolved. */
  pendingObservations(): number;
  /** Resolves once every observation started so far has settled. */
  settled(): Promise<void>;
};

const defaultTimers: WorkflowScheduleTimers = {
  setInterval: (callback, intervalMs) => setInterval(callback, intervalMs),
  clearInterval: (handle) => clearInterval(handle as ReturnType<typeof setInterval>),
};

/**
 * The host's schedule ticker (TECH-002, TECH-003). Each observation calls `engine.tick()` and is
 * never awaited by the next one, so an occurrence whose run is still unresolved does not delay
 * later minutes. The engine's per-trigger, per-minute claim keeps re-observation idempotent.
 */
export function createWorkflowScheduleTicker(
  options: WorkflowScheduleTickerOptions,
): WorkflowScheduleTicker {
  const now = options.now ?? (() => new Date());
  const intervalMs = options.intervalMs ?? 5_000;
  const timers = options.timers ?? defaultTimers;
  const onError = options.onError ?? (() => {});
  const pending = new Set<Promise<WorkflowRunRecord[]>>();
  let handle: unknown;
  let running = false;

  const observe = (at: Date = now()): Promise<WorkflowRunRecord[]> => {
    const observation = options.engine.tick(at).catch((error: unknown) => {
      onError(error);
      return [];
    });
    pending.add(observation);
    void observation.finally(() => pending.delete(observation));
    return observation;
  };

  return {
    start() {
      if (running) return;
      running = true;
      void observe();
      handle = timers.setInterval(() => void observe(), intervalMs);
    },
    stop() {
      if (!running) return;
      running = false;
      timers.clearInterval(handle);
      handle = undefined;
    },
    get running() {
      return running;
    },
    observe,
    pendingObservations: () => pending.size,
    async settled() {
      while (pending.size > 0) {
        await Promise.allSettled(pending);
      }
    },
  };
}
