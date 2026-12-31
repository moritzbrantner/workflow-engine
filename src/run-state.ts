import { isDeepStrictEqual } from "node:util";

import type { WorkflowRunClaimOptions, WorkflowRunRecord, WorkflowRunStatus } from "./types.js";

export class InvalidWorkflowRunTransitionError extends Error {
  readonly code = "INVALID_WORKFLOW_RUN_TRANSITION" as const;
  readonly runId: string;
  readonly fromStatus: WorkflowRunStatus | undefined;
  readonly toStatus: WorkflowRunStatus;

  constructor(
    runId: string,
    fromStatus: WorkflowRunStatus | undefined,
    toStatus: WorkflowRunStatus,
    detail: string,
  ) {
    super(
      `Invalid workflow run transition for ${runId}: ${fromStatus ?? "<new>"} -> ${toStatus}: ${detail}`,
    );
    this.name = "InvalidWorkflowRunTransitionError";
    this.runId = runId;
    this.fromStatus = fromStatus;
    this.toStatus = toStatus;
  }
}

const allowedTransitions: Readonly<Record<WorkflowRunStatus, ReadonlySet<WorkflowRunStatus>>> = {
  queued: new Set(["queued", "running", "cancelled"]),
  running: new Set(["running", "waiting", "succeeded", "failed", "cancelled", "interrupted"]),
  waiting: new Set(["waiting", "running", "cancelled"]),
  interrupted: new Set(["interrupted", "running", "failed", "cancelled"]),
  succeeded: new Set(["succeeded"]),
  failed: new Set(["failed"]),
  cancelled: new Set(["cancelled"]),
};

function immutableIdentity(run: WorkflowRunRecord) {
  return {
    workflowId: run.workflowId,
    workflowVersion: run.workflowVersion,
    workflowDigest: run.workflowDigest,
    triggerId: run.triggerId,
    idempotencyKey: run.idempotencyKey,
    input: run.input,
    context: run.context,
    createdAt: run.createdAt,
  };
}

export function assertWorkflowRunTransition(
  previous: WorkflowRunRecord | undefined,
  next: WorkflowRunRecord,
): void {
  if (!previous) {
    if (next.status !== "queued") {
      throw new InvalidWorkflowRunTransitionError(
        next.id,
        undefined,
        next.status,
        "new runs must start queued",
      );
    }
    if (next.dispatchAttempts !== 0) {
      throw new InvalidWorkflowRunTransitionError(
        next.id,
        undefined,
        next.status,
        "new runs must start with zero dispatch attempts",
      );
    }
    return;
  }

  if (!isDeepStrictEqual(immutableIdentity(previous), immutableIdentity(next))) {
    throw new InvalidWorkflowRunTransitionError(
      next.id,
      previous.status,
      next.status,
      "run identity, workflow binding, input, context, and idempotency key are immutable",
    );
  }

  if (next.dispatchAttempts < previous.dispatchAttempts) {
    throw new InvalidWorkflowRunTransitionError(
      next.id,
      previous.status,
      next.status,
      "dispatch attempt count cannot decrease",
    );
  }

  if (!allowedTransitions[previous.status].has(next.status)) {
    throw new InvalidWorkflowRunTransitionError(
      next.id,
      previous.status,
      next.status,
      "the previous state is terminal or the transition is not recoverable",
    );
  }
}

export function prepareWorkflowRunForDispatch(
  current: WorkflowRunRecord,
  startedAt: string,
  options: WorkflowRunClaimOptions = {},
): WorkflowRunRecord | undefined {
  const claimable =
    options.resumeTaskId === undefined
      ? current.status === "queued" ||
        (current.status === "interrupted" && current.recoveryDisposition === "retryable")
      : current.status === "waiting" && current.waiting?.taskId === options.resumeTaskId;
  if (!claimable) {
    return undefined;
  }

  const next = structuredClone(current);
  next.status = "running";
  next.dispatchAttempts += 1;
  next.startedAt ??= startedAt;
  delete next.output;
  delete next.error;
  if (options.resumeTaskId === undefined) {
    // A first dispatch or a retry runs the whole workflow again. A resumed run continues: the
    // events recorded before its wait stay, and the continuation's events are appended to them.
    delete next.events;
  }
  delete next.failureKind;
  delete next.recoveryDisposition;
  delete next.finishedAt;
  delete next.waiting;
  assertWorkflowRunTransition(current, next);
  return next;
}
