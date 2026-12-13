import type { WorkflowDispatchDeliveryState } from "./types.js";

export class WorkflowDispatchError extends Error {
  readonly code = "WORKFLOW_DISPATCH_ERROR" as const;
  readonly deliveryState: WorkflowDispatchDeliveryState;

  constructor(message: string, deliveryState: WorkflowDispatchDeliveryState) {
    super(message);
    this.name = "WorkflowDispatchError";
    this.deliveryState = deliveryState;
  }
}

export class WorkflowTaskNotPendingError extends Error {
  readonly code = "WORKFLOW_TASK_NOT_PENDING" as const;
  constructor(runId: string, taskId: string) {
    super(`Task ${taskId} of run ${runId} is not waiting for a response.`);
    this.name = "WorkflowTaskNotPendingError";
  }
}

export class WorkflowTaskResponseInvalidError extends Error {
  readonly code = "WORKFLOW_TASK_RESPONSE_INVALID" as const;
  readonly problems: readonly string[];
  constructor(taskId: string, problems: readonly string[]) {
    super(`Response to task ${taskId} is invalid: ${problems.join(" ")}`);
    this.name = "WorkflowTaskResponseInvalidError";
    this.problems = [...problems];
  }
}

/**
 * A run request the engine refuses before dispatching it: an invalid run option, or an artifact
 * reference in the input whose retained bytes are unknown or no longer match it.
 */
export class InvalidWorkflowRunRequestError extends Error {
  readonly code = "INVALID_WORKFLOW_RUN_REQUEST" as const;
  /** Where in the request the problem is, for example `maxWorkers` or `input.image`. */
  readonly path: string;

  constructor(path: string, message: string) {
    super(`${path}: ${message}`);
    this.name = "InvalidWorkflowRunRequestError";
    this.path = path;
  }
}
