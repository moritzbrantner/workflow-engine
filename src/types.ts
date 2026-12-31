import type {
  WorkflowArtifactReference,
  WorkflowArtifactStore,
  WorkflowRunResults,
} from "./artifacts.js";
import type {
  WorkflowLiveRunListener,
  WorkflowLiveRunStatus,
  WorkflowRunLiveEvent,
} from "./live-runs.js";

export type ExecutableWorkflowPort = {
  id: string;
  optional?: boolean;
  defaultValue?: unknown;
  /** Workflow Editor port payload; `mediaType` labels retained binary outputs. */
  payload?: { mode?: string; mediaType?: string };
};

export type ExecutableWorkflowNode = {
  id: string;
  label?: string;
  kind: string;
  inputs?: ExecutableWorkflowPort[];
  outputs?: ExecutableWorkflowPort[];
  data?: Record<string, unknown>;
  /**
   * Compiled-v2 bounded iteration (workflow-editor `control.iterate`). The engine validates its
   * structure and stores/dispatches it unchanged; the runner executes it.
   */
  iteration?: Record<string, unknown>;
  /** Compiled human task contract (workflow-editor `human.task.approval` / `human.task.input`). */
  humanTask?: unknown;
  /** Version 3 Workflow Reference; Runner executes it and enforces maxDepth. */
  workflowRef?: { workflow: string; maxDepth?: number };
};

export type ExecutableWorkflowEdge = {
  id: string;
  sourceNodeId: string;
  sourcePortId: string;
  targetNodeId: string;
  targetPortId: string;
};

export type ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled";
  /** 1 for plain DAGs; 2 adds bounded iteration; 3 adds the Workflow Reference closure. */
  version: 1 | 2 | 3;
  nodes: ExecutableWorkflowNode[];
  edges: ExecutableWorkflowEdge[];
  order: string[];
  /** TypeScript declarations the compiled port types refer to (workflow-editor). */
  typeDeclarations?: string;
  /** Version 3: frozen referenced definitions keyed `<documentId>@<version>` (opaque here). */
  workflows?: Record<string, Record<string, unknown>>;
};

/**
 * How a run executes (Workflow Editor Decision Atlas 5.17): `real` work, or a `simulated` isolated
 * test run whose dispatcher runs mocked operations.
 */
export type WorkflowRunMode = "real" | "simulated";

export type WorkflowRunDispatchRequest = {
  runId: string;
  workflow: ExecutableWorkflow;
  /**
   * The run's input. Artifact references (`{ kind: "artifact", artifactId, ... }`) arrive as the
   * exact retained bytes (`Uint8Array`); the run record keeps the references.
   */
  input?: Record<string, unknown>;
  context?: Record<string, unknown>;
  idempotencyKey: string;
  /** Continues the same run from its persisted checkpoint with the host's verified response. */
  resume?: { checkpoint: unknown; response: unknown };
  /**
   * Present when the run was started with an explicit mode. A dispatcher asked for `simulated`
   * runs mocked operations; the engine labels the run simulated either way.
   */
  mode?: WorkflowRunMode;
  /** Simultaneous node executions for this run (Workflow Runner TECH-012). */
  maxWorkers?: number;
};

/**
 * Optional live lifecycle observer passed beside the (plain data) dispatch request. Dispatchers
 * that support it report events while the run executes; the engine keeps them only as ephemeral
 * status. Dispatchers that ignore it keep working unchanged.
 */
export type WorkflowRunDispatchObserver = {
  onEvent(event: WorkflowRunLiveEvent): void;
};

/** Fields every dispatch result may carry. */
export type WorkflowRunDispatchResultBase = {
  /**
   * The lifecycle events of this dispatch. A dispatch with `resume` reports only what happened
   * since the resumption (Runner starts with `run.resumed`); the engine appends them to the events
   * the run recorded before its wait.
   */
  events?: readonly unknown[];
  /**
   * True when the dispatcher ran mocked operations (an isolated test run, Workflow Editor
   * Decision Atlas 5.17) rather than real work. The run and its artifacts are labelled simulated.
   */
  simulated?: boolean;
};

export type WorkflowRunDispatchResult = WorkflowRunDispatchResultBase &
  (
    | {
        status: "succeeded";
        /**
         * Named outputs. Binary values (`Uint8Array`, `ArrayBuffer`) are retained in the
         * engine's artifact store and recorded as `WorkflowArtifactReference`s.
         */
        output: unknown;
      }
    | { status: "failed"; error: unknown }
    | { status: "cancelled" }
    /**
     * The run paused at a waiting step (Engine TECH-001). `checkpoint` is the runner's JSON-safe
     * continuation; its `waiting` names the node, task id and request (Runner #30 format).
     */
    | { status: "suspended"; checkpoint: unknown }
  );

export type WorkflowRunDispatcher = {
  dispatch(
    request: WorkflowRunDispatchRequest,
    observer?: WorkflowRunDispatchObserver,
  ): Promise<WorkflowRunDispatchResult>;
};

export type WorkflowDispatchDeliveryState = "not-dispatched" | "unknown";

export type WorkflowDefinition = {
  workflowId: string;
  version: number;
  digest: string;
  workflow: ExecutableWorkflow;
  createdAt: string;
};

export type WorkflowTriggerBase = {
  id: string;
  workflowId: string;
  workflowVersion?: number;
  enabled: boolean;
  /**
   * Frozen JSON-safe input values (for example Workflow Editor's resolved input profile) bound to
   * every run this trigger starts. Each run's input is these values with the occurrence data laid
   * over them: occurrence fields (`scheduledAt`; webhook `body`, `headers`, `query`; manual caller
   * input) win on a key collision. Re-registering changes only later occurrences.
   */
  input?: Record<string, unknown>;
};

export type ManualWorkflowTrigger = WorkflowTriggerBase & {
  type: "manual";
};

export type CronWorkflowTrigger = WorkflowTriggerBase & {
  type: "cron";
  cron: string;
};

export type WebhookWorkflowTrigger = WorkflowTriggerBase & {
  type: "webhook";
  path: string;
  method: string;
};

/**
 * An external event trigger (Workflow Editor's `event` trigger): a file arrival, a repository
 * event or another observed occurrence a host adapter delivers through `handleEvent`.
 */
export type EventWorkflowTrigger = WorkflowTriggerBase & {
  type: "event";
  /** Event source the host delivers, for example `file` or `repository`. */
  source: string;
  /** Event name within the source, for example `created` or `push`. */
  event: string;
  /**
   * Glob matched against the delivered event's `subject` (a file path or a ref): `*` and `?`
   * stay within one `/` segment, `**` spans segments. Without a filter every subject matches.
   */
  filter?: string;
};

export type WorkflowTrigger =
  | ManualWorkflowTrigger
  | CronWorkflowTrigger
  | WebhookWorkflowTrigger
  | EventWorkflowTrigger;

export type WorkflowTriggerInput =
  | (Omit<ManualWorkflowTrigger, "id" | "enabled"> & { id?: string; enabled?: boolean })
  | (Omit<CronWorkflowTrigger, "id" | "enabled"> & { id?: string; enabled?: boolean })
  | (Omit<WebhookWorkflowTrigger, "id" | "enabled" | "method"> & {
      id?: string;
      enabled?: boolean;
      method?: string;
    })
  | (Omit<EventWorkflowTrigger, "id" | "enabled"> & { id?: string; enabled?: boolean });

export type WorkflowRunStatus =
  | "queued"
  | "running"
  | "waiting"
  | "interrupted"
  | "succeeded"
  | "failed"
  | "cancelled";

export type WorkflowRunFailureKind = "workflow" | "dispatch";
export type WorkflowRunRecoveryDisposition = "retryable" | "manual";

export type WorkflowScheduleClaim = {
  triggerId: string;
  scheduledAt: string;
  idempotencyKey: string;
};

export type WorkflowRunRecord = {
  id: string;
  workflowId: string;
  workflowVersion: number;
  workflowDigest: string;
  triggerId?: string;
  idempotencyKey: string;
  status: WorkflowRunStatus;
  dispatchAttempts: number;
  input: Record<string, unknown>;
  context: Record<string, unknown>;
  output?: unknown;
  error?: unknown;
  /**
   * The lifecycle events the dispatcher reported, in order. A run that waited keeps the events
   * from before each wait, followed by those of each continuation.
   */
  events?: readonly unknown[];
  failureKind?: WorkflowRunFailureKind;
  recoveryDisposition?: WorkflowRunRecoveryDisposition;
  /** Present while the run is `waiting` for a human task (or another host-declared wait). */
  waiting?: WorkflowRunWait;
  /** References to binary outputs retained in the artifact store; the bytes never live here. */
  artifacts?: WorkflowArtifactReference[];
  /**
   * True when the run was started in `simulated` mode or a dispatch of it reported mocked
   * operations (`simulated` results).
   */
  simulated?: boolean;
  /** The mode the run was explicitly started with; re-sent on every dispatch attempt. */
  mode?: WorkflowRunMode;
  /** Per-run worker limit the run was started with; re-sent on every dispatch attempt. */
  maxWorkers?: number;
  createdAt: string;
  startedAt?: string;
  finishedAt?: string;
};

/** The persisted wait of a suspended run (Engine TECH-001). */
export type WorkflowRunWait = {
  nodeId: string;
  taskId: string;
  /** Compiled human task contract of the waiting node (workflow-editor #105), when it has one. */
  humanTask?: unknown;
  request?: unknown;
  /** The runner's JSON-safe continuation checkpoint, dispatched back on resume. */
  checkpoint: unknown;
  since: string;
};

/** A waiting task a host can show to the person who may answer it. */
export type WorkflowPendingTask = {
  runId: string;
  workflowId: string;
  workflowVersion: number;
  nodeId: string;
  taskId: string;
  humanTask?: unknown;
  request?: unknown;
  since: string;
};

export type RespondToWorkflowTaskInput = {
  runId: string;
  taskId: string;
  /** The host has already authorized the responder; the engine validates the payload. */
  response: unknown;
};

/**
 * Optional typed check for human input responses, e.g. workflow-editor's
 * `validateWorkflowEditorHumanTaskResponse`. Returns problem messages; empty means valid.
 */
export type WorkflowHumanTaskResponseValidator = (
  humanTask: unknown,
  response: unknown,
  options: { typeDeclarations?: string },
) => readonly string[];

export type WorkflowRunClaimOptions = {
  /**
   * Claim a `waiting` run whose pending task has this id, exactly once, to resume it. The claimed
   * record keeps its `events`; every other claim starts the run again and clears them.
   */
  resumeTaskId?: string;
};

export type WorkflowEngineStore = {
  /**
   * Atomically reserves one workflow version.
   * Returns the persisted definition when the same version/digest already exists and throws
   * WorkflowDefinitionVersionConflictError when the version is occupied by different content.
   */
  saveDefinition(definition: WorkflowDefinition): WorkflowDefinition;
  listDefinitions(workflowId: string): WorkflowDefinition[];
  saveTrigger(trigger: WorkflowTrigger): void;
  getTrigger(triggerId: string): WorkflowTrigger | undefined;
  listTriggers(): WorkflowTrigger[];
  /**
   * Atomically claims one scheduled trigger occurrence.
   * Returns false when the same (triggerId, scheduledAt) occurrence was already claimed.
   */
  claimSchedule(claim: WorkflowScheduleClaim): boolean;
  /**
   * Atomically claims a schedule occurrence and persists its initial queued run.
   */
  claimScheduleRun(claim: WorkflowScheduleClaim, run: WorkflowRunRecord): boolean;
  saveRun(run: WorkflowRunRecord): void;
  /**
   * Atomically transitions a queued or retryable-interrupted run into a new running dispatch
   * attempt. Returns undefined when another owner already claimed or completed the run.
   */
  claimRunForDispatch(
    runId: string,
    startedAt: string,
    options?: WorkflowRunClaimOptions,
  ): WorkflowRunRecord | undefined;
  getRun(runId: string): WorkflowRunRecord | undefined;
  getRunByIdempotencyKey(idempotencyKey: string): WorkflowRunRecord | undefined;
  listRuns(): WorkflowRunRecord[];
};

export type WorkflowEngineOptions = {
  dispatcher: WorkflowRunDispatcher;
  store?: WorkflowEngineStore;
  /** Retains binary run outputs; in-memory when omitted. Pair a durable store with a durable one. */
  artifacts?: WorkflowArtifactStore;
  now?: () => Date;
  createId?: () => string;
  /** Typed validation of human task responses; structural checks always apply. */
  validateHumanTaskResponse?: WorkflowHumanTaskResponseValidator;
};

export type RegisterWorkflowInput = {
  workflowId: string;
  workflow: ExecutableWorkflow;
};

export type StartWorkflowRunInput = {
  workflowId: string;
  workflowVersion?: number;
  triggerId?: string;
  /** JSON-safe input; artifact references must name retained artifacts. */
  input?: Record<string, unknown>;
  context?: Record<string, unknown>;
  idempotencyKey?: string;
  /** `simulated` labels the run and its results simulated and is passed to the dispatcher. */
  mode?: WorkflowRunMode;
  /** Positive whole number of simultaneous node executions, passed to the dispatcher. */
  maxWorkers?: number;
};

/** A run that is persisted and dispatching; `completion` settles when the dispatch finishes. */
export type SubmittedWorkflowRun = {
  run: WorkflowRunRecord;
  completion: Promise<WorkflowRunRecord>;
};

export type WorkflowRecoveryResult = {
  recovered: WorkflowRunRecord[];
  ambiguous: WorkflowRunRecord[];
};

export type WebhookRequest = {
  path: string;
  method?: string;
  body?: unknown;
  headers?: Record<string, string>;
  query?: Record<string, string>;
};

/**
 * One observed external event, as a host adapter (file watcher, Git provider relay) delivers it.
 * Watching a filesystem or a provider is the adapter's concern, not the engine's.
 */
export type WorkflowEventOccurrence = {
  /** Event source, matched exactly against `EventWorkflowTrigger.source`. */
  source: string;
  /** Event name, matched exactly against `EventWorkflowTrigger.event`. */
  event: string;
  /**
   * Stable id of this occurrence from the observer, for example a provider delivery id or a path
   * with its modification time. Each trigger dispatches at most one run per occurrence id.
   */
  occurrenceId: string;
  /** What a trigger's `filter` matches: a file path, a branch or tag ref. */
  subject?: string;
  /** JSON-safe event data the run receives as `payload`. */
  payload?: unknown;
};

export type WorkflowEngine = {
  registerWorkflow(input: RegisterWorkflowInput): WorkflowDefinition;
  registerTrigger(input: WorkflowTriggerInput): WorkflowTrigger;
  fireTrigger(triggerId: string, input?: Record<string, unknown>): Promise<WorkflowRunRecord>;
  startRun(input: StartWorkflowRunInput): Promise<WorkflowRunRecord>;
  /**
   * Like `startRun`, but returns as soon as the queued run is persisted and its dispatch has
   * begun. Throws synchronously for an unknown workflow version or an invalid request.
   */
  submitRun(input: StartWorkflowRunInput): SubmittedWorkflowRun;
  recoverRuns(): Promise<WorkflowRecoveryResult>;
  handleWebhook(request: WebhookRequest): Promise<WorkflowRunRecord[]>;
  /**
   * Dispatches one run per enabled event trigger matching the occurrence. A trigger that already
   * dispatched this occurrence id (on any engine sharing the store, or before a restart) is
   * skipped. Resolves with the runs this call started, once their dispatches finish.
   */
  handleEvent(occurrence: WorkflowEventOccurrence): Promise<WorkflowRunRecord[]>;
  tick(now?: Date): Promise<WorkflowRunRecord[]>;
  getRun(runId: string): WorkflowRunRecord | undefined;
  /** Tasks of runs that are waiting for a response, oldest first. */
  listPendingTasks(): WorkflowPendingTask[];
  /**
   * Validates a host-authorized response, claims the waiting task exactly once and resumes the
   * same run from its checkpoint. Throws WorkflowTaskNotPendingError for stale or duplicate
   * responses and WorkflowTaskResponseInvalidError for a payload that fails validation.
   */
  respondToTask(input: RespondToWorkflowTaskInput): Promise<WorkflowRunRecord>;
  /**
   * Like `respondToTask`, but returns as soon as the task is claimed and the continuation of the
   * same run has begun: `run` is the claimed `running` record. Throws the same errors
   * synchronously, so a host can reject a stale, duplicate or invalid response before replying.
   */
  submitTaskResponse(input: RespondToWorkflowTaskInput): SubmittedWorkflowRun;
  /** Live node progress of a run this engine is dispatching right now; ephemeral. */
  getLiveRun(runId: string): WorkflowLiveRunStatus | undefined;
  /**
   * Notifies `listener` on each live change of a run and once more with its persisted terminal
   * status. Returns an unsubscribe function. Listener errors never affect the run.
   */
  observeRun(runId: string, listener: WorkflowLiveRunListener): () => void;
  listRuns(): WorkflowRunRecord[];
  /** A run's named outputs and artifact references in Workflow Editor's run-snapshot shape. */
  getRunResults(runId: string): WorkflowRunResults | undefined;
  /** Every retained artifact reference, oldest first. */
  listArtifacts(): WorkflowArtifactReference[];
  /** A retained artifact's reference and exact bytes. */
  readArtifact(
    artifactId: string,
  ): { artifact: WorkflowArtifactReference; bytes: Uint8Array } | undefined;
  listWorkflowVersions(workflowId: string): WorkflowDefinition[];
  listTriggers(): WorkflowTrigger[];
};
