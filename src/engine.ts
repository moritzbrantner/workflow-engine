import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";

import {
  createInMemoryWorkflowArtifactStore,
  isWorkflowArtifactId,
  resolveArtifactInputs,
  retainRunArtifacts,
  workflowRunResults,
} from "./artifacts.js";
import { matchesCron } from "./cron.js";
import { digestExecutableWorkflow } from "./digest.js";
import {
  InvalidWorkflowRunRequestError,
  WorkflowDispatchError,
  WorkflowTaskNotPendingError,
  WorkflowTaskResponseInvalidError,
} from "./engine-errors.js";
import {
  eventIdempotencyKey,
  eventOccurrenceInput,
  eventTriggerMatches,
  normalizeEventOccurrence,
} from "./events.js";
import { validateTaskResponse, waitFromCheckpoint } from "./human-tasks.js";
import {
  assertJsonSafe,
  assertOptionalJsonSafe,
  clone,
  withoutUndefinedFields,
} from "./json-value.js";
import { WorkflowLiveRuns } from "./live-runs.js";
import { createInMemoryWorkflowEngineStore } from "./memory-store.js";
import {
  WorkflowDefinitionVersionConflictError,
  WorkflowRunIdempotencyConflictError,
  WorkflowValueNotJsonSafeError,
} from "./store-errors.js";
import {
  normalizeTrigger,
  scheduledMinute,
  scheduleIdempotencyKey,
  triggerRunInput,
} from "./triggers.js";
import type {
  CronWorkflowTrigger,
  EventWorkflowTrigger,
  RespondToWorkflowTaskInput,
  StartWorkflowRunInput,
  SubmittedWorkflowRun,
  WebhookWorkflowTrigger,
  WorkflowDefinition,
  WorkflowEngine,
  WorkflowEngineOptions,
  WorkflowRecoveryResult,
  WorkflowRunRecord,
  WorkflowScheduleClaim,
} from "./types.js";
import { assertExecutableWorkflow } from "./validation.js";

export function createWorkflowEngine(options: WorkflowEngineOptions): WorkflowEngine {
  const store = options.store ?? createInMemoryWorkflowEngineStore();
  const artifacts = options.artifacts ?? createInMemoryWorkflowArtifactStore();
  const now = options.now ?? (() => new Date());
  const createId = options.createId ?? randomUUID;

  const resolveDefinition = (workflowId: string, version?: number): WorkflowDefinition => {
    const definitions = store.listDefinitions(workflowId);
    const definition =
      version === undefined
        ? definitions.at(-1)
        : definitions.find((candidate) => candidate.version === version);
    if (!definition) {
      throw new Error(
        version === undefined
          ? `Workflow ${workflowId} has no registered definition.`
          : `Workflow ${workflowId} version ${version} is not registered.`,
      );
    }
    return definition;
  };

  const activeRunIds = new Set<string>();
  const liveRuns = new WorkflowLiveRuns();

  const storedError = (error: unknown): unknown => {
    if (error instanceof WorkflowDispatchError) {
      return {
        code: error.code,
        message: error.message,
        deliveryState: error.deliveryState,
      };
    }
    if (error instanceof InvalidWorkflowRunRequestError) {
      return { code: error.code, name: error.name, message: error.message, path: error.path };
    }
    if (error instanceof WorkflowValueNotJsonSafeError) {
      return { code: error.code, name: error.name, message: error.message, path: error.path };
    }
    if (error instanceof Error) {
      return { name: error.name, message: error.message };
    }
    try {
      assertJsonSafe(error, "error");
    } catch (unsafe) {
      if (!(unsafe instanceof WorkflowValueNotJsonSafeError)) {
        throw unsafe;
      }
      return { name: "NonJsonDispatchError", message: unsafe.message };
    }
    return clone(error);
  };

  const definitionForRun = (run: WorkflowRunRecord): WorkflowDefinition => {
    const definition = resolveDefinition(run.workflowId, run.workflowVersion);
    if (definition.digest !== run.workflowDigest) {
      throw new Error(
        `Workflow run ${run.id} is bound to digest ${run.workflowDigest}, but registered version ${definition.version} has digest ${definition.digest}.`,
      );
    }
    return definition;
  };

  type DispatchAttempt = {
    dispatched: boolean;
    run: WorkflowRunRecord;
  };

  /** `waitingRun` is the run as it waited, before the response claimed it. */
  type DispatchResume = { checkpoint: unknown; response: unknown; waitingRun: WorkflowRunRecord };

  const dispatchRun = async (
    definition: WorkflowDefinition,
    runId: string,
  ): Promise<DispatchAttempt> => {
    const claimed = store.claimRunForDispatch(runId, now().toISOString());
    if (!claimed) {
      const current = store.getRun(runId);
      if (!current) {
        throw new Error(`Workflow run ${runId} no longer exists.`);
      }
      return { dispatched: false, run: current };
    }
    return dispatchClaimedRun(definition, claimed);
  };

  /** Dispatches a run this engine has just claimed; it is live before the first await. */
  const dispatchClaimedRun = async (
    definition: WorkflowDefinition,
    claimed: WorkflowRunRecord,
    resume?: DispatchResume,
  ): Promise<DispatchAttempt> => {
    let run = claimed;
    // Only a resumed run still has events here: the ones recorded before its wait. The dispatcher
    // reports the events of this dispatch alone, so they are appended to those.
    const earlierEvents = claimed.events;
    activeRunIds.add(run.id);
    liveRuns.begin(run.id, run.workflowId, run.workflowVersion, earlierEvents);

    try {
      const runId = run.id;
      const result = await options.dispatcher.dispatch(
        {
          runId,
          workflow: clone(definition.workflow),
          // Bytes are read from the artifact store for each attempt; the record keeps references.
          input: resolveArtifactInputs(artifacts, clone(run.input)),
          context: clone(run.context),
          idempotencyKey: run.idempotencyKey,
          ...(run.mode ? { mode: run.mode } : {}),
          ...(run.maxWorkers === undefined ? {} : { maxWorkers: run.maxWorkers }),
          ...(resume
            ? { resume: { checkpoint: clone(resume.checkpoint), response: clone(resume.response) } }
            : {}),
        },
        { onEvent: (event) => liveRuns.observe(runId, event) },
      );
      const finishedAt = now().toISOString();
      if (run.simulated === true || result.simulated === true) {
        run = { ...run, simulated: true };
      }
      if (result.status === "failed") {
        assertOptionalJsonSafe(result.error, "error");
      }
      if (result.status !== "succeeded") {
        // Durable stores persist JSON; a result they cannot store faithfully is parked as a
        // manual interruption below instead of being silently altered or replayed.
        assertOptionalJsonSafe(result.events, "events");
      }
      const events = result.events ? [...(earlierEvents ?? []), ...result.events] : earlierEvents;
      if (result.status === "suspended") {
        assertOptionalJsonSafe(result.checkpoint, "checkpoint");
        run = {
          ...run,
          status: "waiting",
          waiting: waitFromCheckpoint(definition, result.checkpoint, finishedAt),
          ...(events ? { events: clone(events) } : {}),
        };
      } else if (result.status === "succeeded") {
        // Binary outputs are retained host-side before the run is persisted; the record keeps
        // only their JSON-safe references.
        const retained = retainRunArtifacts({
          store: artifacts,
          workflow: definition.workflow,
          run,
          output: result.output,
          events,
          simulated: run.simulated === true,
          finishedAt,
        });
        run = {
          ...run,
          status: "succeeded",
          output: clone(retained.output),
          ...(retained.events ? { events: clone(retained.events) } : {}),
          ...(retained.artifacts.length > 0
            ? { artifacts: [...(run.artifacts ?? []), ...retained.artifacts] }
            : {}),
          finishedAt,
        };
      } else if (result.status === "cancelled") {
        run = {
          ...run,
          status: "cancelled",
          ...(events ? { events: clone(events) } : {}),
          finishedAt,
        };
      } else {
        run = {
          ...run,
          status: "failed",
          error: clone(result.error),
          ...(events ? { events: clone(events) } : {}),
          failureKind: "workflow",
          finishedAt,
        };
      }
    } catch (error) {
      const retryable =
        error instanceof WorkflowDispatchError && error.deliveryState === "not-dispatched";
      if (error instanceof InvalidWorkflowRunRequestError) {
        // An input artifact vanished or changed since the run was queued; the dispatcher was
        // never called, and retrying cannot bring the bytes back.
        run = {
          ...claimed,
          status: "failed",
          error: storedError(error),
          failureKind: "dispatch",
          finishedAt: now().toISOString(),
        };
      } else if (resume && retryable) {
        // The response never reached the dispatcher. The claim kept the events but dropped the
        // checkpoint, so a retry from this record would start the whole run again; the task waits
        // for an answer instead.
        const { waiting } = resume.waitingRun;
        run = {
          ...claimed,
          status: "waiting",
          ...(waiting ? { waiting } : {}),
          error: storedError(error),
          failureKind: "dispatch",
        };
      } else {
        run = {
          ...claimed,
          status: "interrupted",
          error: storedError(error),
          failureKind: "dispatch",
          recoveryDisposition: retryable ? "retryable" : "manual",
        };
      }
    }

    try {
      run = withoutUndefinedFields(run);
      store.saveRun(run);
      return { dispatched: true, run: clone(run) };
    } finally {
      activeRunIds.delete(claimed.id);
      liveRuns.finish(claimed.id, run.status);
    }
  };

  const runMatchesRequest = (
    existing: WorkflowRunRecord,
    definition: WorkflowDefinition,
    input: StartWorkflowRunInput,
    runInput: Record<string, unknown>,
    context: Record<string, unknown>,
  ): boolean =>
    existing.workflowId === definition.workflowId &&
    existing.workflowVersion === definition.version &&
    existing.workflowDigest === definition.digest &&
    existing.triggerId === input.triggerId &&
    existing.mode === input.mode &&
    existing.maxWorkers === input.maxWorkers &&
    isDeepStrictEqual(existing.input, runInput) &&
    isDeepStrictEqual(existing.context, context);

  const existingIdempotentRun = (
    idempotencyKey: string,
    definition: WorkflowDefinition,
    input: StartWorkflowRunInput,
    runInput: Record<string, unknown>,
    context: Record<string, unknown>,
  ): WorkflowRunRecord | undefined => {
    const existing = store.getRunByIdempotencyKey(idempotencyKey);
    if (!existing) {
      return undefined;
    }
    if (!runMatchesRequest(existing, definition, input, runInput, context)) {
      throw new WorkflowRunIdempotencyConflictError(idempotencyKey);
    }
    return clone(existing);
  };

  const createQueuedRun = (
    definition: WorkflowDefinition,
    input: StartWorkflowRunInput,
  ): WorkflowRunRecord => {
    const id = createId();
    return {
      id,
      workflowId: definition.workflowId,
      workflowVersion: definition.version,
      workflowDigest: definition.digest,
      ...(input.triggerId ? { triggerId: input.triggerId } : {}),
      idempotencyKey: input.idempotencyKey ?? `run:${id}`,
      status: "queued",
      dispatchAttempts: 0,
      input: clone(input.input ?? {}),
      context: clone(input.context ?? {}),
      ...(input.mode ? { mode: input.mode } : {}),
      ...(input.mode === "simulated" ? { simulated: true } : {}),
      ...(input.maxWorkers === undefined ? {} : { maxWorkers: input.maxWorkers }),
      createdAt: now().toISOString(),
    };
  };

  const assertRunOptions = (input: StartWorkflowRunInput) => {
    if (input.mode !== undefined && input.mode !== "real" && input.mode !== "simulated") {
      throw new InvalidWorkflowRunRequestError("mode", 'must be "real" or "simulated".');
    }
    if (
      input.maxWorkers !== undefined &&
      !(Number.isSafeInteger(input.maxWorkers) && input.maxWorkers > 0)
    ) {
      throw new InvalidWorkflowRunRequestError("maxWorkers", "must be a positive whole number.");
    }
  };

  type QueuedRun = { definition: WorkflowDefinition; run: WorkflowRunRecord; existing: boolean };

  /** Validates and persists one queued run, or finds the run its idempotency key already names. */
  const queueRun = (input: StartWorkflowRunInput): QueuedRun => {
    const definition = resolveDefinition(input.workflowId, input.workflowVersion);
    assertJsonSafe(input.input ?? {}, "input");
    assertJsonSafe(input.context ?? {}, "context");
    assertRunOptions(input);
    const runInput = clone(input.input ?? {});
    const context = clone(input.context ?? {});

    if (input.idempotencyKey) {
      const existing = existingIdempotentRun(
        input.idempotencyKey,
        definition,
        input,
        runInput,
        context,
      );
      if (existing) {
        return { definition, run: existing, existing: true };
      }
    }

    // Refuse unknown or stale artifact references before a new run exists.
    resolveArtifactInputs(artifacts, runInput);
    const run = createQueuedRun(definition, {
      ...input,
      input: runInput,
      context,
    });

    try {
      store.saveRun(run);
    } catch (error) {
      if (input.idempotencyKey && error instanceof WorkflowRunIdempotencyConflictError) {
        const existing = existingIdempotentRun(
          input.idempotencyKey,
          definition,
          input,
          runInput,
          context,
        );
        if (existing) {
          return { definition, run: existing, existing: true };
        }
      }
      throw error;
    }

    return { definition, run, existing: false };
  };

  const startRun = async (input: StartWorkflowRunInput): Promise<WorkflowRunRecord> => {
    const queued = queueRun(input);
    return queued.existing ? queued.run : (await dispatchRun(queued.definition, queued.run.id)).run;
  };

  const submitRun = (input: StartWorkflowRunInput): SubmittedWorkflowRun => {
    const queued = queueRun(input);
    if (queued.existing) {
      return { run: queued.run, completion: Promise.resolve(clone(queued.run)) };
    }
    // dispatchRun claims the run synchronously before its first await.
    const completion = dispatchRun(queued.definition, queued.run.id).then((attempt) => attempt.run);
    return { run: store.getRun(queued.run.id) ?? queued.run, completion };
  };

  const submitTaskResponse = ({
    runId,
    taskId,
    response,
  }: RespondToWorkflowTaskInput): SubmittedWorkflowRun => {
    const run = store.getRun(runId);
    if (!run || run.status !== "waiting" || run.waiting?.taskId !== taskId) {
      throw new WorkflowTaskNotPendingError(runId, taskId);
    }
    const definition = resolveDefinition(run.workflowId, run.workflowVersion);
    const problems = validateTaskResponse(run.waiting.humanTask, response);
    if (
      problems.length === 0 &&
      run.waiting.humanTask !== undefined &&
      options.validateHumanTaskResponse
    ) {
      problems.push(
        ...options.validateHumanTaskResponse(
          clone(run.waiting.humanTask),
          clone(response),
          definition.workflow.typeDeclarations === undefined
            ? {}
            : { typeDeclarations: definition.workflow.typeDeclarations },
        ),
      );
    }
    if (problems.length > 0) {
      throw new WorkflowTaskResponseInvalidError(taskId, problems);
    }
    const resume = { checkpoint: run.waiting.checkpoint, response, waitingRun: run };
    const claimed = store.claimRunForDispatch(runId, now().toISOString(), {
      resumeTaskId: taskId,
    });
    if (!claimed) {
      // Another response or engine instance claimed the task first.
      throw new WorkflowTaskNotPendingError(runId, taskId);
    }
    const completion = dispatchClaimedRun(definition, claimed, resume).then(
      (attempt) => attempt.run,
    );
    return { run: clone(claimed), completion };
  };

  const recoverRuns = async (): Promise<WorkflowRecoveryResult> => {
    const recovered: WorkflowRunRecord[] = [];
    const ambiguous: WorkflowRunRecord[] = [];

    for (const persisted of store.listRuns()) {
      if (
        persisted.status === "queued" ||
        (persisted.status === "interrupted" && persisted.recoveryDisposition === "retryable")
      ) {
        const attempt = await dispatchRun(definitionForRun(persisted), persisted.id);
        if (attempt.dispatched) {
          recovered.push(attempt.run);
        }
        continue;
      }

      if (persisted.status === "running") {
        if (activeRunIds.has(persisted.id)) {
          continue;
        }
        ambiguous.push(clone(persisted));
        continue;
      }

      if (persisted.status === "interrupted") {
        ambiguous.push(clone(persisted));
      }
    }

    return { recovered, ambiguous };
  };

  return {
    registerWorkflow(input) {
      const workflow = assertExecutableWorkflow(input.workflow);
      // Validate before hashing: NaN or -0 would otherwise digest like null or 0 and dedupe
      // onto a different, already registered definition.
      assertJsonSafe(workflow, "workflow");
      const digest = digestExecutableWorkflow(workflow);

      for (let reservationAttempt = 0; reservationAttempt < 100; reservationAttempt += 1) {
        const versions = store.listDefinitions(input.workflowId);
        const existing = versions.find((definition) => definition.digest === digest);
        if (existing) {
          return clone(existing);
        }

        const latest = versions.at(-1);
        const definition: WorkflowDefinition = {
          workflowId: input.workflowId,
          version: (latest?.version ?? 0) + 1,
          digest,
          workflow: clone(workflow),
          createdAt: now().toISOString(),
        };

        try {
          return clone(store.saveDefinition(definition));
        } catch (error) {
          if (error instanceof WorkflowDefinitionVersionConflictError) {
            continue;
          }
          throw error;
        }
      }

      throw new Error(
        `Could not reserve a workflow version for ${input.workflowId} after repeated conflicts.`,
      );
    },

    registerTrigger(input) {
      resolveDefinition(input.workflowId, input.workflowVersion);
      const trigger = normalizeTrigger(input, createId);
      store.saveTrigger(trigger);
      return clone(trigger);
    },

    async fireTrigger(triggerId, input = {}) {
      const trigger = store.getTrigger(triggerId);
      if (!trigger) {
        throw new Error(`Trigger ${triggerId} is not registered.`);
      }
      if (!trigger.enabled) {
        throw new Error(`Trigger ${triggerId} is disabled.`);
      }
      if (trigger.type !== "manual") {
        throw new Error(`Trigger ${triggerId} is not a manual trigger.`);
      }
      return startRun({
        workflowId: trigger.workflowId,
        ...(trigger.workflowVersion === undefined
          ? {}
          : { workflowVersion: trigger.workflowVersion }),
        triggerId: trigger.id,
        input: triggerRunInput(trigger, input),
      });
    },

    startRun,
    submitRun,
    recoverRuns,

    async handleWebhook(request) {
      const method = (request.method ?? "POST").toUpperCase();
      const triggers = store
        .listTriggers()
        .filter(
          (trigger): trigger is WebhookWorkflowTrigger =>
            trigger.type === "webhook" &&
            trigger.enabled &&
            trigger.path === request.path &&
            trigger.method === method,
        );
      // Each matching trigger starts its own run at once; one long run never delays another.
      return Promise.all(
        triggers.map((trigger) =>
          startRun({
            workflowId: trigger.workflowId,
            ...(trigger.workflowVersion === undefined
              ? {}
              : { workflowVersion: trigger.workflowVersion }),
            triggerId: trigger.id,
            input: triggerRunInput(trigger, {
              ...(request.body === undefined ? {} : { body: request.body }),
              headers: request.headers ?? {},
              query: request.query ?? {},
            }),
          }),
        ),
      );
    },

    async handleEvent(observed) {
      const occurrence = normalizeEventOccurrence(observed);
      const triggers = store
        .listTriggers()
        .filter(
          (trigger): trigger is EventWorkflowTrigger =>
            trigger.type === "event" && trigger.enabled && eventTriggerMatches(trigger, occurrence),
        );
      // Like tick(): claim and start every matching trigger before awaiting any dispatch. The
      // store admits one run per idempotency key, so the run itself is the (trigger, occurrence)
      // claim and a duplicate observation never dispatches twice.
      const started: Promise<DispatchAttempt>[] = [];
      try {
        for (const trigger of triggers) {
          const idempotencyKey = eventIdempotencyKey(trigger.id, occurrence.occurrenceId);
          if (store.getRunByIdempotencyKey(idempotencyKey)) {
            continue;
          }
          const definition = resolveDefinition(trigger.workflowId, trigger.workflowVersion);
          const queuedRun = createQueuedRun(definition, {
            workflowId: trigger.workflowId,
            ...(trigger.workflowVersion === undefined
              ? {}
              : { workflowVersion: trigger.workflowVersion }),
            triggerId: trigger.id,
            idempotencyKey,
            input: triggerRunInput(trigger, eventOccurrenceInput(occurrence)),
          });
          try {
            store.saveRun(queuedRun);
          } catch (error) {
            if (error instanceof WorkflowRunIdempotencyConflictError) {
              continue;
            }
            throw error;
          }
          started.push(dispatchRun(definition, queuedRun.id));
        }
      } catch (error) {
        await Promise.allSettled(started);
        throw error;
      }
      return (await Promise.all(started)).map((attempt) => attempt.run);
    },

    async tick(tickDate = now()) {
      const scheduledAt = scheduledMinute(tickDate);
      const triggers = store
        .listTriggers()
        .filter(
          (trigger): trigger is CronWorkflowTrigger => trigger.type === "cron" && trigger.enabled,
        );
      // Claim and start every matching occurrence before awaiting any dispatch (TECH-002): a long
      // run of one trigger never delays another trigger's occurrence of the same minute.
      const started: Promise<DispatchAttempt>[] = [];
      let invalidSchedule: { error: unknown } | undefined;
      try {
        for (const trigger of triggers) {
          try {
            if (!matchesCron(trigger.cron, tickDate)) {
              continue;
            }
          } catch (error) {
            // A stored schedule may be invalid; report it once every other trigger has started.
            invalidSchedule ??= { error };
            continue;
          }

          const claim: WorkflowScheduleClaim = {
            triggerId: trigger.id,
            scheduledAt,
            idempotencyKey: scheduleIdempotencyKey(trigger.id, scheduledAt),
          };
          const definition = resolveDefinition(trigger.workflowId, trigger.workflowVersion);
          const queuedRun = createQueuedRun(definition, {
            workflowId: trigger.workflowId,
            ...(trigger.workflowVersion === undefined
              ? {}
              : { workflowVersion: trigger.workflowVersion }),
            triggerId: trigger.id,
            idempotencyKey: claim.idempotencyKey,
            input: triggerRunInput(trigger, { scheduledAt }),
          });
          if (!store.claimScheduleRun(claim, queuedRun)) {
            continue;
          }

          started.push(dispatchRun(definition, queuedRun.id));
        }
        if (invalidSchedule) {
          throw invalidSchedule.error;
        }
      } catch (error) {
        await Promise.allSettled(started);
        throw error;
      }
      return (await Promise.all(started)).map((attempt) => attempt.run);
    },

    getRun(runId) {
      return store.getRun(runId);
    },
    listPendingTasks() {
      return store
        .listRuns()
        .flatMap((run) =>
          run.status === "waiting" && run.waiting
            ? [
                {
                  runId: run.id,
                  workflowId: run.workflowId,
                  workflowVersion: run.workflowVersion,
                  nodeId: run.waiting.nodeId,
                  taskId: run.waiting.taskId,
                  ...(run.waiting.humanTask === undefined
                    ? {}
                    : { humanTask: clone(run.waiting.humanTask) }),
                  ...(run.waiting.request === undefined
                    ? {}
                    : { request: clone(run.waiting.request) }),
                  since: run.waiting.since,
                },
              ]
            : [],
        )
        .sort((left, right) => left.since.localeCompare(right.since));
    },
    submitTaskResponse,
    async respondToTask(input) {
      return submitTaskResponse(input).completion;
    },
    getLiveRun(runId) {
      return liveRuns.get(runId);
    },
    observeRun(runId, listener) {
      return liveRuns.subscribe(runId, listener);
    },
    listRuns() {
      return store.listRuns();
    },
    getRunResults(runId) {
      const run = store.getRun(runId);
      return run ? workflowRunResults(run) : undefined;
    },
    listArtifacts() {
      return artifacts.listArtifacts();
    },
    readArtifact(artifactId) {
      if (!isWorkflowArtifactId(artifactId)) return undefined;
      const artifact = artifacts.getArtifact(artifactId);
      const bytes = artifact && artifacts.readArtifact(artifactId);
      return artifact && bytes ? { artifact, bytes } : undefined;
    },
    listWorkflowVersions(workflowId) {
      return store.listDefinitions(workflowId);
    },
    listTriggers() {
      return store.listTriggers();
    },
  };
}
