import { createHash, timingSafeEqual } from "node:crypto";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";

import { sha256Hex } from "./artifacts.js";
import {
  InvalidWorkflowRunRequestError,
  WorkflowTaskNotPendingError,
  WorkflowTaskResponseInvalidError,
} from "./engine-errors.js";
import { liveRunStatusFromRecord, type WorkflowLiveRunStatus } from "./live-runs.js";
import {
  createWorkflowScheduleTicker,
  type WorkflowScheduleTicker,
  type WorkflowScheduleTimers,
} from "./schedule-ticker.js";
import { WorkflowValueNotJsonSafeError } from "./store-errors.js";
import type {
  ExecutableWorkflow,
  WorkflowEngine,
  WorkflowEventOccurrence,
  WorkflowRunMode,
  WorkflowRunRecord,
  WorkflowTrigger,
  WorkflowTriggerInput,
} from "./types.js";
import { InvalidExecutableWorkflowError } from "./validation.js";

/**
 * One trigger of Workflow Editor's deployment descriptor (`WorkflowEditorTrigger`). Declared
 * structurally: the engine has no dependency on the editor.
 */
export type ConnectedHostTrigger = {
  id: string;
  type: string;
  enabled?: boolean;
  inputProfileId?: string;
  cron?: string;
  path?: string;
  method?: string;
  source?: string;
  event?: string;
  filter?: string;
};

/** Workflow Editor's `WorkflowEditorTriggerDeployment` (format version 1). */
export type ConnectedHostTriggerDeployment = {
  format: "workflow-editor.trigger-deployment";
  version: 1;
  triggers: Array<{
    trigger: ConnectedHostTrigger;
    /**
     * Frozen input values the trigger's runs receive, with occurrence data (`scheduledAt`,
     * webhook `body`/`headers`/`query`, event `event`/`payload`) laid over them.
     */
    input?: Record<string, unknown>;
    inputProfile?: { id: string; name: string };
  }>;
};

/** Workflow Editor's `WorkflowEditorTriggerStatus`. */
export type ConnectedHostTriggerStatus = {
  triggerId: string;
  state: "active" | "inactive" | "unsupported" | "failed";
  message?: string;
  lastOccurrenceAt?: string;
  lastRunId?: string;
  runCount?: number;
};

export type ConnectedHostActivationInput = {
  workflowId: string;
  /** The compiled workflow; the editor-side adapter compiles the document before sending it. */
  workflow: ExecutableWorkflow;
  deployment: unknown;
};

export type ConnectedHostActivation = {
  workflowId: string;
  workflowVersion?: number;
  workflowDigest?: string;
  triggers: ConnectedHostTriggerStatus[];
};

export type ConnectedHostVersionInput = {
  workflowId: string;
  /** The compiled workflow; the editor-side adapter compiles the document before sending it. */
  workflow: ExecutableWorkflow;
};

/**
 * `POST /v1/workflows/:workflowId/versions`: the registered version of a compiled workflow.
 * `created` is false when a version with the same digest was already registered.
 */
export type ConnectedHostRegisteredVersion = {
  workflowId: string;
  workflowVersion: number;
  workflowDigest: string;
  created: boolean;
};

export type ConnectedHostWebhookResult = {
  runs: Array<{ runId: string; workflowId: string; triggerId: string }>;
};

/**
 * `GET /v1/runs/:runId/live`: Workflow Editor's `WorkflowEngineLiveRunStatus`. `live` is true
 * while this host dispatches the run (node progress as observed so far); otherwise the status is
 * read from the persisted record, and a waiting run shows its task's node as `suspended`.
 */
export type ConnectedHostLiveRunStatus = WorkflowLiveRunStatus & { live: boolean };

/** `POST /v1/runs/:runId/tasks/:taskId/response`: the same run, claimed and resuming. */
export type ConnectedHostTaskResponseResult = {
  runId: string;
  taskId: string;
  workflowId: string;
  workflowVersion: number;
  status: WorkflowRunRecord["status"];
};

/** Runs an event delivery started; empty when no trigger matched or all saw it already. */
export type ConnectedHostEventResult = ConnectedHostWebhookResult;

export type ConnectedHostRequest = {
  method: string;
  /** Path and query, for example `/v1/workflows/report/triggers`. */
  url: string;
  headers: Record<string, string>;
  body: string;
};

export type ConnectedHostResponse = {
  status: number;
  headers: Record<string, string>;
  /** JSON text, or the exact bytes of a downloaded artifact. */
  body: string | Uint8Array;
};

export type WorkflowEngineHostOptions = {
  engine: WorkflowEngine;
  /** Local bearer token every API, webhook and event request must present. */
  token: string;
  /** Clock the schedule ticker observes; pass the engine's clock. */
  now?: () => Date;
  tickIntervalMs?: number;
  timers?: WorkflowScheduleTimers;
  /** `Access-Control-Allow-Origin` for a browser-hosted editor; defaults to `*`. */
  allowedOrigin?: string;
  /** Largest accepted request body; defaults to 4 MiB. */
  maxBodyBytes?: number;
  /** Errors of background work: schedule observations, webhook and event dispatches. */
  onError?: (error: unknown) => void;
};

export type WorkflowEngineHostServer = {
  url: string;
  close(): Promise<void>;
};

export type WorkflowEngineHost = {
  /** Registers the compiled workflow and its trigger deployment (Workflow Editor `activate`). */
  activate(input: ConnectedHostActivationInput): ConnectedHostActivation;
  /**
   * Registers the compiled workflow as a version without touching triggers or the activation, so
   * a test run can pin it (`workflowVersion`) without making the design live.
   */
  registerVersion(input: ConnectedHostVersionInput): ConnectedHostRegisteredVersion;
  /** Trigger status of the last activation (Workflow Editor `inspect`). */
  inspect(workflowId: string): ConnectedHostActivation;
  /** Transport-free request handler behind the HTTP server. */
  handle(request: ConnectedHostRequest): Promise<ConnectedHostResponse>;
  ticker: WorkflowScheduleTicker;
  /** Serves `handle` over node:http (also in Bun). Port 0 picks a free port. */
  listen(options?: { port?: number; hostname?: string }): Promise<WorkflowEngineHostServer>;
};

export class ConnectedHostRequestError extends Error {
  readonly status: number;
  readonly details?: unknown;

  constructor(status: number, message: string, details?: unknown) {
    super(message);
    this.name = "ConnectedHostRequestError";
    this.status = status;
    this.details = details;
  }
}

type RegisteredTrigger = {
  triggerId: string;
  engineTriggerId?: string;
  state?: "unsupported" | "failed";
  message?: string;
};

type Activation = {
  workflowVersion: number;
  workflowDigest: string;
  triggers: RegisteredTrigger[];
};

const workflowIdPattern = /^[A-Za-z0-9][A-Za-z0-9._-]*$/u;
/** Headers that would carry credentials into stored run input. */
const credentialHeaders = new Set([
  "authorization",
  "proxy-authorization",
  "cookie",
  "x-workflow-engine-token",
]);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function engineTriggerId(workflowId: string, triggerId: string) {
  return `${workflowId}:${triggerId}`;
}

function parseDeployment(value: unknown): ConnectedHostTriggerDeployment {
  if (
    !isRecord(value) ||
    value.format !== "workflow-editor.trigger-deployment" ||
    value.version !== 1 ||
    !Array.isArray(value.triggers)
  ) {
    throw new ConnectedHostRequestError(
      400,
      'deployment must be a "workflow-editor.trigger-deployment" version 1 descriptor.',
    );
  }
  const seen = new Set<string>();
  value.triggers.forEach((binding: unknown, index) => {
    const trigger = isRecord(binding) ? binding.trigger : undefined;
    if (!isRecord(trigger) || typeof trigger.id !== "string" || !trigger.id) {
      throw new ConnectedHostRequestError(400, `deployment.triggers[${index}] has no trigger id.`);
    }
    if (typeof trigger.type !== "string") {
      throw new ConnectedHostRequestError(400, `Trigger "${trigger.id}" has no type.`);
    }
    if (seen.has(trigger.id)) {
      throw new ConnectedHostRequestError(
        400,
        `Trigger id "${trigger.id}" is used more than once.`,
      );
    }
    seen.add(trigger.id);
  });
  return value as ConnectedHostTriggerDeployment;
}

/** Engine registration for a supported trigger, or why this host cannot register it. */
function toEngineTrigger(
  trigger: ConnectedHostTrigger,
  workflow: { workflowId: string; workflowVersion: number },
  input: Record<string, unknown> | undefined,
): WorkflowTriggerInput | { unsupported: string } {
  const base = {
    id: engineTriggerId(workflow.workflowId, trigger.id),
    workflowId: workflow.workflowId,
    workflowVersion: workflow.workflowVersion,
    enabled: trigger.enabled ?? true,
    ...(input === undefined ? {} : { input }),
  };
  switch (trigger.type) {
    case "manual":
      return { ...base, type: "manual" };
    case "cron":
      return { ...base, type: "cron", cron: String(trigger.cron ?? "").trim() };
    case "webhook":
      return {
        ...base,
        type: "webhook",
        path: String(trigger.path ?? ""),
        method: trigger.method ?? "POST",
      };
    case "event":
      // Events of any source arrive through POST /v1/events from a host adapter.
      return {
        ...base,
        type: "event",
        source: String(trigger.source ?? ""),
        event: String(trigger.event ?? ""),
        ...(typeof trigger.filter === "string" && trigger.filter ? { filter: trigger.filter } : {}),
      };
    default:
      return { unsupported: `Trigger type "${trigger.type}" is not supported by this host.` };
  }
}

function lastRunOf(runs: readonly WorkflowRunRecord[]) {
  let last: WorkflowRunRecord | undefined;
  for (const run of runs) {
    if (!last || run.createdAt >= last.createdAt) last = run;
  }
  return last;
}

function bearerToken(headers: Record<string, string>) {
  const match = /^Bearer\s+(.+)$/iu.exec(headers.authorization ?? "");
  return match?.[1]?.trim();
}

function digest(value: string) {
  return createHash("sha256").update(value).digest();
}

function parseBody(request: ConnectedHostRequest): unknown {
  if (request.body === "") return undefined;
  const contentType = request.headers["content-type"] ?? "";
  if (!/\bjson\b/iu.test(contentType)) return request.body;
  try {
    return JSON.parse(request.body) as unknown;
  } catch {
    throw new ConnectedHostRequestError(400, "Request body is not valid JSON.");
  }
}

/**
 * A runnable Workflow Engine host for Workflow Editor's connected-host interface (TECH-003). It
 * activates compiled workflows with their trigger deployment, registers versions for test runs
 * without touching triggers, reports trigger status, receives webhooks and delivered events,
 * starts manual runs with typed inputs, serves run results and
 * retained artifact bytes, lists and answers pending human tasks (resuming the same run), reports
 * live run status, and runs an independent schedule ticker. The engine (and its injected
 * dispatcher) comes from the composition root.
 */
export function createWorkflowEngineHost(options: WorkflowEngineHostOptions): WorkflowEngineHost {
  const { engine } = options;
  if (!options.token) {
    throw new Error("A Workflow Engine host needs a non-empty token.");
  }
  const tokenDigest = digest(options.token);
  const allowedOrigin = options.allowedOrigin ?? "*";
  const maxBodyBytes = options.maxBodyBytes ?? 4 * 1024 * 1024;
  const onError = options.onError ?? (() => {});
  const activations = new Map<string, Activation>();
  const ticker = createWorkflowScheduleTicker({
    engine,
    ...(options.now ? { now: options.now } : {}),
    ...(options.tickIntervalMs === undefined ? {} : { intervalMs: options.tickIntervalMs }),
    ...(options.timers ? { timers: options.timers } : {}),
    onError,
  });

  const assertWorkflowId = (workflowId: string) => {
    if (!workflowIdPattern.test(workflowId)) {
      throw new ConnectedHostRequestError(
        400,
        "workflowId must start with a letter or digit and use letters, digits, '.', '_' or '-'.",
      );
    }
  };

  const statusOf = (
    registered: RegisteredTrigger,
    triggers: readonly WorkflowTrigger[],
    runs: readonly WorkflowRunRecord[],
  ): ConnectedHostTriggerStatus => {
    if (registered.state) {
      return {
        triggerId: registered.triggerId,
        state: registered.state,
        ...(registered.message ? { message: registered.message } : {}),
      };
    }
    const trigger = triggers.find((candidate) => candidate.id === registered.engineTriggerId);
    const own = runs.filter((run) => run.triggerId === registered.engineTriggerId);
    const last = lastRunOf(own);
    const scheduledAt = trigger?.type === "cron" ? last?.input.scheduledAt : undefined;
    return {
      triggerId: registered.triggerId,
      state: trigger?.enabled ? "active" : "inactive",
      runCount: own.length,
      ...(last
        ? {
            lastRunId: last.id,
            lastOccurrenceAt: typeof scheduledAt === "string" ? scheduledAt : last.createdAt,
          }
        : {}),
    };
  };

  const inspect = (workflowId: string): ConnectedHostActivation => {
    assertWorkflowId(workflowId);
    const activation = activations.get(workflowId);
    if (!activation) return { workflowId, triggers: [] };
    const triggers = engine.listTriggers();
    const runs = engine.listRuns();
    return {
      workflowId,
      workflowVersion: activation.workflowVersion,
      workflowDigest: activation.workflowDigest,
      triggers: activation.triggers.map((registered) => statusOf(registered, triggers, runs)),
    };
  };

  const activate = (input: ConnectedHostActivationInput): ConnectedHostActivation => {
    assertWorkflowId(input.workflowId);
    const deployment = parseDeployment(input.deployment);
    const definition = engine.registerWorkflow({
      workflowId: input.workflowId,
      workflow: input.workflow,
    });
    const workflow = { workflowId: definition.workflowId, workflowVersion: definition.version };
    const registered: RegisteredTrigger[] = deployment.triggers.map(({ trigger, input }) => {
      const engineInput = toEngineTrigger(trigger, workflow, input);
      if ("unsupported" in engineInput) {
        return { triggerId: trigger.id, state: "unsupported", message: engineInput.unsupported };
      }
      try {
        const saved = engine.registerTrigger(engineInput);
        return { triggerId: trigger.id, engineTriggerId: saved.id };
      } catch (error) {
        return {
          triggerId: trigger.id,
          state: "failed",
          message: error instanceof Error ? error.message : String(error),
        };
      }
    });

    // A trigger the deployment no longer carries, or that failed to register, stops firing.
    const current = new Set(registered.flatMap((entry) => entry.engineTriggerId ?? []));
    const prefix = engineTriggerId(input.workflowId, "");
    for (const trigger of engine.listTriggers()) {
      if (
        trigger.workflowId === input.workflowId &&
        trigger.id.startsWith(prefix) &&
        trigger.enabled &&
        !current.has(trigger.id)
      ) {
        try {
          engine.registerTrigger({ ...trigger, enabled: false });
        } catch (error) {
          // An invalid stored schedule never fires, so it must not block this activation.
          onError(error);
        }
      }
    }

    activations.set(input.workflowId, {
      workflowVersion: definition.version,
      workflowDigest: definition.digest,
      triggers: registered,
    });
    return inspect(input.workflowId);
  };

  /**
   * Registers a version only: trigger registrations, their enabled state and pinned versions and
   * the activation record stay as they are. The same digest returns the existing version.
   */
  const registerVersion = (input: ConnectedHostVersionInput): ConnectedHostRegisteredVersion => {
    assertWorkflowId(input.workflowId);
    const latest = engine.listWorkflowVersions(input.workflowId).at(-1)?.version ?? 0;
    const definition = engine.registerWorkflow({
      workflowId: input.workflowId,
      workflow: input.workflow,
    });
    return {
      workflowId: definition.workflowId,
      workflowVersion: definition.version,
      workflowDigest: definition.digest,
      created: definition.version > latest,
    };
  };

  const receiveWebhook = (
    request: ConnectedHostRequest,
    path: string,
    query: Record<string, string>,
  ): ConnectedHostWebhookResult | undefined => {
    const method = request.method.toUpperCase();
    const matches = engine
      .listTriggers()
      .some(
        (trigger) =>
          trigger.type === "webhook" &&
          trigger.enabled &&
          trigger.path === path &&
          trigger.method === method,
      );
    if (!matches) return undefined;
    const headers = Object.fromEntries(
      Object.entries(request.headers).filter(([name]) => !credentialHeaders.has(name)),
    );
    const body = parseBody(request);
    return startedRuns(() =>
      engine.handleWebhook({
        path,
        method,
        ...(body === undefined ? {} : { body }),
        headers,
        query,
      }),
    );
  };

  const receiveEvent = (request: ConnectedHostRequest): ConnectedHostEventResult => {
    const body = parseBody(request);
    if (!isRecord(body)) {
      throw new ConnectedHostRequestError(
        400,
        "Expected a JSON body { source, event, occurrenceId, subject?, payload? }.",
      );
    }
    for (const field of ["source", "event", "occurrenceId"] as const) {
      if (typeof body[field] !== "string" || !body[field]) {
        throw new ConnectedHostRequestError(400, `Event ${field} must be a non-empty string.`);
      }
    }
    if (body.subject !== undefined && (typeof body.subject !== "string" || !body.subject)) {
      throw new ConnectedHostRequestError(400, "Event subject must be a non-empty string.");
    }
    const occurrence: WorkflowEventOccurrence = {
      source: body.source as string,
      event: body.event as string,
      occurrenceId: body.occurrenceId as string,
      ...(body.subject === undefined ? {} : { subject: body.subject as string }),
      ...(body.payload === undefined ? {} : { payload: body.payload }),
    };
    return startedRuns(() => engine.handleEvent(occurrence));
  };

  /**
   * The engine claims and starts each matching run synchronously; the response reports them
   * without waiting for the (possibly long) dispatch to finish.
   */
  const startedRuns = (deliver: () => Promise<WorkflowRunRecord[]>): ConnectedHostWebhookResult => {
    const before = new Set(engine.listRuns().map((run) => run.id));
    void deliver().catch(onError);
    const started = engine.listRuns().filter((run) => !before.has(run.id));
    const triggerIds = new Map(
      [...activations].flatMap(([workflowId, activation]) =>
        activation.triggers.flatMap((entry) =>
          entry.engineTriggerId
            ? [[entry.engineTriggerId, { workflowId, triggerId: entry.triggerId }] as const]
            : [],
        ),
      ),
    );
    return {
      runs: started.map((run) => ({
        runId: run.id,
        workflowId: run.workflowId,
        triggerId: triggerIds.get(run.triggerId ?? "")?.triggerId ?? run.triggerId ?? "",
      })),
    };
  };

  /**
   * Starts one run of a registered workflow with the caller's input, without touching triggers.
   * The run uses the version of the last activation, else the latest registered one, unless the
   * body pins `workflowVersion`. The response does not wait for the dispatch to finish.
   */
  const startManualRun = (workflowId: string, request: ConnectedHostRequest) => {
    assertWorkflowId(workflowId);
    const body = parseBody(request) ?? {};
    if (!isRecord(body)) {
      throw new ConnectedHostRequestError(
        400,
        "Expected a JSON body { input?, mode?, maxWorkers?, workflowVersion? }.",
      );
    }
    if (body.input !== undefined && !isRecord(body.input)) {
      throw new ConnectedHostRequestError(400, "input must be a JSON object of input values.");
    }
    if (body.mode !== undefined && body.mode !== "real" && body.mode !== "simulated") {
      throw new ConnectedHostRequestError(400, 'mode must be "real" or "simulated".');
    }
    if (
      body.maxWorkers !== undefined &&
      !(Number.isSafeInteger(body.maxWorkers) && (body.maxWorkers as number) > 0)
    ) {
      throw new ConnectedHostRequestError(400, "maxWorkers must be a positive whole number.");
    }
    if (body.workflowVersion !== undefined && !Number.isSafeInteger(body.workflowVersion)) {
      throw new ConnectedHostRequestError(400, "workflowVersion must be a whole number.");
    }
    const versions = engine.listWorkflowVersions(workflowId);
    if (versions.length === 0) {
      return json(404, { error: `Workflow ${workflowId} is not registered.` });
    }
    const workflowVersion =
      (body.workflowVersion as number | undefined) ??
      activations.get(workflowId)?.workflowVersion ??
      versions.at(-1)?.version;
    if (!versions.some((definition) => definition.version === workflowVersion)) {
      return json(404, {
        error: `Workflow ${workflowId} version ${String(workflowVersion)} is not registered.`,
      });
    }
    const mode = body.mode as WorkflowRunMode | undefined;
    const { run, completion } = engine.submitRun({
      workflowId,
      ...(workflowVersion === undefined ? {} : { workflowVersion }),
      input: (body.input as Record<string, unknown> | undefined) ?? {},
      ...(mode ? { mode } : {}),
      ...(body.maxWorkers === undefined ? {} : { maxWorkers: body.maxWorkers as number }),
    });
    void completion.catch(onError);
    return json(202, {
      runId: run.id,
      workflowId: run.workflowId,
      workflowVersion: run.workflowVersion,
      mode: run.simulated ? "simulated" : "real",
    });
  };

  /** Pending tasks, oldest first, optionally narrowed to one workflow and/or one run. */
  const listTasks = (query: URLSearchParams) => {
    const workflowId = query.get("workflowId") ?? undefined;
    const runId = query.get("runId") ?? undefined;
    if (workflowId !== undefined) assertWorkflowId(workflowId);
    const tasks = engine
      .listPendingTasks()
      .filter(
        (task) =>
          (workflowId === undefined || task.workflowId === workflowId) &&
          (runId === undefined || task.runId === runId),
      );
    return json(200, { tasks });
  };

  /**
   * Answers a pending task with the request body as the response (`{ decision, comment? }` or
   * `{ value, comment? }`). The engine validates it and claims the task exactly once; the same
   * run then resumes from its checkpoint, and the reply does not wait for that dispatch.
   */
  const respondToTask = (runId: string, taskId: string, request: ConnectedHostRequest) => {
    const run = engine.getRun(runId);
    if (!run) return json(404, { error: "Run not found." });
    const response = parseBody(request);
    const { run: claimed, completion } = engine.submitTaskResponse({ runId, taskId, response });
    void completion.catch(onError);
    const result: ConnectedHostTaskResponseResult = {
      runId: claimed.id,
      taskId,
      workflowId: claimed.workflowId,
      workflowVersion: claimed.workflowVersion,
      status: claimed.status,
    };
    return json(202, result);
  };

  const liveRun = (runId: string) => {
    const live = engine.getLiveRun(runId);
    if (live) return json(200, { ...live, live: true } satisfies ConnectedHostLiveRunStatus);
    const run = engine.getRun(runId);
    if (!run) return json(404, { error: "Run not found." });
    return json(200, {
      ...liveRunStatusFromRecord(run),
      live: false,
    } satisfies ConnectedHostLiveRunStatus);
  };

  const json = (status: number, value: unknown, extra: Record<string, string> = {}) => ({
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
      "access-control-allow-origin": allowedOrigin,
      ...extra,
    },
    body: JSON.stringify(value),
  });

  const authorized = (request: ConnectedHostRequest) => {
    const presented = bearerToken(request.headers);
    return presented !== undefined && timingSafeEqual(digest(presented), tokenDigest);
  };

  /** The exact retained bytes, served only when they still match the recorded size and hash. */
  const downloadArtifact = (artifactId: string): ConnectedHostResponse => {
    const retained = engine.readArtifact(artifactId);
    if (!retained) return json(404, { error: "Artifact not found." });
    const { artifact, bytes } = retained;
    if (bytes.byteLength !== artifact.byteLength || sha256Hex(bytes) !== artifact.sha256) {
      const error = new Error(
        `Retained bytes of artifact ${artifactId} no longer match the recorded size and SHA-256.`,
      );
      onError(error);
      return json(500, { error: error.message });
    }
    const fileName = artifact.name.replace(/[^\w.-]/gu, "_");
    return {
      status: 200,
      headers: {
        "content-type": artifact.mediaType,
        "content-length": String(bytes.byteLength),
        "content-disposition": `attachment; filename="${fileName}"`,
        "x-artifact-sha256": artifact.sha256,
        etag: `"${artifact.sha256}"`,
        "cache-control": "private, no-store",
        "x-content-type-options": "nosniff",
        "access-control-allow-origin": allowedOrigin,
        "access-control-expose-headers": "content-disposition, x-artifact-sha256, etag",
      },
      body: bytes,
    };
  };

  const route = (request: ConnectedHostRequest): ConnectedHostResponse => {
    const url = new URL(request.url, "http://host.invalid");
    const method = request.method.toUpperCase();
    const path = url.pathname;

    if (method === "OPTIONS") {
      return {
        status: 204,
        headers: {
          "access-control-allow-origin": allowedOrigin,
          "access-control-allow-methods": "GET, POST, PUT, PATCH, DELETE, OPTIONS",
          "access-control-allow-headers": "authorization, content-type",
          "access-control-max-age": "600",
        },
        body: "",
      };
    }
    if (path === "/v1/health" && method === "GET") {
      return json(200, { ok: true, service: "workflow-engine" });
    }
    if (!authorized(request)) {
      return json(
        401,
        { error: "Missing or invalid bearer token." },
        { "www-authenticate": "Bearer" },
      );
    }

    if (path === "/v1/events") {
      return method === "POST"
        ? json(202, receiveEvent(request))
        : json(405, { error: `${method} is not allowed on ${path}.` });
    }

    if (path.startsWith("/v1/webhooks/")) {
      const webhookPath = path.slice("/v1/webhooks".length);
      const query = Object.fromEntries(url.searchParams);
      const result = receiveWebhook(request, webhookPath, query);
      return result
        ? json(202, result)
        : json(404, { error: `No enabled webhook trigger listens for ${method} ${webhookPath}.` });
    }

    const workflowRoute = /^\/v1\/workflows\/([^/]+)\/(activation|versions|triggers|runs)$/u.exec(
      path,
    );
    if (workflowRoute) {
      const workflowId = decodeURIComponent(workflowRoute[1] ?? "");
      if (workflowRoute[2] === "runs" && method === "POST") {
        return startManualRun(workflowId, request);
      }
      if (workflowRoute[2] === "activation" && method === "PUT") {
        const body = parseBody(request);
        if (!isRecord(body) || !isRecord(body.workflow)) {
          throw new ConnectedHostRequestError(
            400,
            "Expected a JSON body { workflow, deployment } with the compiled workflow.",
          );
        }
        return json(
          200,
          activate({
            workflowId,
            workflow: body.workflow as ExecutableWorkflow,
            deployment: body.deployment,
          }),
        );
      }
      if (workflowRoute[2] === "versions" && method === "POST") {
        const body = parseBody(request);
        if (!isRecord(body) || !isRecord(body.workflow)) {
          throw new ConnectedHostRequestError(
            400,
            "Expected a JSON body { workflow } with the compiled workflow.",
          );
        }
        const registered = registerVersion({
          workflowId,
          workflow: body.workflow as ExecutableWorkflow,
        });
        return json(registered.created ? 201 : 200, registered);
      }
      if (workflowRoute[2] === "triggers" && method === "GET") {
        return json(200, inspect(workflowId));
      }
      return json(405, { error: `${method} is not allowed on ${path}.` });
    }

    if (path === "/v1/tasks") {
      return method === "GET"
        ? listTasks(url.searchParams)
        : json(405, { error: `${method} is not allowed on ${path}.` });
    }
    const taskResponseRoute = /^\/v1\/runs\/([^/]+)\/tasks\/([^/]+)\/response$/u.exec(path);
    if (taskResponseRoute) {
      return method === "POST"
        ? respondToTask(
            decodeURIComponent(taskResponseRoute[1] ?? ""),
            decodeURIComponent(taskResponseRoute[2] ?? ""),
            request,
          )
        : json(405, { error: `${method} is not allowed on ${path}.` });
    }
    const liveRoute = /^\/v1\/runs\/([^/]+)\/live$/u.exec(path);
    if (liveRoute && method === "GET") {
      return liveRun(decodeURIComponent(liveRoute[1] ?? ""));
    }

    const runRoute = /^\/v1\/runs\/([^/]+)(\/results)?$/u.exec(path);
    if (runRoute && method === "GET") {
      const runId = decodeURIComponent(runRoute[1] ?? "");
      const found = runRoute[2] ? engine.getRunResults(runId) : engine.getRun(runId);
      return found ? json(200, found) : json(404, { error: "Run not found." });
    }

    if (path === "/v1/artifacts" && method === "GET") {
      return json(200, { artifacts: engine.listArtifacts() });
    }
    const artifactRoute = /^\/v1\/artifacts\/([^/]+)$/u.exec(path);
    if (artifactRoute && method === "GET") {
      return downloadArtifact(decodeURIComponent(artifactRoute[1] ?? ""));
    }

    return json(404, { error: `No route for ${method} ${path}.` });
  };

  const handle = async (request: ConnectedHostRequest): Promise<ConnectedHostResponse> => {
    try {
      return route(request);
    } catch (error) {
      if (error instanceof ConnectedHostRequestError) {
        return json(error.status, {
          error: error.message,
          ...(error.details === undefined ? {} : { details: error.details }),
        });
      }
      if (error instanceof InvalidExecutableWorkflowError) {
        return json(400, { error: error.message, diagnostics: error.diagnostics });
      }
      if (error instanceof InvalidWorkflowRunRequestError) {
        return json(400, { error: error.message, path: error.path });
      }
      if (error instanceof WorkflowValueNotJsonSafeError) {
        return json(400, { error: error.message });
      }
      if (error instanceof WorkflowTaskNotPendingError) {
        // Already answered, answered concurrently, or not this run's current task.
        return json(409, { error: error.message, code: error.code });
      }
      if (error instanceof WorkflowTaskResponseInvalidError) {
        return json(400, { error: error.message, code: error.code, problems: error.problems });
      }
      onError(error);
      return json(500, { error: error instanceof Error ? error.message : String(error) });
    }
  };

  const readBody = (message: IncomingMessage) =>
    new Promise<string | undefined>((resolve, reject) => {
      const chunks: Buffer[] = [];
      let size = 0;
      message.on("data", (chunk: Buffer) => {
        size += chunk.length;
        if (size > maxBodyBytes) {
          resolve(undefined);
          message.resume();
          return;
        }
        chunks.push(chunk);
      });
      message.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
      message.on("error", reject);
    });

  const serve = async (message: IncomingMessage, response: ServerResponse) => {
    const body = await readBody(message);
    const result =
      body === undefined
        ? json(413, { error: `Request body exceeds ${maxBodyBytes} bytes.` })
        : await handle({
            method: message.method ?? "GET",
            url: message.url ?? "/",
            headers: Object.fromEntries(
              Object.entries(message.headers).flatMap(([name, value]) =>
                value === undefined
                  ? []
                  : [[name, Array.isArray(value) ? value.join(", ") : value]],
              ),
            ),
            body,
          });
    response.writeHead(result.status, result.headers);
    response.end(result.body);
  };

  return {
    activate,
    registerVersion,
    inspect,
    handle,
    ticker,
    listen({ port = 0, hostname = "127.0.0.1" } = {}) {
      const server = createServer((message, response) => {
        serve(message, response).catch((error: unknown) => {
          onError(error);
          if (!response.headersSent) response.writeHead(500);
          response.end();
        });
      });
      return new Promise((resolve, reject) => {
        server.once("error", reject);
        server.listen(port, hostname, () => {
          const address = server.address() as AddressInfo;
          const host = address.family === "IPv6" ? `[${address.address}]` : address.address;
          resolve({
            url: `http://${host}:${address.port}`,
            close: () =>
              new Promise<void>((done, fail) => {
                server.close((error) => (error ? fail(error) : done()));
                server.closeAllConnections();
              }),
          });
        });
      });
    },
  };
}
