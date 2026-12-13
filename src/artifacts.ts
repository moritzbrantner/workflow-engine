import { createHash } from "node:crypto";

import { InvalidWorkflowRunRequestError } from "./engine-errors.js";
import { assertOptionalJsonSafe, clone } from "./json-value.js";
import type {
  ExecutableWorkflow,
  ExecutableWorkflowPort,
  WorkflowRunRecord,
  WorkflowRunStatus,
} from "./types.js";

/**
 * Where a retained artifact came from. Matches Workflow Editor's
 * `WorkflowExecutionArtifactProvenance` (#102).
 */
export type WorkflowArtifactProvenance = {
  runId: string;
  /** Node that produced the bytes; for an End node output, the node wired into that output. */
  nodeId: string;
  portId: string;
  attempt?: number;
  workflowId: string;
  workflowVersion: number;
  workflowDigest: string;
  /** ISO 8601 timestamp. */
  producedAt: string;
  /** Present and true when a mock operation of a simulated run produced the bytes. */
  simulated?: true;
};

/**
 * JSON-safe reference to bytes the host retained from a run. Matches Workflow Editor's
 * `WorkflowExecutionArtifact` (#102); run records carry this, never the bytes.
 */
export type WorkflowArtifactReference = {
  kind: "artifact";
  artifactId: string;
  mediaType: string;
  byteLength: number;
  /** Lowercase hex SHA-256 of the bytes. */
  sha256: string;
  /** Suggested download file name. */
  name: string;
  provenance: WorkflowArtifactProvenance;
};

/**
 * Engine-owned retention of run artifact bytes, beside `WorkflowEngineStore`. The in-memory and
 * local directory adapters are in scope; the run record keeps only the references.
 */
export type WorkflowArtifactStore = {
  /**
   * Retains bytes under `reference.artifactId`. Saving the same id with the same SHA-256 again is
   * a no-op; different content throws WorkflowArtifactConflictError.
   */
  saveArtifact(reference: WorkflowArtifactReference, bytes: Uint8Array): void;
  getArtifact(artifactId: string): WorkflowArtifactReference | undefined;
  readArtifact(artifactId: string): Uint8Array | undefined;
  /** Every retained reference, oldest first. */
  listArtifacts(): WorkflowArtifactReference[];
};

export class WorkflowArtifactConflictError extends Error {
  readonly code = "WORKFLOW_ARTIFACT_CONFLICT" as const;
  readonly artifactId: string;

  constructor(artifactId: string) {
    super(`Workflow artifact ${artifactId} is already retained with different content.`);
    this.name = "WorkflowArtifactConflictError";
    this.artifactId = artifactId;
  }
}

const artifactIdPattern = /^[A-Za-z0-9][A-Za-z0-9._-]*$/u;

/** Artifact ids name files and URL path segments, so they are restricted to a safe alphabet. */
export function isWorkflowArtifactId(value: string): boolean {
  return artifactIdPattern.test(value) && value.length <= 128;
}

export function assertWorkflowArtifactId(artifactId: string): void {
  if (!isWorkflowArtifactId(artifactId)) {
    throw new Error(`Invalid workflow artifact id ${JSON.stringify(artifactId)}.`);
  }
}

export function sha256Hex(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

/** Checks that bytes and reference agree before saving them; shared by every adapter. */
export function assertArtifactMatchesBytes(
  reference: WorkflowArtifactReference,
  bytes: Uint8Array,
): void {
  assertWorkflowArtifactId(reference.artifactId);
  if (reference.byteLength !== bytes.byteLength || reference.sha256 !== sha256Hex(bytes)) {
    throw new Error(
      `Workflow artifact ${reference.artifactId} does not match its recorded size and SHA-256.`,
    );
  }
}

export function createInMemoryWorkflowArtifactStore(): WorkflowArtifactStore {
  const artifacts = new Map<string, { reference: WorkflowArtifactReference; bytes: Uint8Array }>();
  return {
    saveArtifact(reference, bytes) {
      assertArtifactMatchesBytes(reference, bytes);
      const existing = artifacts.get(reference.artifactId);
      if (existing) {
        if (existing.reference.sha256 !== reference.sha256) {
          throw new WorkflowArtifactConflictError(reference.artifactId);
        }
        return;
      }
      artifacts.set(reference.artifactId, { reference: clone(reference), bytes: bytes.slice() });
    },
    getArtifact(artifactId) {
      const entry = artifacts.get(artifactId);
      return entry ? clone(entry.reference) : undefined;
    },
    readArtifact(artifactId) {
      return artifacts.get(artifactId)?.bytes.slice();
    },
    listArtifacts() {
      return [...artifacts.values()].map((entry) => clone(entry.reference));
    },
  };
}

type BinaryValue = ArrayBuffer | ArrayBufferView;

function isBinary(value: unknown): value is BinaryValue {
  return value instanceof ArrayBuffer || ArrayBuffer.isView(value);
}

function copyBytes(value: BinaryValue): Uint8Array {
  return value instanceof ArrayBuffer
    ? new Uint8Array(value.slice(0))
    : new Uint8Array(value.buffer, value.byteOffset, value.byteLength).slice();
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

/** Rebuilds plain JSON containers with `replace` applied to every binary leaf. */
function mapBinaries(
  value: unknown,
  replace: (binary: BinaryValue, path: readonly (string | number)[]) => unknown,
  path: (string | number)[] = [],
  ancestors = new Set<object>(),
): unknown {
  if (isBinary(value)) return replace(value, path);
  if (typeof value !== "object" || value === null || ancestors.has(value)) return value;
  if (Array.isArray(value)) {
    ancestors.add(value);
    const mapped = value.map((item, index) =>
      mapBinaries(item, replace, [...path, index], ancestors),
    );
    ancestors.delete(value);
    return mapped;
  }
  if (!isPlainRecord(value)) return value;
  ancestors.add(value);
  const mapped = Object.fromEntries(
    Object.entries(value).map(([key, item]) => [
      key,
      mapBinaries(item, replace, [...path, key], ancestors),
    ]),
  );
  ancestors.delete(value);
  return mapped;
}

type PortWithPayload = ExecutableWorkflowPort & { payload?: { mediaType?: unknown } };

function concreteMediaType(port: PortWithPayload | undefined): string | undefined {
  const mediaType = port?.payload?.mediaType;
  return typeof mediaType === "string" && /^[\w.+-]+\/[\w.+-]+$/u.test(mediaType)
    ? mediaType
    : undefined;
}

const extensions: Record<string, string> = {
  "octet-stream": "bin",
  plain: "txt",
  jpeg: "jpg",
  "svg+xml": "svg",
  mpeg: "mp3",
};

function extensionOf(mediaType: string): string {
  const subtype = mediaType.split("/")[1] ?? "bin";
  return extensions[subtype] ?? subtype.split("+")[0] ?? "bin";
}

/**
 * The node and port that produced the binary at `path` of a run output, following Workflow
 * Runner's output shape: a single terminal node's outputs by port id, or several terminal nodes'
 * outputs by node id. An End node's output resolves to the node wired into that port.
 */
function producerOf(workflow: ExecutableWorkflow, path: readonly (string | number)[]) {
  const sources = new Set(workflow.edges.map((edge) => edge.sourceNodeId));
  const terminals = workflow.nodes.filter((node) => !sources.has(node.id));
  const single = terminals.length === 1;
  const terminal = single
    ? terminals[0]
    : terminals.find((node) => node.id === String(path[0] ?? ""));
  const rest = single ? path : path.slice(1);
  const portId = rest.length > 0 ? String(rest[0]) : "result";
  const outputName = [single ? [] : [String(path[0])], rest.length > 0 ? rest : [portId]]
    .flat()
    .join(".");
  if (!terminal) {
    return { nodeId: String(path[0] ?? ""), portId, outputName, mediaType: undefined };
  }
  const edge = workflow.edges.find(
    (candidate) => candidate.targetNodeId === terminal.id && candidate.targetPortId === portId,
  );
  const endPort = terminal.inputs?.find((port) => port.id === portId) as
    | PortWithPayload
    | undefined;
  if (edge) {
    const source = workflow.nodes.find((node) => node.id === edge.sourceNodeId);
    const sourcePort = source?.outputs?.find((port) => port.id === edge.sourcePortId) as
      | PortWithPayload
      | undefined;
    return {
      nodeId: edge.sourceNodeId,
      portId: edge.sourcePortId,
      outputName,
      mediaType: concreteMediaType(endPort) ?? concreteMediaType(sourcePort),
    };
  }
  const ownPort = terminal.outputs?.find((port) => port.id === portId) as
    | PortWithPayload
    | undefined;
  return {
    nodeId: terminal.id,
    portId,
    outputName,
    mediaType: concreteMediaType(ownPort) ?? concreteMediaType(endPort),
  };
}

/** Attempt and time of a node's last success, from Workflow Runner's lifecycle events. */
function lastSuccessOf(events: readonly unknown[] | undefined, nodeId: string) {
  let found: { attempt?: number; timestamp?: string } | undefined;
  for (const event of events ?? []) {
    if (!isPlainRecord(event) || event.type !== "node.succeeded" || event.nodeId !== nodeId) {
      continue;
    }
    found = {
      ...(typeof event.attempt === "number" ? { attempt: event.attempt } : {}),
      ...(typeof event.timestamp === "string" ? { timestamp: event.timestamp } : {}),
    };
  }
  return found;
}

export type RetainRunArtifactsInput = {
  store: WorkflowArtifactStore;
  workflow: ExecutableWorkflow;
  /** The running record, after its dispatch claim. */
  run: WorkflowRunRecord;
  output: unknown;
  events: readonly unknown[] | undefined;
  simulated: boolean;
  finishedAt: string;
};

export type RetainedRunArtifacts = {
  output: unknown;
  events: readonly unknown[] | undefined;
  artifacts: WorkflowArtifactReference[];
};

/**
 * Retains every binary value of a succeeded run's output in the artifact store and replaces it
 * with its JSON-safe reference. Event payloads reuse the reference for the same bytes (Runner's
 * `run.succeeded` event repeats the output); other binaries in events become Runner's
 * `{ payload: "binary", byteLength }` summary. Nothing is saved when the rest of the result is not
 * JSON-safe; bytes are saved before the caller persists the run, so a stored reference never
 * points at missing bytes.
 */
export function retainRunArtifacts(input: RetainRunArtifactsInput): RetainedRunArtifacts {
  const { run } = input;
  const retained: Array<{ reference: WorkflowArtifactReference; bytes: Uint8Array }> = [];
  const references = new Map<BinaryValue, WorkflowArtifactReference>();
  const output = mapBinaries(input.output, (binary, path) => {
    const known = references.get(binary);
    if (known) return clone(known);
    const bytes = copyBytes(binary);
    const producer = producerOf(input.workflow, path);
    const success = lastSuccessOf(input.events, producer.nodeId);
    const mediaType = producer.mediaType ?? "application/octet-stream";
    const reference: WorkflowArtifactReference = {
      kind: "artifact",
      artifactId: `art-${createHash("sha256")
        .update(JSON.stringify([run.id, run.dispatchAttempts, path]))
        .digest("hex")
        .slice(0, 32)}`,
      mediaType,
      byteLength: bytes.byteLength,
      sha256: sha256Hex(bytes),
      name: `${producer.outputName}.${extensionOf(mediaType)}`,
      provenance: {
        runId: run.id,
        nodeId: producer.nodeId,
        portId: producer.portId,
        ...(success?.attempt === undefined ? {} : { attempt: success.attempt }),
        workflowId: run.workflowId,
        workflowVersion: run.workflowVersion,
        workflowDigest: run.workflowDigest,
        producedAt: success?.timestamp ?? input.finishedAt,
        ...(input.simulated ? { simulated: true as const } : {}),
      },
    };
    references.set(binary, reference);
    retained.push({ reference, bytes });
    return clone(reference);
  });
  const events =
    input.events &&
    (mapBinaries(input.events, (binary) => {
      const known = references.get(binary);
      return known ? clone(known) : { payload: "binary", byteLength: binary.byteLength };
    }) as readonly unknown[]);
  // Refuse the whole result before retaining anything when the rest cannot be stored as JSON.
  assertOptionalJsonSafe(output, "output");
  assertOptionalJsonSafe(events, "events");
  for (const { reference, bytes } of retained) {
    input.store.saveArtifact(reference, bytes);
  }
  return { output, events, artifacts: retained.map(({ reference }) => clone(reference)) };
}

/**
 * Whether an input value is an artifact reference the engine resolves to bytes: Workflow Editor's
 * `WorkflowExecutionArtifact` shape, `{ kind: "artifact", artifactId, provenance, ... }`.
 */
function isArtifactInput(
  value: unknown,
): value is Record<string, unknown> & { artifactId: string } {
  return (
    isPlainRecord(value) &&
    value.kind === "artifact" &&
    typeof value.artifactId === "string" &&
    isPlainRecord(value.provenance)
  );
}

/** The retained bytes an input reference names, checked against the reference and the store. */
function artifactInputBytes(
  store: WorkflowArtifactStore,
  reference: Record<string, unknown> & { artifactId: string },
  path: string,
): Uint8Array {
  const { artifactId } = reference;
  const retained = isWorkflowArtifactId(artifactId) ? store.getArtifact(artifactId) : undefined;
  if (!retained) {
    throw new InvalidWorkflowRunRequestError(path, `artifact ${artifactId} is not retained.`);
  }
  if (
    (reference.sha256 !== undefined && reference.sha256 !== retained.sha256) ||
    (reference.byteLength !== undefined && reference.byteLength !== retained.byteLength)
  ) {
    throw new InvalidWorkflowRunRequestError(
      path,
      `artifact ${artifactId} is retained with a different size or SHA-256 than the reference.`,
    );
  }
  const bytes = store.readArtifact(artifactId);
  if (!bytes || bytes.byteLength !== retained.byteLength || sha256Hex(bytes) !== retained.sha256) {
    throw new InvalidWorkflowRunRequestError(
      path,
      `the retained bytes of artifact ${artifactId} are missing or no longer match their SHA-256.`,
    );
  }
  return bytes;
}

/**
 * Replaces every artifact reference in a run's JSON input with the exact retained bytes
 * (`Uint8Array`) for the dispatcher. The run record keeps the references; this copy is built for
 * each dispatch attempt. Throws InvalidWorkflowRunRequestError for an unknown or stale reference.
 */
export function resolveArtifactInputs(
  store: WorkflowArtifactStore,
  input: Record<string, unknown>,
): Record<string, unknown> {
  const resolve = (value: unknown, path: string): unknown => {
    if (isArtifactInput(value)) return artifactInputBytes(store, value, path);
    if (Array.isArray(value)) return value.map((item, index) => resolve(item, `${path}[${index}]`));
    if (!isPlainRecord(value)) return value;
    return Object.fromEntries(
      Object.entries(value).map(([key, item]) => [key, resolve(item, `${path}.${key}`)]),
    );
  };
  return resolve(input, "input") as Record<string, unknown>;
}

/** Workflow Editor's `WorkflowExecutionEvidence`. */
export type WorkflowRunEvidence = "real" | "simulated";

/**
 * A run's results in the shape of Workflow Editor's `WorkflowExecutionSnapshot` fields (#102):
 * named outputs keyed by End node port id, with file outputs as artifact references.
 */
export type WorkflowRunResults = {
  runId: string;
  workflowId: string;
  workflowVersion: number;
  workflowDigest: string;
  state: WorkflowRunStatus;
  /** `historical` once the run can no longer change on its own. */
  mode: "live" | "historical";
  evidence: WorkflowRunEvidence;
  outputs: Record<string, unknown>;
  /** Every artifact the run retained, also those nested inside outputs. */
  artifacts: WorkflowArtifactReference[];
  /** Runner lifecycle events for the editor's node snapshot; binaries are references. */
  events?: readonly unknown[];
  error?: unknown;
  finishedAt?: string;
};

const settledStatuses = new Set<WorkflowRunStatus>([
  "succeeded",
  "failed",
  "cancelled",
  "interrupted",
]);

function isArtifactReference(value: unknown): boolean {
  return isPlainRecord(value) && value.kind === "artifact" && typeof value.artifactId === "string";
}

export function workflowRunResults(run: WorkflowRunRecord): WorkflowRunResults {
  const outputs =
    run.output === undefined
      ? {}
      : isPlainRecord(run.output) && !isArtifactReference(run.output)
        ? clone(run.output)
        : { result: clone(run.output) };
  return {
    runId: run.id,
    workflowId: run.workflowId,
    workflowVersion: run.workflowVersion,
    workflowDigest: run.workflowDigest,
    state: run.status,
    mode: settledStatuses.has(run.status) ? "historical" : "live",
    evidence: run.simulated ? "simulated" : "real",
    outputs,
    artifacts: clone(run.artifacts ?? []),
    ...(run.events ? { events: clone(run.events) } : {}),
    ...(run.error === undefined ? {} : { error: clone(run.error) }),
    ...(run.finishedAt ? { finishedAt: run.finishedAt } : {}),
  };
}
