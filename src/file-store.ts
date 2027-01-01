import { createHash, randomUUID } from "node:crypto";
import {
  linkSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  statSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { dirname, join, resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";

import {
  assertStorableRecord as assertStorable,
  clone,
  withoutUndefinedFields,
} from "./json-value.js";
import { assertWorkflowRunTransition, prepareWorkflowRunForDispatch } from "./run-state.js";
import {
  WorkflowDefinitionVersionConflictError,
  WorkflowRunIdConflictError,
  WorkflowRunIdempotencyConflictError,
} from "./store-errors.js";
import type {
  WorkflowDefinition,
  WorkflowEngineStore,
  WorkflowRunRecord,
  WorkflowScheduleClaim,
  WorkflowTrigger,
} from "./types.js";

const FILE_STORE_SCHEMA_VERSION = 2 as const;
const LOCK_RETRY_MILLISECONDS = 5;
const LOCK_TIMEOUT_MILLISECONDS = 5_000;

/** What the host registered. Its size follows the registrations, not the number of runs. */
type PersistedWorkflowEngineState = {
  schemaVersion: typeof FILE_STORE_SCHEMA_VERSION;
  definitions: WorkflowDefinition[];
  triggers: WorkflowTrigger[];
};

/** Names the run that holds an idempotency key. */
type RunKeyPointer = { idempotencyKey: string; runId: string };

/** A claimed occurrence. `runId` names the queued run that `claimScheduleRun` stored with it. */
type StoredScheduleClaim = { claim: WorkflowScheduleClaim; runId?: string };

function emptyState(): PersistedWorkflowEngineState {
  return { schemaVersion: FILE_STORE_SCHEMA_VERSION, definitions: [], triggers: [] };
}

function isErrno(error: unknown, code: string): error is NodeJS.ErrnoException {
  return error instanceof Error && "code" in error && error.code === code;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Parses one JSON file of the store; `undefined` when the file does not exist. */
function readJsonFile(path: string, kind: string): unknown {
  let contents: string;
  try {
    contents = readFileSync(path, "utf8");
  } catch (error) {
    if (isErrno(error, "ENOENT")) {
      return undefined;
    }
    throw error;
  }

  try {
    return JSON.parse(contents) as unknown;
  } catch (error) {
    throw new Error(
      `Workflow engine ${kind} at ${path} is not valid JSON: ${error instanceof Error ? error.message : String(error)}`,
      { cause: error },
    );
  }
}

function malformed(path: string, kind: string): Error {
  return new Error(`Workflow engine ${kind} at ${path} is malformed.`);
}

function readState(filePath: string): PersistedWorkflowEngineState {
  const value = readJsonFile(filePath, "state");
  if (value === undefined) {
    return emptyState();
  }
  if (
    !isRecord(value) ||
    value.schemaVersion !== FILE_STORE_SCHEMA_VERSION ||
    !Array.isArray(value.definitions) ||
    !Array.isArray(value.triggers)
  ) {
    throw new Error(
      `Workflow engine state at ${filePath} has an unsupported or malformed schema (expected schemaVersion ${FILE_STORE_SCHEMA_VERSION}).`,
    );
  }
  return value as PersistedWorkflowEngineState;
}

function readRunFile(path: string): WorkflowRunRecord | undefined {
  const value = readJsonFile(path, "run");
  if (value === undefined) {
    return undefined;
  }
  if (
    !isRecord(value) ||
    typeof value.id !== "string" ||
    typeof value.idempotencyKey !== "string" ||
    typeof value.createdAt !== "string"
  ) {
    throw malformed(path, "run");
  }
  return value as WorkflowRunRecord;
}

function readRunKeyPointer(path: string): RunKeyPointer | undefined {
  const value = readJsonFile(path, "run key");
  if (value === undefined) {
    return undefined;
  }
  if (!isRecord(value) || typeof value.runId !== "string") {
    throw malformed(path, "run key");
  }
  return value as RunKeyPointer;
}

function readStoredScheduleClaim(path: string): StoredScheduleClaim | undefined {
  const value = readJsonFile(path, "schedule claim");
  if (value === undefined) {
    return undefined;
  }
  if (
    !isRecord(value) ||
    !isRecord(value.claim) ||
    typeof value.claim.idempotencyKey !== "string" ||
    (value.runId !== undefined && typeof value.runId !== "string")
  ) {
    throw malformed(path, "schedule claim");
  }
  return value as StoredScheduleClaim;
}

function compareStrings(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  return left > right ? 1 : 0;
}

function compareRuns(left: WorkflowRunRecord, right: WorkflowRunRecord): number {
  return compareStrings(left.createdAt, right.createdAt) || compareStrings(left.id, right.id);
}

/**
 * The file of the record with this identity. Ids and keys are the host's strings, so the name is
 * their digest: always a valid file name, whatever they contain and however long they are.
 */
function recordFileName(identity: string): string {
  return `${createHash("sha256").update(identity).digest("hex")}.json`;
}

let temporaryFileSequence = 0;

/**
 * Replaces the file in one step: readers see the previous contents or the new ones, never a part.
 * A writer that dies before the rename leaves a `.tmp` file behind, which nothing reads.
 */
function writeJsonFile(path: string, value: unknown): void {
  mkdirSync(dirname(path), { recursive: true });
  temporaryFileSequence += 1;
  const temporaryPath = `${path}.${process.pid}.${temporaryFileSequence}.tmp`;

  try {
    writeFileSync(temporaryPath, `${JSON.stringify(value, null, 2)}\n`, {
      encoding: "utf8",
      mode: 0o600,
    });
    renameSync(temporaryPath, path);
  } catch (error) {
    unlinkIfPresent(temporaryPath);
    throw error;
  }
}

function writeState(filePath: string, state: PersistedWorkflowEngineState): void {
  state.definitions.sort(
    (left, right) =>
      compareStrings(left.workflowId, right.workflowId) || left.version - right.version,
  );
  state.triggers.sort((left, right) => compareStrings(left.id, right.id));
  writeJsonFile(filePath, state);
}

function sleep(milliseconds: number): void {
  const buffer = new SharedArrayBuffer(4);
  Atomics.wait(new Int32Array(buffer), 0, 0, milliseconds);
}

function processIsAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    if (isErrno(error, "ESRCH")) {
      return false;
    }
    if (isErrno(error, "EPERM")) {
      return true;
    }
    throw error;
  }
}

/**
 * Kernel start time of a process (Linux /proc/<pid>/stat field 22), which distinguishes process
 * incarnations that reuse a pid, e.g. a restarted container whose writer is pid 1 again.
 * Returns undefined where /proc is unavailable; liveness then falls back to the pid alone.
 */
function processStartTime(pid: number | "self"): string | undefined {
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
    // Fields after the parenthesised command name start at field 3 (state).
    const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
    return fields[19] || undefined;
  } catch {
    return undefined;
  }
}

function lockOwnerIsAlive(pid: number, startTime: unknown): boolean {
  if (!processIsAlive(pid)) {
    return false;
  }
  if (typeof startTime !== "string") {
    return true;
  }
  const current = processStartTime(pid);
  return current === undefined || current === startTime;
}

type ObservedLockOwner = { raw: string; pid: number } | "missing" | "held";

function observeLockOwner(lockPath: string): ObservedLockOwner {
  let raw: string;
  try {
    raw = readFileSync(lockPath, "utf8");
  } catch (error) {
    if (isErrno(error, "ENOENT")) {
      return "missing";
    }
    return "held";
  }

  let owner: unknown;
  try {
    owner = JSON.parse(raw) as unknown;
  } catch {
    return "held";
  }
  if (
    typeof owner !== "object" ||
    owner === null ||
    Array.isArray(owner) ||
    !("pid" in owner) ||
    typeof owner.pid !== "number" ||
    !Number.isSafeInteger(owner.pid) ||
    owner.pid <= 0 ||
    lockOwnerIsAlive(owner.pid, "startTime" in owner ? owner.startTime : undefined)
  ) {
    return "held";
  }
  return { raw, pid: owner.pid };
}

function unlinkIfPresent(path: string): void {
  try {
    unlinkSync(path);
  } catch (error) {
    if (!isErrno(error, "ENOENT")) {
      throw error;
    }
  }
}

/**
 * Removes the lock only if it is still the exact stale instance that was inspected.
 *
 * Every lock instance carries a unique owner record (pid, timestamp and token), and a reclaimer
 * must first create the exclusive reclaim marker for that instance. Only the marker holder may
 * unlink the instance, so after re-reading the lock under the marker it is guaranteed to still be
 * the stale instance and cannot be a replacement acquired by another process. A marker abandoned
 * by a reclaimer that died inside this short critical section is cleared after the lock timeout.
 */
function reclaimOrphanedLock(lockPath: string): boolean {
  const observed = observeLockOwner(lockPath);
  if (observed === "missing") {
    return true;
  }
  if (observed === "held") {
    return false;
  }

  const instance = createHash("sha256").update(observed.raw).digest("hex").slice(0, 32);
  const markerPath = `${lockPath}.reclaim-${instance}`;
  try {
    writeFileSync(markerPath, `${JSON.stringify({ pid: process.pid })}\n`, {
      encoding: "utf8",
      mode: 0o600,
      flag: "wx",
    });
  } catch (error) {
    if (!isErrno(error, "EEXIST")) {
      return false;
    }
    clearAbandonedReclaimMarker(markerPath);
    return false;
  }

  try {
    let current: string;
    try {
      current = readFileSync(lockPath, "utf8");
    } catch (error) {
      return isErrno(error, "ENOENT");
    }
    if (current !== observed.raw) {
      return false;
    }
    unlinkIfPresent(lockPath);
    return true;
  } finally {
    unlinkIfPresent(markerPath);
  }
}

function clearAbandonedReclaimMarker(markerPath: string): void {
  try {
    if (Date.now() - statSync(markerPath).mtimeMs > LOCK_TIMEOUT_MILLISECONDS) {
      unlinkIfPresent(markerPath);
    }
  } catch (error) {
    if (!isErrno(error, "ENOENT")) {
      throw error;
    }
  }
}

let lockOwnerSequence = 0;

/**
 * Publishes the lock with its ownership record already complete: the owner JSON is written to
 * a private file first and then hard-linked into place, which fails atomically with EEXIST when
 * the lock is held. A crash can leave only a private owner file behind, never a lock whose owner
 * cannot be determined.
 */
function publishLock(lockPath: string): void {
  lockOwnerSequence += 1;
  const ownerPath = `${lockPath}.${process.pid}.${lockOwnerSequence}.owner`;
  writeFileSync(
    ownerPath,
    `${JSON.stringify({
      pid: process.pid,
      startTime: processStartTime("self"),
      acquiredAt: new Date().toISOString(),
      token: randomUUID(),
    })}\n`,
    { encoding: "utf8", mode: 0o600, flag: "wx" },
  );
  try {
    linkSync(ownerPath, lockPath);
  } finally {
    unlinkSync(ownerPath);
  }
}

function withFileLock<T>(filePath: string, operation: () => T): T {
  mkdirSync(dirname(filePath), { recursive: true });
  const lockPath = `${filePath}.lock`;
  const deadline = Date.now() + LOCK_TIMEOUT_MILLISECONDS;
  let acquired = false;

  while (!acquired) {
    try {
      publishLock(lockPath);
      acquired = true;
    } catch (error) {
      if (!isErrno(error, "EEXIST")) {
        throw new Error(`Could not acquire workflow engine store lock ${lockPath}.`, {
          cause: error,
        });
      }
      if (reclaimOrphanedLock(lockPath)) {
        continue;
      }
      if (Date.now() >= deadline) {
        throw new Error(`Could not acquire workflow engine store lock ${lockPath}.`, {
          cause: error,
        });
      }
      sleep(LOCK_RETRY_MILLISECONDS);
    }
  }

  try {
    return operation();
  } finally {
    unlinkSync(lockPath);
  }
}

function mutateState<T>(
  filePath: string,
  mutation: (state: PersistedWorkflowEngineState) => { value: T; changed: boolean },
): T {
  return withFileLock(filePath, () => {
    const state = readState(filePath);
    const result = mutation(state);
    if (result.changed) {
      writeState(filePath, state);
    }
    return result.value;
  });
}

/**
 * Single-host store in local JSON files. `path` names the state file; everything else lies
 * beside it under the same name:
 *
 * - `<path>`: definitions and triggers.
 * - `<path>.lock`: held by the one process that is changing the store.
 * - `<path>.records/runs/<sha256 of the run id>.json`: one run.
 * - `<path>.records/run-keys/<sha256 of the idempotency key>.json`: the id of the run with that key.
 * - `<path>.records/schedule-claims/<sha256 of the JSON array [triggerId, scheduledAt]>.json`:
 *   one claimed occurrence, with the id of its run when `claimScheduleRun` claimed it.
 *
 * Cost: reading or saving one run, claiming an occurrence and reading definitions or triggers
 * touch a fixed number of files, so they do not slow down as runs accumulate. `listRuns` reads
 * every run file. Nothing removes finished runs, their keys or claims.
 *
 * Every file is replaced atomically. A change that needs several files writes the run file last:
 * a run key or a schedule claim that names a run counts only when that run exists and carries the
 * same idempotency key. A writer that dies halfway therefore leaves nothing behind that a reader
 * takes for stored, and the next writer overwrites what it left.
 */
export function createFileWorkflowEngineStore(path: string): WorkflowEngineStore {
  const filePath = resolve(path);
  const runsPath = join(`${filePath}.records`, "runs");
  const runPath = (runId: string) => join(runsPath, recordFileName(runId));
  const runKeyPath = (idempotencyKey: string) =>
    join(`${filePath}.records`, "run-keys", recordFileName(idempotencyKey));
  const scheduleClaimPath = (claim: WorkflowScheduleClaim) =>
    join(
      `${filePath}.records`,
      "schedule-claims",
      recordFileName(JSON.stringify([claim.triggerId, claim.scheduledAt])),
    );

  const readRun = (runId: string) => readRunFile(runPath(runId));

  const readRunByIdempotencyKey = (idempotencyKey: string): WorkflowRunRecord | undefined => {
    const pointer = readRunKeyPointer(runKeyPath(idempotencyKey));
    const run = pointer && readRun(pointer.runId);
    return run?.idempotencyKey === idempotencyKey ? run : undefined;
  };

  const scheduleIsClaimed = (claim: WorkflowScheduleClaim): boolean => {
    const stored = readStoredScheduleClaim(scheduleClaimPath(claim));
    if (!stored) {
      return false;
    }
    return (
      stored.runId === undefined ||
      readRun(stored.runId)?.idempotencyKey === stored.claim.idempotencyKey
    );
  };

  /** Stores a run whose key file is missing. The run file comes last: it makes the key count. */
  const writeRunWithKey = (run: WorkflowRunRecord): void => {
    const pointer: RunKeyPointer = { idempotencyKey: run.idempotencyKey, runId: run.id };
    writeJsonFile(runKeyPath(run.idempotencyKey), pointer);
    writeJsonFile(runPath(run.id), run);
  };

  return {
    saveDefinition(definition) {
      assertStorable(definition, "definition");
      return mutateState(filePath, (state) => {
        const existing = state.definitions.find(
          (candidate) =>
            candidate.workflowId === definition.workflowId &&
            candidate.version === definition.version,
        );
        if (existing) {
          if (
            existing.digest === definition.digest &&
            isDeepStrictEqual(existing.workflow, definition.workflow)
          ) {
            return { value: existing, changed: false };
          }
          throw new WorkflowDefinitionVersionConflictError(
            definition.workflowId,
            definition.version,
          );
        }

        const stored = withoutUndefinedFields(definition);
        state.definitions.push(stored);
        // The result must not share objects with the caller's definition.
        return { value: clone(stored), changed: true };
      });
    },

    listDefinitions(workflowId) {
      return readState(filePath)
        .definitions.filter((definition) => definition.workflowId === workflowId)
        .sort((left, right) => left.version - right.version);
    },

    saveTrigger(trigger) {
      assertStorable(trigger, "trigger");
      mutateState(filePath, (state) => {
        const index = state.triggers.findIndex((candidate) => candidate.id === trigger.id);
        if (index >= 0) {
          const existing = state.triggers[index];
          if (existing && isDeepStrictEqual(existing, trigger)) {
            return { value: undefined, changed: false };
          }
          state.triggers[index] = trigger;
        } else {
          state.triggers.push(trigger);
        }
        return { value: undefined, changed: true };
      });
    },

    getTrigger(triggerId) {
      return readState(filePath).triggers.find((candidate) => candidate.id === triggerId);
    },

    listTriggers() {
      return readState(filePath).triggers.sort((left, right) => compareStrings(left.id, right.id));
    },

    claimSchedule(claim) {
      assertStorable(claim, "scheduleClaim");
      return withFileLock(filePath, () => {
        if (scheduleIsClaimed(claim)) {
          return false;
        }
        const stored: StoredScheduleClaim = { claim };
        writeJsonFile(scheduleClaimPath(claim), stored);
        return true;
      });
    },

    claimScheduleRun(claim, run) {
      assertStorable(claim, "scheduleClaim");
      assertStorable(run, "run");
      return withFileLock(filePath, () => {
        if (scheduleIsClaimed(claim)) {
          return false;
        }
        if (readRun(run.id)) {
          throw new WorkflowRunIdConflictError(run.id);
        }
        if (
          run.status !== "queued" ||
          run.dispatchAttempts !== 0 ||
          run.triggerId !== claim.triggerId ||
          run.idempotencyKey !== claim.idempotencyKey
        ) {
          throw new Error(
            "Scheduled workflow runs must start queued and match their schedule claim.",
          );
        }
        if (readRunByIdempotencyKey(run.idempotencyKey)) {
          throw new WorkflowRunIdempotencyConflictError(run.idempotencyKey);
        }
        assertWorkflowRunTransition(undefined, run);

        // Until the run file exists the claim does not count, so the two are stored as one.
        const stored: StoredScheduleClaim = { claim, runId: run.id };
        writeJsonFile(scheduleClaimPath(claim), stored);
        writeRunWithKey(run);
        return true;
      });
    },

    saveRun(run) {
      assertStorable(run, "run");
      withFileLock(filePath, () => {
        const sameKey = readRunByIdempotencyKey(run.idempotencyKey);
        if (sameKey && sameKey.id !== run.id) {
          throw new WorkflowRunIdempotencyConflictError(run.idempotencyKey);
        }

        const previous = sameKey ?? readRun(run.id);
        assertWorkflowRunTransition(previous, run);
        if (previous && isDeepStrictEqual(previous, run)) {
          return;
        }
        if (sameKey) {
          // The idempotency key of a stored run never changes, so its key file stays as it is.
          writeJsonFile(runPath(run.id), run);
        } else {
          writeRunWithKey(run);
        }
      });
    },

    claimRunForDispatch(runId, startedAt, claimOptions) {
      return withFileLock(filePath, () => {
        const current = readRun(runId);
        const claimed = current && prepareWorkflowRunForDispatch(current, startedAt, claimOptions);
        if (!claimed) {
          return undefined;
        }
        writeJsonFile(runPath(runId), claimed);
        return claimed;
      });
    },

    getRun(runId) {
      return readRun(runId);
    },

    getRunByIdempotencyKey(idempotencyKey) {
      return readRunByIdempotencyKey(idempotencyKey);
    },

    listRuns() {
      let fileNames: string[];
      try {
        fileNames = readdirSync(runsPath);
      } catch (error) {
        if (isErrno(error, "ENOENT")) {
          return [];
        }
        throw error;
      }
      return fileNames
        .filter((fileName) => fileName.endsWith(".json"))
        .flatMap((fileName) => readRunFile(join(runsPath, fileName)) ?? [])
        .sort(compareRuns);
    },
  };
}
