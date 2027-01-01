/**
 * Times the file store against a history of finished scheduled runs.
 *
 *   bun benchmarks/file-store.ts [--runs 2000] [--events 40] [--samples 7] [--parent <directory>]
 *
 * Workload: one workflow with one cron trigger. Every run is stored the way the engine stores a
 * scheduled run: claim the occurrence with its queued run, claim the run for dispatch, save it as
 * succeeded with `--events` lifecycle events. The history is built through the public store
 * interface only, so the script measures any on-disk layout. Building it is not part of the
 * measured calls; its duration is reported separately.
 *
 * Each call is timed `--samples` times and the fastest sample is the result: on a shared machine
 * the slower samples measure the other work. Wall-clock results are informational and compare
 * only between runs on the same machine under similar load; the load average is part of the
 * output. The store lives in a new directory below `--parent` (default: the system's temporary
 * directory), which the script removes again.
 *
 * Prints one JSON document to stdout.
 */
import { mkdtempSync, readdirSync, rmSync, statSync } from "node:fs";
import { cpus, loadavg, tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";

import {
  createFileWorkflowEngineStore,
  type WorkflowEngineStore,
  type WorkflowRunRecord,
  type WorkflowScheduleClaim,
} from "../src/index";

const { values } = parseArgs({
  options: {
    runs: { type: "string", default: "2000" },
    events: { type: "string", default: "40" },
    samples: { type: "string", default: "7" },
    parent: { type: "string", default: tmpdir() },
  },
});

function positiveInteger(name: string, value: string): number {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed <= 0) {
    throw new Error(`--${name} must be a positive integer, got ${value}.`);
  }
  return parsed;
}

const runCount = positiveInteger("runs", values.runs);
const eventCount = positiveInteger("events", values.events);
const sampleCount = positiveInteger("samples", values.samples);

const WORKFLOW_ID = "benchmark";
const TRIGGER_ID = "benchmark-cron";
const FIRST_OCCURRENCE = Date.parse("2026-01-01T00:00:00.000Z");

/** The occurrence of minute `index`, as a one-minute cron would produce it. */
function occurrence(index: number): { claim: WorkflowScheduleClaim; queued: WorkflowRunRecord } {
  const scheduledAt = new Date(FIRST_OCCURRENCE + index * 60_000).toISOString();
  const claim = {
    triggerId: TRIGGER_ID,
    scheduledAt,
    idempotencyKey: `schedule:${TRIGGER_ID}:${scheduledAt}`,
  };
  return {
    claim,
    queued: {
      id: `run-${String(index).padStart(8, "0")}`,
      workflowId: WORKFLOW_ID,
      workflowVersion: 1,
      workflowDigest: "sha256:benchmark",
      triggerId: TRIGGER_ID,
      idempotencyKey: claim.idempotencyKey,
      status: "queued",
      dispatchAttempts: 0,
      input: { scheduledAt },
      context: {},
      createdAt: scheduledAt,
    },
  };
}

function lifecycleEvents(at: string): unknown[] {
  return Array.from({ length: eventCount }, (_, index) => ({
    type: index % 2 === 0 ? "node.started" : "node.succeeded",
    nodeId: `node-${Math.floor(index / 2)}`,
    attempt: 1,
    at,
  }));
}

function storeFinishedRun(store: WorkflowEngineStore, index: number): WorkflowRunRecord {
  const { claim, queued } = occurrence(index);
  if (!store.claimScheduleRun(claim, queued)) {
    throw new Error(`Occurrence ${claim.scheduledAt} was already claimed.`);
  }
  const running = store.claimRunForDispatch(queued.id, claim.scheduledAt);
  if (!running) {
    throw new Error(`Run ${queued.id} could not be claimed for dispatch.`);
  }
  const finished: WorkflowRunRecord = {
    ...running,
    status: "succeeded",
    output: { ok: true },
    events: lifecycleEvents(claim.scheduledAt),
    finishedAt: claim.scheduledAt,
  };
  store.saveRun(finished);
  return finished;
}

function milliseconds(operation: () => void): number {
  const start = performance.now();
  operation();
  return performance.now() - start;
}

/** Times `operation(index)` once per sample; every sample gets its own index. */
function sample(operation: (index: number) => void): { bestMs: number; samplesMs: number[] } {
  const samplesMs = Array.from({ length: sampleCount }, (_, index) =>
    Number(milliseconds(() => operation(index)).toFixed(3)),
  );
  return { bestMs: Math.min(...samplesMs), samplesMs };
}

/** `megabytes` is what the files contain; `megabytesOnDisk` is what the file system allocated. */
function diskUsage(directory: string): {
  files: number;
  megabytes: number;
  megabytesOnDisk: number;
} {
  let files = 0;
  let bytes = 0;
  let allocatedBytes = 0;
  for (const entry of readdirSync(directory, { withFileTypes: true, recursive: true })) {
    if (entry.isFile()) {
      const stats = statSync(join(entry.parentPath, entry.name));
      files += 1;
      bytes += stats.size;
      allocatedBytes += stats.blocks * 512;
    }
  }
  const megabytes = (value: number) => Number((value / 1_000_000).toFixed(2));
  return { files, megabytes: megabytes(bytes), megabytesOnDisk: megabytes(allocatedBytes) };
}

const directory = mkdtempSync(join(resolve(values.parent), "workflow-engine-file-store-bench-"));
try {
  const store = createFileWorkflowEngineStore(join(directory, "state.json"));
  store.saveDefinition({
    workflowId: WORKFLOW_ID,
    version: 1,
    digest: "sha256:benchmark",
    workflow: {
      format: "@moritzbrantner/workflow/compiled",
      version: 1,
      nodes: [{ id: "start", kind: "control.start", outputs: [{ id: "out" }] }],
      edges: [],
      order: ["start"],
    },
    createdAt: new Date(FIRST_OCCURRENCE).toISOString(),
  });
  store.saveTrigger({
    id: TRIGGER_ID,
    type: "cron",
    workflowId: WORKFLOW_ID,
    workflowVersion: 1,
    enabled: true,
    cron: "* * * * *",
  });

  const loadBefore = loadavg()[0];
  const buildSeconds =
    milliseconds(() => {
      for (let index = 0; index < runCount; index += 1) {
        storeFinishedRun(store, index);
      }
    }) / 1000;
  const disk = diskUsage(directory);

  // Every sample works on its own new occurrence after the history, so none of them is a no-op.
  const middleRunId = occurrence(Math.floor(runCount / 2)).queued.id;
  const middleKey = occurrence(Math.floor(runCount / 2)).claim.idempotencyKey;
  const calls = {
    "listTriggers()": sample(() => store.listTriggers()),
    "getRun()": sample(() => store.getRun(middleRunId)),
    "getRunByIdempotencyKey()": sample(() => store.getRunByIdempotencyKey(middleKey)),
    "saveRun() of a new run": sample((index) =>
      store.saveRun({
        ...occurrence(runCount + index).queued,
        idempotencyKey: `manual:${index}`,
      }),
    ),
    "claimScheduleRun() of a new occurrence": sample((index) => {
      const { claim, queued } = occurrence(runCount + sampleCount + index);
      store.claimScheduleRun(claim, queued);
    }),
    "claimRunForDispatch()": sample((index) =>
      store.claimRunForDispatch(
        occurrence(runCount + index).queued.id,
        new Date(FIRST_OCCURRENCE).toISOString(),
      ),
    ),
    "listRuns()": sample(() => store.listRuns()),
  };

  process.stdout.write(
    `${JSON.stringify(
      {
        workload: { runs: runCount, eventsPerRun: eventCount, samples: sampleCount },
        environment: {
          bun: process.versions.bun,
          platform: `${process.platform}-${process.arch}`,
          cpu: cpus()[0]?.model,
          cores: cpus().length,
          loadAverageBefore: loadBefore,
          loadAverageAfter: loadavg()[0],
        },
        store: disk,
        buildSeconds: Number(buildSeconds.toFixed(2)),
        calls,
      },
      null,
      2,
    )}\n`,
  );
} finally {
  rmSync(directory, { recursive: true, force: true });
}
