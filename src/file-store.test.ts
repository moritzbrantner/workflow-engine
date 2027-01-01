import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  existsSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  utimesSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  createFileWorkflowEngineStore,
  createInMemoryWorkflowEngineStore,
  createWorkflowEngine,
  digestExecutableWorkflow,
  InvalidWorkflowRunTransitionError,
  WorkflowDefinitionVersionConflictError,
  WorkflowDispatchError,
  WorkflowRunIdempotencyConflictError,
  type ExecutableWorkflow,
  type WorkflowDefinition,
  type WorkflowEngineStore,
  type WorkflowRunRecord,
} from "./index";

const workflow: ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled",
  version: 1,
  nodes: [
    { id: "start", kind: "control.start", outputs: [{ id: "out" }] },
    { id: "end", kind: "control.end", inputs: [{ id: "in" }] },
  ],
  edges: [
    {
      id: "edge",
      sourceNodeId: "start",
      sourcePortId: "out",
      targetNodeId: "end",
      targetPortId: "in",
    },
  ],
  order: ["start", "end"],
};

function changedWorkflow(): ExecutableWorkflow {
  return {
    ...workflow,
    nodes: workflow.nodes.map((node) =>
      node.id === "start" ? { ...node, label: "Changed" } : node,
    ),
  };
}

function deterministicIds(prefix: string) {
  let next = 1;
  return () => `${prefix}-${next++}`;
}

test("file store survives restart without rewriting an already registered definition", async () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-store-"));
  const filePath = join(directory, "state.json");

  try {
    const firstStore = createFileWorkflowEngineStore(filePath);
    const firstEngine = createWorkflowEngine({
      store: firstStore,
      createId: deterministicIds("first"),
      dispatcher: {
        async dispatch(request) {
          return { status: "succeeded", output: request.input ?? {} };
        },
      },
    });
    const definition = firstEngine.registerWorkflow({ workflowId: "durable", workflow });
    firstEngine.registerTrigger({
      id: "durable-cron",
      type: "cron",
      workflowId: "durable",
      cron: "* * * * *",
    });
    const firstRuns = await firstEngine.tick(new Date("2026-09-24T01:05:30.000Z"));
    assert.equal(firstRuns.length, 1);
    assert.equal(firstRuns[0]?.status, "succeeded");

    const beforeReregister = readFileSync(filePath, "utf8");
    const reopenedStore = createFileWorkflowEngineStore(filePath);
    const reopenedEngine = createWorkflowEngine({
      store: reopenedStore,
      createId: deterministicIds("reopened"),
      dispatcher: {
        async dispatch(request) {
          return { status: "succeeded", output: request.input ?? {} };
        },
      },
    });
    const duplicate = reopenedEngine.registerWorkflow({
      workflowId: "durable",
      workflow: structuredClone(workflow),
    });

    assert.equal(duplicate.version, definition.version);
    assert.equal(duplicate.digest, definition.digest);
    assert.equal(readFileSync(filePath, "utf8"), beforeReregister);
    assert.equal(reopenedEngine.listTriggers().length, 1);
    assert.equal(reopenedEngine.listRuns().length, 1);
    assert.deepEqual(await reopenedEngine.tick(new Date("2026-09-24T01:05:50.000Z")), []);

    const nextMinute = await reopenedEngine.tick(new Date("2026-09-24T01:06:10.000Z"));
    assert.equal(nextMinute.length, 1);
    assert.notEqual(nextMinute[0]?.idempotencyKey, firstRuns[0]?.idempotencyKey);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("file store rejects conflicting definition versions and duplicate run idempotency keys", () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-conflicts-"));
  const filePath = join(directory, "state.json");

  try {
    const store = createFileWorkflowEngineStore(filePath);
    const first: WorkflowDefinition = {
      workflowId: "demo",
      version: 1,
      digest: digestExecutableWorkflow(workflow),
      workflow,
      createdAt: "2026-09-24T01:00:00.000Z",
    };
    store.saveDefinition(first);

    assert.throws(
      () =>
        store.saveDefinition({
          ...first,
          digest: digestExecutableWorkflow(changedWorkflow()),
          workflow: changedWorkflow(),
        }),
      WorkflowDefinitionVersionConflictError,
    );

    const run: WorkflowRunRecord = {
      id: "run-1",
      workflowId: "demo",
      workflowVersion: 1,
      workflowDigest: first.digest,
      idempotencyKey: "evaluation:1",
      status: "queued",
      dispatchAttempts: 0,
      input: {},
      context: {},
      createdAt: "2026-09-24T01:00:00.000Z",
    };
    store.saveRun(run);

    assert.throws(
      () => store.saveRun({ ...run, id: "run-2" }),
      WorkflowRunIdempotencyConflictError,
    );
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("file store rejects terminal run-state regressions", () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-transitions-"));
  const filePath = join(directory, "state.json");

  try {
    const store = createFileWorkflowEngineStore(filePath);
    const queued: WorkflowRunRecord = {
      id: "run-1",
      workflowId: "demo",
      workflowVersion: 1,
      workflowDigest: "digest:1",
      idempotencyKey: "run:1",
      status: "queued",
      dispatchAttempts: 0,
      input: {},
      context: {},
      createdAt: "2026-09-24T01:00:00.000Z",
    };
    const running: WorkflowRunRecord = {
      ...queued,
      status: "running",
      dispatchAttempts: 1,
      startedAt: "2026-09-24T01:00:01.000Z",
    };
    const succeeded: WorkflowRunRecord = {
      ...running,
      status: "succeeded",
      output: { ok: true },
      finishedAt: "2026-09-24T01:00:02.000Z",
    };

    store.saveRun(queued);
    store.saveRun(running);
    store.saveRun(succeeded);

    assert.throws(
      () => store.saveRun({ ...succeeded, status: "running" }),
      InvalidWorkflowRunTransitionError,
    );
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("engine retries version reservation after an atomic store conflict", () => {
  const underlying = createInMemoryWorkflowEngineStore();
  let injectConflict = true;
  const conflictStore: WorkflowEngineStore = {
    ...underlying,
    saveDefinition(definition) {
      if (injectConflict) {
        injectConflict = false;
        const occupiedWorkflow = changedWorkflow();
        underlying.saveDefinition({
          ...definition,
          digest: digestExecutableWorkflow(occupiedWorkflow),
          workflow: occupiedWorkflow,
        });
        throw new WorkflowDefinitionVersionConflictError(definition.workflowId, definition.version);
      }
      return underlying.saveDefinition(definition);
    },
  };

  const engine = createWorkflowEngine({
    store: conflictStore,
    dispatcher: {
      async dispatch() {
        return { status: "succeeded", output: {} };
      },
    },
  });
  const registered = engine.registerWorkflow({ workflowId: "contended", workflow });

  assert.equal(registered.version, 2);
  assert.equal(engine.listWorkflowVersions("contended").length, 2);
});

test("restart marks a previously running dispatch as ambiguous instead of replaying it", async () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-ambiguous-"));
  const filePath = join(directory, "state.json");

  try {
    const store = createFileWorkflowEngineStore(filePath);
    const definition = store.saveDefinition({
      workflowId: "demo",
      version: 1,
      digest: digestExecutableWorkflow(workflow),
      workflow,
      createdAt: "2026-09-24T01:00:00.000Z",
    });
    const queued: WorkflowRunRecord = {
      id: "run-interrupted",
      workflowId: "demo",
      workflowVersion: 1,
      workflowDigest: definition.digest,
      idempotencyKey: "run:interrupted",
      status: "queued",
      dispatchAttempts: 0,
      input: { sourceId: "source-1" },
      context: {},
      createdAt: "2026-09-24T01:00:00.000Z",
    };
    store.saveRun(queued);
    store.saveRun({
      ...queued,
      status: "running",
      dispatchAttempts: 1,
      startedAt: "2026-09-24T01:00:01.000Z",
    });

    let redispatches = 0;
    const restarted = createWorkflowEngine({
      store: createFileWorkflowEngineStore(filePath),
      dispatcher: {
        async dispatch() {
          redispatches += 1;
          return { status: "succeeded", output: {} };
        },
      },
    });
    const recovery = await restarted.recoverRuns();

    assert.equal(redispatches, 0);
    assert.equal(recovery.recovered.length, 0);
    assert.equal(recovery.ambiguous.length, 1);
    assert.equal(recovery.ambiguous[0]?.status, "running");
    assert.equal(
      restarted.getRun("run-interrupted")?.status,
      "running",
      "recovery must not mutate a possibly-active dispatch owned by another engine",
    );

    const secondRecovery = await restarted.recoverRuns();
    assert.equal(secondRecovery.recovered.length, 0);
    assert.equal(secondRecovery.ambiguous.length, 1);
    assert.equal(redispatches, 0);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("retryable dispatch interruption survives a durable store reopen", async () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-retryable-"));
  const filePath = join(directory, "state.json");

  try {
    const first = createWorkflowEngine({
      store: createFileWorkflowEngineStore(filePath),
      createId: deterministicIds("durable-retry"),
      dispatcher: {
        async dispatch() {
          throw new WorkflowDispatchError("queue unavailable", "not-dispatched");
        },
      },
    });
    const definition = first.registerWorkflow({ workflowId: "evaluation", workflow });
    const interrupted = await first.startRun({
      workflowId: "evaluation",
      idempotencyKey: "evaluation:durable",
      input: { sourceId: "source-1" },
    });

    assert.equal(interrupted.status, "interrupted");
    assert.equal(interrupted.recoveryDisposition, "retryable");
    assert.equal(interrupted.workflowDigest, definition.digest);

    const deliveries: Array<{ runId: string; idempotencyKey: string }> = [];
    const restarted = createWorkflowEngine({
      store: createFileWorkflowEngineStore(filePath),
      dispatcher: {
        async dispatch(request) {
          deliveries.push({
            runId: request.runId,
            idempotencyKey: request.idempotencyKey,
          });
          return { status: "succeeded", output: { ok: true } };
        },
      },
    });

    const recovery = await restarted.recoverRuns();
    assert.equal(recovery.ambiguous.length, 0);
    assert.equal(recovery.recovered.length, 1);
    assert.equal(recovery.recovered[0]?.id, interrupted.id);
    assert.equal(recovery.recovered[0]?.workflowDigest, definition.digest);
    assert.equal(recovery.recovered[0]?.dispatchAttempts, 2);
    assert.deepEqual(deliveries, [
      {
        runId: interrupted.id,
        idempotencyKey: interrupted.idempotencyKey,
      },
    ]);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("schedule occurrence claim and queued run persist as one durable transaction", () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-schedule-transaction-"));
  const filePath = join(directory, "state.json");

  try {
    const store = createFileWorkflowEngineStore(filePath);
    const claim = {
      triggerId: "cron-trigger",
      scheduledAt: "2026-09-24T02:00:00.000Z",
      idempotencyKey: "schedule:atomic",
    };
    const run: WorkflowRunRecord = {
      id: "scheduled-run",
      workflowId: "demo",
      workflowVersion: 1,
      workflowDigest: "digest:1",
      triggerId: claim.triggerId,
      idempotencyKey: claim.idempotencyKey,
      status: "queued",
      dispatchAttempts: 0,
      input: { scheduledAt: claim.scheduledAt },
      context: {},
      createdAt: "2026-09-24T02:00:00.000Z",
    };

    assert.equal(store.claimScheduleRun(claim, run), true);

    const reopened = createFileWorkflowEngineStore(filePath);
    assert.equal(reopened.claimScheduleRun(claim, run), false);
    assert.deepEqual(reopened.getRun(run.id), run);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("file store reclaims a lock whose recorded owner process no longer exists", () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-stale-lock-"));
  const filePath = join(directory, "state.json");
  const lockPath = `${filePath}.lock`;

  try {
    writeFileSync(
      lockPath,
      JSON.stringify({ pid: 999_999, acquiredAt: "2026-09-24T00:00:00.000Z" }),
      "utf8",
    );
    const store = createFileWorkflowEngineStore(filePath);

    const definition = store.saveDefinition({
      workflowId: "demo",
      version: 1,
      digest: digestExecutableWorkflow(workflow),
      workflow,
      createdAt: "2026-09-24T02:00:00.000Z",
    });

    assert.equal(definition.version, 1);
    assert.equal(existsSync(lockPath), false);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("file store publishes lock ownership atomically and ignores crashed owner drafts", () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-lock-owner-"));
  const filePath = join(directory, "state.json");
  const lockPath = `${filePath}.lock`;

  try {
    // A publisher killed before linking its owner record leaves only a private draft behind.
    writeFileSync(`${lockPath}.999999.1.owner`, "", "utf8");
    const store = createFileWorkflowEngineStore(filePath);

    store.saveDefinition({
      workflowId: "demo",
      version: 1,
      digest: digestExecutableWorkflow(workflow),
      workflow,
      createdAt: "2026-09-24T02:00:00.000Z",
    });
    store.saveDefinition({
      workflowId: "demo",
      version: 2,
      digest: digestExecutableWorkflow(changedWorkflow()),
      workflow: changedWorkflow(),
      createdAt: "2026-09-24T02:01:00.000Z",
    });

    assert.equal(existsSync(lockPath), false);
    assert.deepEqual(
      readdirSync(directory).filter(
        (entry) => entry.endsWith(".owner") && !entry.includes("999999"),
      ),
      [],
      "successful lock publication must not leave owner drafts behind",
    );
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("file store reclaims a stale lock only through its per-instance reclaim marker", () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-reclaim-marker-"));
  const filePath = join(directory, "state.json");
  const lockPath = `${filePath}.lock`;

  try {
    const staleOwner = `${JSON.stringify({
      pid: 999_999,
      acquiredAt: "2026-09-24T00:00:00.000Z",
      token: "stale-instance",
    })}\n`;
    writeFileSync(lockPath, staleOwner, "utf8");
    // A reclaimer that died inside its critical section left the marker for this instance.
    const instance = createHash("sha256").update(staleOwner).digest("hex").slice(0, 32);
    const markerPath = `${lockPath}.reclaim-${instance}`;
    writeFileSync(markerPath, JSON.stringify({ pid: 999_998 }), "utf8");
    const abandonedAt = new Date(Date.now() - 60_000);
    utimesSync(markerPath, abandonedAt, abandonedAt);

    const store = createFileWorkflowEngineStore(filePath);
    const definition = store.saveDefinition({
      workflowId: "demo",
      version: 1,
      digest: digestExecutableWorkflow(workflow),
      workflow,
      createdAt: "2026-09-24T02:00:00.000Z",
    });

    assert.equal(definition.version, 1);
    assert.equal(existsSync(lockPath), false);
    assert.deepEqual(
      readdirSync(directory).filter((entry) => entry.includes(".reclaim-")),
      [],
    );
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test(
  "file store reclaims a lock whose pid was reused by a different process incarnation",
  {
    skip: !existsSync("/proc/self/stat"),
  },
  () => {
    const directory = mkdtempSync(join(tmpdir(), "workflow-engine-pid-reuse-"));
    const filePath = join(directory, "state.json");
    const lockPath = `${filePath}.lock`;

    try {
      // The recorded pid is alive (this process), but its start time belongs to an earlier process.
      writeFileSync(
        lockPath,
        JSON.stringify({
          pid: process.pid,
          startTime: "1",
          acquiredAt: "2026-09-24T00:00:00.000Z",
          token: "previous-incarnation",
        }),
        "utf8",
      );
      const store = createFileWorkflowEngineStore(filePath);

      const definition = store.saveDefinition({
        workflowId: "demo",
        version: 1,
        digest: digestExecutableWorkflow(workflow),
        workflow,
        createdAt: "2026-09-24T02:00:00.000Z",
      });

      assert.equal(definition.version, 1);
      assert.equal(existsSync(lockPath), false);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  },
);

function queuedRun(id: string, createdAt: string): WorkflowRunRecord {
  return {
    id,
    workflowId: "demo",
    workflowVersion: 1,
    workflowDigest: "digest:1",
    idempotencyKey: `manual:${id}`,
    status: "queued",
    dispatchAttempts: 0,
    input: {},
    context: {},
    createdAt,
  };
}

function fileContents(directory: string): Map<string, string> {
  return new Map(
    readdirSync(directory).map((name) => [name, readFileSync(join(directory, name), "utf8")]),
  );
}

test("file store keeps each run in its own file and leaves the others untouched", () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-run-files-"));
  const filePath = join(directory, "state.json");
  const runsDirectory = join(`${filePath}.records`, "runs");

  try {
    const store = createFileWorkflowEngineStore(filePath);
    const first = queuedRun("first", "2026-09-24T02:00:00.000Z");
    // The id is not a usable file name; the store must not depend on what ids contain.
    const second = queuedRun("../second run", "2026-09-24T02:01:00.000Z");

    store.saveRun(second);
    const afterOneRun = fileContents(runsDirectory);
    assert.equal(afterOneRun.size, 1);

    store.saveRun(first);
    const running = store.claimRunForDispatch(first.id, "2026-09-24T02:00:01.000Z");
    assert.ok(running);

    const afterTwoRuns = fileContents(runsDirectory);
    assert.equal(afterTwoRuns.size, 2);
    for (const [name, contents] of afterOneRun) {
      assert.equal(afterTwoRuns.get(name), contents, "saving a run must not rewrite another run");
    }
    assert.equal(existsSync(filePath), false, "runs are not part of the state file");

    const reopened = createFileWorkflowEngineStore(filePath);
    assert.deepEqual(reopened.getRun(second.id), second);
    assert.deepEqual(reopened.getRun(first.id), running);
    assert.deepEqual(reopened.getRunByIdempotencyKey(second.idempotencyKey), second);
    assert.deepEqual(reopened.listRuns(), [running, second]);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("file store ignores the temporary files of a writer that died before its rename", () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-leftover-temporary-"));
  const filePath = join(directory, "state.json");
  const runsDirectory = join(`${filePath}.records`, "runs");

  try {
    const store = createFileWorkflowEngineStore(filePath);
    const definition = store.saveDefinition({
      workflowId: "demo",
      version: 1,
      digest: digestExecutableWorkflow(workflow),
      workflow,
      createdAt: "2026-09-24T02:00:00.000Z",
    });
    const run = queuedRun("stored", "2026-09-24T02:00:00.000Z");
    store.saveRun(run);

    const [runFile] = readdirSync(runsDirectory);
    assert.ok(runFile);
    // A half-written replacement of the stored run, of a run that never got stored, and of the
    // state file.
    writeFileSync(join(runsDirectory, `${runFile}.999999.1.tmp`), '{\n  "id": "stored",\n  "sta');
    writeFileSync(join(runsDirectory, `${"0".repeat(64)}.json.999999.2.tmp`), "");
    writeFileSync(`${filePath}.999999.3.tmp`, '{ "schemaVersion": 2, "definitions": [');

    const reopened = createFileWorkflowEngineStore(filePath);
    assert.deepEqual(reopened.listRuns(), [run]);
    assert.deepEqual(reopened.getRun(run.id), run);
    assert.deepEqual(reopened.listDefinitions("demo"), [definition]);

    const running = reopened.claimRunForDispatch(run.id, "2026-09-24T02:00:01.000Z");
    assert.ok(running);
    assert.deepEqual(reopened.listRuns(), [running]);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("a schedule claim and run key whose run file was never written do not count", () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-interrupted-claim-"));
  const filePath = join(directory, "state.json");
  const runsDirectory = join(`${filePath}.records`, "runs");

  try {
    const store = createFileWorkflowEngineStore(filePath);
    const claim = {
      triggerId: "cron-trigger",
      scheduledAt: "2026-09-24T02:00:00.000Z",
      idempotencyKey: "schedule:interrupted",
    };
    const run: WorkflowRunRecord = {
      ...queuedRun("lost", claim.scheduledAt),
      triggerId: claim.triggerId,
      idempotencyKey: claim.idempotencyKey,
    };
    assert.equal(store.claimScheduleRun(claim, run), true);

    // The run file is written last, so a writer that died just before it left exactly this.
    const [runFile] = readdirSync(runsDirectory);
    assert.ok(runFile);
    rmSync(join(runsDirectory, runFile));

    const reopened = createFileWorkflowEngineStore(filePath);
    assert.equal(reopened.getRun(run.id), undefined);
    assert.equal(reopened.getRunByIdempotencyKey(claim.idempotencyKey), undefined);
    assert.deepEqual(reopened.listRuns(), []);

    const retried = { ...run, id: "retried" };
    assert.equal(reopened.claimScheduleRun(claim, retried), true);
    assert.equal(reopened.claimScheduleRun(claim, { ...run, id: "duplicate" }), false);
    assert.deepEqual(reopened.getRunByIdempotencyKey(claim.idempotencyKey), retried);
    assert.deepEqual(reopened.listRuns(), [retried]);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("file store names the run file that is not valid JSON", () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-invalid-run-"));
  const filePath = join(directory, "state.json");
  const runsDirectory = join(`${filePath}.records`, "runs");

  try {
    const store = createFileWorkflowEngineStore(filePath);
    const damaged = queuedRun("damaged", "2026-09-24T02:00:00.000Z");
    store.saveRun(damaged);
    const [damagedFile] = readdirSync(runsDirectory);
    assert.ok(damagedFile);
    const damagedPath = join(runsDirectory, damagedFile);
    const intact = queuedRun("intact", "2026-09-24T02:01:00.000Z");
    store.saveRun(intact);
    writeFileSync(damagedPath, '{ "id": "damaged", ', "utf8");

    const namesTheFile = (error: unknown) =>
      error instanceof Error &&
      error.message.includes(damagedPath) &&
      error.message.includes("is not valid JSON");
    assert.throws(() => store.getRun(damaged.id), namesTheFile);
    assert.throws(() => store.getRunByIdempotencyKey(damaged.idempotencyKey), namesTheFile);
    assert.throws(() => store.listRuns(), namesTheFile);
    assert.throws(() => store.saveRun({ ...damaged, status: "cancelled" }), namesTheFile);
    assert.equal(existsSync(`${filePath}.lock`), false, "a failed save must release the lock");

    // The other runs do not depend on the damaged file.
    assert.deepEqual(store.getRun(intact.id), intact);
    assert.ok(store.claimRunForDispatch(intact.id, "2026-09-24T02:01:01.000Z"));
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("file store refuses a state file written in the single-file layout", () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-old-layout-"));
  const filePath = join(directory, "state.json");

  try {
    writeFileSync(
      filePath,
      JSON.stringify({
        schemaVersion: 1,
        definitions: [],
        triggers: [],
        scheduleClaims: [],
        runs: [],
      }),
      "utf8",
    );
    const store = createFileWorkflowEngineStore(filePath);

    const unsupported = (error: unknown) =>
      error instanceof Error &&
      error.message.includes(filePath) &&
      error.message.includes("unsupported or malformed schema");
    assert.throws(() => store.listTriggers(), unsupported);
    assert.throws(
      () => store.saveTrigger({ id: "trigger", type: "manual", workflowId: "demo", enabled: true }),
      unsupported,
    );
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});
