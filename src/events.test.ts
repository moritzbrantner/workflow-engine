import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  createFileWorkflowEngineStore,
  createInMemoryWorkflowEngineStore,
  createWorkflowEngine,
  eventFilterPattern,
  WorkflowValueNotJsonSafeError,
  type ExecutableWorkflow,
  type WorkflowEngineStore,
  type WorkflowRunDispatchRequest,
  type WorkflowRunDispatchResult,
} from "./index";

const workflow: ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled",
  version: 1,
  nodes: [{ id: "job", kind: "custom.import" }],
  edges: [],
  order: ["job"],
};

function createEngine(store: WorkflowEngineStore, idPrefix = "id") {
  const requests: WorkflowRunDispatchRequest[] = [];
  let nextId = 1;
  const engine = createWorkflowEngine({
    store,
    now: () => new Date("2026-12-13T09:00:00.000Z"),
    createId: () => `${idPrefix}-${nextId++}`,
    dispatcher: {
      async dispatch(request): Promise<WorkflowRunDispatchResult> {
        requests.push(structuredClone(request));
        return { status: "succeeded", output: null };
      },
    },
  });
  engine.registerWorkflow({ workflowId: "ingest", workflow });
  return { engine, requests };
}

/** The deterministic local fixture: one trigger of each event kind (Workflow Editor shapes). */
function registerEventTriggers(engine: ReturnType<typeof createEngine>["engine"]) {
  engine.registerTrigger({
    id: "arrivals",
    type: "event",
    workflowId: "ingest",
    source: "file",
    event: "created",
    filter: "incoming/**/*.csv",
    input: { currency: "EUR", payload: "frozen value loses to the event payload" },
  });
  engine.registerTrigger({
    id: "main-push",
    type: "event",
    workflowId: "ingest",
    source: "repository",
    event: "push",
    filter: "refs/heads/main",
    input: { environment: "staging" },
  });
  engine.registerTrigger({
    id: "paused",
    type: "event",
    workflowId: "ingest",
    source: "file",
    event: "created",
    enabled: false,
  });
}

const fileArrival = {
  source: "file",
  event: "created",
  occurrenceId: "incoming/2026/sales.csv@1765616400000",
  subject: "incoming/2026/sales.csv",
  payload: { path: "incoming/2026/sales.csv", size: 1024 },
};

const repositoryPush = {
  source: "repository",
  event: "push",
  occurrenceId: "delivery-7f3a",
  subject: "refs/heads/main",
  payload: { repository: "acme/reports", ref: "refs/heads/main", after: "c0ffee" },
};

function withStores(
  name: string,
  body: (createStore: () => WorkflowEngineStore) => Promise<void>,
): void {
  test(`memory store: ${name}`, async () => {
    const store = createInMemoryWorkflowEngineStore();
    await body(() => store);
  });
  test(`file store: ${name}`, async () => {
    const directory = mkdtempSync(join(tmpdir(), "workflow-engine-events-"));
    try {
      const statePath = join(directory, "state.json");
      await body(() => createFileWorkflowEngineStore(statePath));
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
}

withStores("each event kind dispatches one run with the event payload", async (createStore) => {
  const { engine, requests } = createEngine(createStore());
  registerEventTriggers(engine);

  const [fileRun, ...moreFileRuns] = await engine.handleEvent(fileArrival);
  assert.equal(moreFileRuns.length, 0, "the disabled file trigger never fires");
  assert.equal(fileRun?.status, "succeeded");
  assert.equal(fileRun?.triggerId, "arrivals");
  assert.deepEqual(fileRun?.input, {
    currency: "EUR",
    event: {
      source: "file",
      event: "created",
      occurrenceId: fileArrival.occurrenceId,
      subject: fileArrival.subject,
    },
    payload: fileArrival.payload,
  });

  const [pushRun, ...morePushRuns] = await engine.handleEvent(repositoryPush);
  assert.equal(morePushRuns.length, 0);
  assert.equal(pushRun?.triggerId, "main-push");
  assert.deepEqual(pushRun?.input, {
    environment: "staging",
    event: {
      source: "repository",
      event: "push",
      occurrenceId: repositoryPush.occurrenceId,
      subject: repositoryPush.subject,
    },
    payload: repositoryPush.payload,
  });

  assert.deepEqual(
    requests.map((request) => request.input),
    [fileRun?.input, pushRun?.input],
    "the dispatcher received exactly the stored run input",
  );
  assert.notEqual(fileRun?.idempotencyKey, pushRun?.idempotencyKey);
});

withStores("a duplicate observation never dispatches twice", async (createStore) => {
  const first = createEngine(createStore(), "first");
  registerEventTriggers(first.engine);

  // Concurrent duplicate deliveries, then a later redelivery with a different payload.
  const [once, twice] = await Promise.all([
    first.engine.handleEvent(fileArrival),
    first.engine.handleEvent(fileArrival),
  ]);
  assert.equal(once.length + twice.length, 1);
  assert.deepEqual(
    await first.engine.handleEvent({ ...fileArrival, payload: { path: "changed" } }),
    [],
  );

  // Another engine sharing the store (or a restart with the file store) sees the claim too.
  const second = createEngine(createStore(), "second");
  assert.deepEqual(await second.engine.handleEvent(fileArrival), []);
  assert.equal(first.requests.length + second.requests.length, 1);

  // A new occurrence id of the same file is a new arrival.
  const next = await second.engine.handleEvent({
    ...fileArrival,
    occurrenceId: "incoming/2026/sales.csv@1765620000000",
  });
  assert.equal(next.length, 1);
  assert.equal(second.engine.listRuns().filter((run) => run.triggerId === "arrivals").length, 2);
});

withStores(
  "a disabled trigger never fires and non-matching events are ignored",
  async (createStore) => {
    const { engine, requests } = createEngine(createStore());
    engine.registerTrigger({
      id: "paused",
      type: "event",
      workflowId: "ingest",
      source: "repository",
      event: "push",
      enabled: false,
    });
    engine.registerTrigger({
      id: "csv",
      type: "event",
      workflowId: "ingest",
      source: "file",
      event: "created",
      filter: "incoming/*.csv",
    });

    assert.deepEqual(await engine.handleEvent(repositoryPush), [], "disabled");
    assert.deepEqual(
      await engine.handleEvent({ ...fileArrival, subject: "incoming/2026/sales.csv" }),
      [],
      "* stays within one path segment",
    );
    assert.deepEqual(
      await engine.handleEvent({ ...fileArrival, subject: "incoming/sales.txt" }),
      [],
      "filter mismatch",
    );
    assert.deepEqual(
      await engine.handleEvent({ ...fileArrival, event: "deleted", subject: "incoming/a.csv" }),
      [],
      "other event name",
    );
    assert.deepEqual(
      await engine.handleEvent({ ...fileArrival, source: "storage", subject: "incoming/a.csv" }),
      [],
      "other source",
    );
    const { subject: _subject, ...withoutSubject } = fileArrival;
    assert.deepEqual(await engine.handleEvent(withoutSubject), [], "a filter needs a subject");
    assert.equal(requests.length, 0);
    assert.equal(engine.listRuns().length, 0);

    // Re-enabling only affects later occurrences; the trigger then fires.
    engine.registerTrigger({
      id: "paused",
      type: "event",
      workflowId: "ingest",
      source: "repository",
      event: "push",
    });
    assert.equal((await engine.handleEvent(repositoryPush)).length, 1);
  },
);

test("event trigger registration is validated", () => {
  const { engine } = createEngine(createInMemoryWorkflowEngineStore());
  const base = { type: "event" as const, workflowId: "ingest", source: "file", event: "created" };
  assert.throws(() => engine.registerTrigger({ ...base, source: "" }), /Event source/);
  assert.throws(() => engine.registerTrigger({ ...base, source: "1file" }), /Event source/);
  assert.throws(() => engine.registerTrigger({ ...base, event: "on create" }), /Event name/);
  assert.throws(() => engine.registerTrigger({ ...base, filter: "" }), /filters/);
  assert.throws(
    () => engine.registerTrigger({ ...base, workflowId: "missing" }),
    /no registered definition/,
  );
  assert.deepEqual(engine.listTriggers(), []);

  const saved = engine.registerTrigger({ ...base, id: "any-file" });
  assert.deepEqual(saved, {
    id: "any-file",
    workflowId: "ingest",
    enabled: true,
    type: "event",
    source: "file",
    event: "created",
  });
});

test("observed events must carry ids and JSON-safe payloads", async () => {
  const { engine } = createEngine(createInMemoryWorkflowEngineStore());
  engine.registerTrigger({
    id: "any-file",
    type: "event",
    workflowId: "ingest",
    source: "file",
    event: "created",
  });
  await assert.rejects(engine.handleEvent({ ...fileArrival, occurrenceId: "" }), /occurrenceId/);
  await assert.rejects(engine.handleEvent({ ...fileArrival, subject: "" }), /subject/);
  await assert.rejects(
    engine.handleEvent({ ...fileArrival, payload: { size: Number.NaN } }),
    WorkflowValueNotJsonSafeError,
  );
  assert.equal(engine.listRuns().length, 0);
});

test("event filter globs", () => {
  const cases: Array<[string, string, boolean]> = [
    ["incoming/*.csv", "incoming/a.csv", true],
    ["incoming/*.csv", "incoming/x/a.csv", false],
    ["incoming/**/*.csv", "incoming/a.csv", true],
    ["incoming/**/*.csv", "incoming/x/y/a.csv", true],
    ["incoming/**", "incoming/x/y", true],
    ["report-?.pdf", "report-1.pdf", true],
    ["report-?.pdf", "report-12.pdf", false],
    ["refs/heads/main", "refs/heads/main", true],
    ["refs/heads/*", "refs/heads/feature/x", false],
    ["refs/tags/v1.*", "refs/tags/v1.2", true],
    ["refs/tags/v1.*", "refs/tags/v1x2", false],
    ["a+b(c)", "a+b(c)", true],
  ];
  for (const [filter, subject, expected] of cases) {
    assert.equal(eventFilterPattern(filter).test(subject), expected, `${filter} ~ ${subject}`);
  }
});
