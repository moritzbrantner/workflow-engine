import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  createFileWorkflowEngineStore,
  createInMemoryWorkflowEngineStore,
  createWorkflowEngine,
  WorkflowValueNotJsonSafeError,
  type ExecutableWorkflow,
  type WorkflowEngineStore,
  type WorkflowRunDispatchRequest,
} from "./index";

const workflow: ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled",
  version: 1,
  nodes: [{ id: "job", kind: "custom.export" }],
  edges: [],
  order: ["job"],
};

function createEngine(
  store: WorkflowEngineStore = createInMemoryWorkflowEngineStore(),
  idPrefix = "id",
) {
  const requests: WorkflowRunDispatchRequest[] = [];
  let nextId = 1;
  const engine = createWorkflowEngine({
    store,
    now: () => new Date("2026-12-13T08:59:30.000Z"),
    createId: () => `${idPrefix}-${nextId++}`,
    dispatcher: {
      async dispatch(request) {
        requests.push(structuredClone(request));
        return { status: "succeeded", output: null };
      },
    },
  });
  engine.registerWorkflow({ workflowId: "report", workflow });
  return { engine, requests };
}

test("a scheduled trigger's frozen inputs reach the run beside the scheduled time", async () => {
  const { engine, requests } = createEngine();
  engine.registerTrigger({
    id: "nightly",
    type: "cron",
    workflowId: "report",
    cron: "0 9 * * *",
    input: { currency: "EUR", limits: { rows: 10 } },
  });

  const [run] = await engine.tick(new Date("2026-12-13T09:00:12.000Z"));

  const expected = {
    currency: "EUR",
    limits: { rows: 10 },
    scheduledAt: "2026-12-13T09:00:00.000Z",
  };
  assert.deepEqual(requests[0]?.input, expected);
  assert.deepEqual(run?.input, expected);
  assert.deepEqual(engine.getRun(run!.id)?.input, expected);
});

test("re-registering a trigger with new inputs changes only later occurrences", async () => {
  const { engine, requests } = createEngine();
  const register = (currency: string) =>
    engine.registerTrigger({
      id: "nightly",
      type: "cron",
      workflowId: "report",
      cron: "* * * * *",
      input: { currency },
    });
  register("EUR");
  const [first] = await engine.tick(new Date("2026-12-13T09:00:05.000Z"));

  register("USD");
  const [second] = await engine.tick(new Date("2026-12-13T09:01:05.000Z"));

  assert.deepEqual(
    requests.map((request) => request.input),
    [
      { currency: "EUR", scheduledAt: "2026-12-13T09:00:00.000Z" },
      { currency: "USD", scheduledAt: "2026-12-13T09:01:00.000Z" },
    ],
  );
  assert.deepEqual(engine.getRun(first!.id)?.input, requests[0]?.input);
  assert.deepEqual(engine.getRun(second!.id)?.input, requests[1]?.input);
});

test("a webhook run receives the trigger's inputs and the request data", async () => {
  const { engine, requests } = createEngine();
  engine.registerTrigger({
    id: "sales",
    type: "webhook",
    workflowId: "report",
    path: "/hooks/sales",
    input: { currency: "EUR", body: "profile default" },
  });

  const [run] = await engine.handleWebhook({
    path: "/hooks/sales",
    body: { amount: 3 },
    headers: { "content-type": "application/json" },
    query: { region: "emea" },
  });

  // Request fields win over a same-named frozen input.
  const expected = {
    currency: "EUR",
    body: { amount: 3 },
    headers: { "content-type": "application/json" },
    query: { region: "emea" },
  };
  assert.deepEqual(requests[0]?.input, expected);
  assert.deepEqual(run?.input, expected);

  // Without a request body, the frozen value stays.
  const [bodiless] = await engine.handleWebhook({ path: "/hooks/sales" });
  assert.equal(bodiless?.input.body, "profile default");
});

test("a manual firing lays caller input over the trigger's inputs", async () => {
  const { engine, requests } = createEngine();
  engine.registerTrigger({
    id: "by-hand",
    type: "manual",
    workflowId: "report",
    input: { currency: "EUR", region: "emea" },
  });

  const run = await engine.fireTrigger("by-hand", { region: "apac" });

  assert.deepEqual(requests[0]?.input, { currency: "EUR", region: "apac" });
  assert.deepEqual(run.input, { currency: "EUR", region: "apac" });
});

test("trigger inputs must be JSON-safe plain objects and are copied on registration", () => {
  const { engine } = createEngine();
  assert.throws(
    () =>
      engine.registerTrigger({
        type: "manual",
        workflowId: "report",
        input: { at: Number.NaN },
      }),
    WorkflowValueNotJsonSafeError,
  );
  assert.throws(
    () =>
      engine.registerTrigger({
        type: "manual",
        workflowId: "report",
        input: ["EUR"] as unknown as Record<string, unknown>,
      }),
    /plain object/u,
  );

  const input = { currency: "EUR" };
  const trigger = engine.registerTrigger({
    id: "copy",
    type: "manual",
    workflowId: "report",
    input,
  });
  input.currency = "USD";
  assert.deepEqual(trigger.input, { currency: "EUR" });
  assert.deepEqual(engine.listTriggers().find((t) => t.id === "copy")?.input, {
    currency: "EUR",
  });
});

test("trigger inputs survive a file-store restart", async () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-trigger-inputs-"));
  try {
    const statePath = join(directory, "state.json");
    const first = createEngine(createFileWorkflowEngineStore(statePath));
    first.engine.registerTrigger({
      id: "nightly",
      type: "cron",
      workflowId: "report",
      cron: "* * * * *",
      input: { currency: "EUR", tags: ["a", "b"], nested: { flag: true, none: null } },
    });
    const [before] = await first.engine.tick(new Date("2026-12-13T09:00:05.000Z"));

    const restarted = createEngine(createFileWorkflowEngineStore(statePath), "restarted");
    assert.deepEqual(restarted.engine.listTriggers()[0]?.input, {
      currency: "EUR",
      tags: ["a", "b"],
      nested: { flag: true, none: null },
    });
    assert.deepEqual(restarted.engine.getRun(before!.id)?.input, first.requests[0]?.input);

    await restarted.engine.tick(new Date("2026-12-13T09:01:05.000Z"));
    assert.deepEqual(restarted.requests[0]?.input, {
      currency: "EUR",
      tags: ["a", "b"],
      nested: { flag: true, none: null },
      scheduledAt: "2026-12-13T09:01:00.000Z",
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});
