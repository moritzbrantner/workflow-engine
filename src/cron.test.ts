import assert from "node:assert/strict";
import test from "node:test";

import {
  createInMemoryWorkflowEngineStore,
  createWorkflowEngine,
  matchesCron,
  type ExecutableWorkflow,
} from "./index";

const workflow: ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled",
  version: 1,
  nodes: [{ id: "job", kind: "custom.job" }],
  edges: [],
  order: ["job"],
};

function createEngine() {
  const store = createInMemoryWorkflowEngineStore();
  const engine = createWorkflowEngine({
    store,
    dispatcher: { dispatch: async () => ({ status: "succeeded", output: null }) },
  });
  engine.registerWorkflow({ workflowId: "demo", workflow });
  return { engine, store };
}

test("registration rejects an invalid value in every cron field", () => {
  const { engine } = createEngine();
  // Minute 5 never matches a probe at minute 0, so each later field must be checked on its own.
  const invalid: Array<[string, RegExp]> = [
    ["60 * * * *", /minute/],
    ["5 99 * * *", /hour/],
    ["5 * 32 * *", /day/],
    ["5 * * 13 *", /month/],
    ["5 * * * 8", /weekday/],
    ["5 1/2/3 * * *", /hour/],
    ["5 * * x *", /month/],
    ["5 * * *", /five fields/],
  ];
  for (const [cron, message] of invalid) {
    assert.throws(
      () => engine.registerTrigger({ type: "cron", workflowId: "demo", cron }),
      message,
      cron,
    );
  }
  assert.deepEqual(engine.listTriggers(), []);
});

test("valid schedules keep their meaning", () => {
  const sunday = new Date("2026-08-30T08:05:00.000Z");
  for (const [cron, expected] of [
    ["5 8 * * *", true],
    ["5/5 6-9 * 8 *", true],
    ["5 8 1 * 0", true], // Both day fields restricted: either may match.
    ["5 8 1 * *", false],
    ["5 8 * * 1-5", false],
    ["5 8 * * 7", true],
  ] as const) {
    assert.equal(matchesCron(cron, sunday), expected, cron);
  }
});

test("a stored invalid schedule never stops the other triggers of a tick", async () => {
  const { engine, store } = createEngine();
  store.saveTrigger({
    id: "a-broken",
    type: "cron",
    workflowId: "demo",
    enabled: true,
    cron: "5 99 * * *",
  });
  engine.registerTrigger({ id: "b-valid", type: "cron", workflowId: "demo", cron: "* * * * *" });

  await assert.rejects(engine.tick(new Date("2026-08-30T08:05:00.000Z")), /hour cron value/);
  assert.deepEqual(
    engine.listRuns().map((run) => [run.triggerId, run.status]),
    [["b-valid", "succeeded"]],
  );
});
