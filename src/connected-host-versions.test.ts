import assert from "node:assert/strict";
import { afterEach, test } from "node:test";

import {
  createWorkflowEngine,
  createWorkflowEngineHost,
  type ExecutableWorkflow,
  type WorkflowEngineHostServer,
  type WorkflowRunDispatchRequest,
  type WorkflowRunDispatcher,
  type WorkflowScheduleTimers,
} from "./index";

const token = "local-demo-token";

const activated: ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled",
  version: 1,
  nodes: [{ id: "job", kind: "custom.export" }],
  edges: [],
  order: ["job"],
};

/** The open document after an edit: a different digest than the activated design. */
const edited: ExecutableWorkflow = {
  ...activated,
  nodes: [{ id: "job", kind: "custom.export", label: "Edited export" }],
};

/** A live schedule and webhook, as Workflow Editor's trigger deployment describes them. */
const deployment = {
  format: "workflow-editor.trigger-deployment",
  version: 1,
  triggers: [
    { trigger: { id: "nightly", type: "cron", cron: "* * * * *" }, input: { currency: "EUR" } },
    { trigger: { id: "sales", type: "webhook", path: "/hooks/sales" } },
  ],
};

const servers: WorkflowEngineHostServer[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.close()));
});

async function startHost() {
  let clock = new Date("2026-12-13T08:59:30.000Z");
  const now = () => new Date(clock);
  let nextId = 1;
  const requests: WorkflowRunDispatchRequest[] = [];
  const dispatcher: WorkflowRunDispatcher = {
    async dispatch(request) {
      requests.push(structuredClone(request));
      return { status: "succeeded", output: request.runId };
    },
  };
  const engine = createWorkflowEngine({ dispatcher, now, createId: () => `run-${nextId++}` });
  const timers: WorkflowScheduleTimers = { setInterval: () => 0, clearInterval: () => {} };
  const host = createWorkflowEngineHost({ engine, token, now, timers });
  const server = await host.listen();
  servers.push(server);
  const call = async (method: string, path: string, body?: unknown, auth = token) => {
    const response = await fetch(`${server.url}${path}`, {
      method,
      headers: {
        ...(auth ? { authorization: `Bearer ${auth}` } : {}),
        ...(body === undefined ? {} : { "content-type": "application/json" }),
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    return { status: response.status, body: (await response.json()) as Record<string, any> };
  };
  /** Waits until every run's dispatch has settled. */
  const settled = async () => {
    for (let attempt = 0; attempt < 100; attempt += 1) {
      const busy = engine
        .listRuns()
        .some((run) => run.status === "queued" || run.status === "running");
      if (!busy) return;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    throw new Error("Runs did not settle.");
  };
  return {
    host,
    engine,
    requests,
    call,
    settled,
    setClock: (iso: string) => {
      clock = new Date(iso);
    },
    register: (body: unknown, auth = token) =>
      call("POST", "/v1/workflows/sales-report/versions", body, auth),
  };
}

test("registering an edited design creates a version without touching live triggers", async () => {
  const { host, engine, requests, call, settled, setClock, register } = await startHost();
  const activation = await call("PUT", "/v1/workflows/sales-report/activation", {
    workflow: activated,
    deployment,
  });
  assert.equal(activation.body.workflowVersion, 1);
  const triggersBefore = engine.listTriggers();
  const inspectBefore = await call("GET", "/v1/workflows/sales-report/triggers");

  const registered = await register({ workflow: edited });
  assert.equal(registered.status, 201);
  assert.deepEqual(registered.body, {
    workflowId: "sales-report",
    workflowVersion: 2,
    workflowDigest: engine.listWorkflowVersions("sales-report")[1]?.digest,
    created: true,
  });

  // Trigger registrations, enabled state, pinned versions and the activation are unchanged.
  assert.deepEqual(engine.listTriggers(), triggersBefore);
  assert.deepEqual(await call("GET", "/v1/workflows/sales-report/triggers"), inspectBefore);

  // The schedule and the webhook still fire on the activated version.
  setClock("2026-12-13T09:00:05.000Z");
  await host.ticker.observe();
  assert.equal((await call("POST", "/v1/webhooks/hooks/sales", {})).status, 202);
  await settled();
  assert.deepEqual(
    engine.listRuns().map((run) => [run.triggerId, run.workflowVersion]),
    [
      ["sales-report:nightly", 1],
      ["sales-report:sales", 1],
    ],
  );
  assert.deepEqual(
    requests.map((request) => request.workflow),
    [activated, activated],
  );

  // A manual run pinned to the registered version runs the edited design.
  const run = await call("POST", "/v1/workflows/sales-report/runs", {
    input: { currency: "USD" },
    mode: "simulated",
    workflowVersion: registered.body.workflowVersion,
  });
  assert.equal(run.status, 202);
  assert.equal(run.body.workflowVersion, 2);
  await settled();
  assert.deepEqual(requests.at(-1)?.workflow, edited);
  assert.equal(engine.getRun(run.body.runId)?.status, "succeeded");

  // Without a pin, a manual run still uses the activated version.
  const unpinned = await call("POST", "/v1/workflows/sales-report/runs", {});
  assert.equal(unpinned.body.workflowVersion, 1);
  await settled();
});

test("re-registering the same digest is idempotent", async () => {
  const { engine, register } = await startHost();
  const first = await register({ workflow: activated });
  assert.equal(first.status, 201);
  assert.equal(first.body.workflowVersion, 1);
  assert.equal(first.body.created, true);

  const again = await register({ workflow: structuredClone(activated) });
  assert.equal(again.status, 200);
  assert.deepEqual(again.body, { ...first.body, created: false });

  const second = await register({ workflow: edited });
  assert.equal(second.body.workflowVersion, 2);
  const firstAgain = await register({ workflow: activated });
  assert.deepEqual(firstAgain.body, { ...first.body, created: false });
  assert.deepEqual(
    engine.listWorkflowVersions("sales-report").map((definition) => definition.version),
    [1, 2],
  );
  assert.deepEqual(engine.listTriggers(), []);
});

test("activation keeps working after a registered version and pins its own version", async () => {
  const { engine, call, register } = await startHost();
  await register({ workflow: edited });
  const activation = await call("PUT", "/v1/workflows/sales-report/activation", {
    workflow: activated,
    deployment,
  });
  assert.equal(activation.status, 200);
  assert.equal(activation.body.workflowVersion, 2);
  assert.deepEqual(
    engine.listTriggers().map((trigger) => [trigger.id, trigger.workflowVersion, trigger.enabled]),
    [
      ["sales-report:nightly", 2, true],
      ["sales-report:sales", 2, true],
    ],
  );
  // Activating the registered edited design reuses its version.
  const reactivated = await call("PUT", "/v1/workflows/sales-report/activation", {
    workflow: edited,
    deployment,
  });
  assert.equal(reactivated.body.workflowVersion, 1);
});

test("registering a version needs the bearer token and a well-formed workflow", async () => {
  const { engine, register, call } = await startHost();
  const unauthorized = await register({ workflow: activated }, "wrong");
  assert.equal(unauthorized.status, 401);
  assert.equal((await register({ workflow: activated }, "")).status, 401);

  assert.equal((await register({})).status, 400);
  assert.equal((await register({ workflow: "not a workflow" })).status, 400);
  assert.equal((await register([activated])).status, 400);
  const invalid = await register({ workflow: { ...activated, order: ["missing"] } });
  assert.equal(invalid.status, 400);
  assert.ok(Array.isArray(invalid.body.diagnostics));
  assert.equal(
    (await call("POST", "/v1/workflows/-bad/versions", { workflow: activated })).status,
    400,
  );
  assert.equal((await call("GET", "/v1/workflows/sales-report/versions")).status, 405);

  assert.deepEqual(engine.listWorkflowVersions("sales-report"), []);
});
