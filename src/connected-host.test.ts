import assert from "node:assert/strict";
import { afterEach, test } from "node:test";

import {
  createWorkflowEngine,
  createWorkflowEngineHost,
  type ConnectedHostActivation,
  type ExecutableWorkflow,
  type WorkflowEngineHostServer,
  type WorkflowRunDispatchRequest,
  type WorkflowRunDispatchResult,
  type WorkflowRunDispatcher,
  type WorkflowScheduleTimers,
} from "./index";

const token = "local-demo-token";

const workflow: ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled",
  version: 1,
  nodes: [{ id: "job", kind: "custom.export" }],
  edges: [],
  order: ["job"],
};

/**
 * What Workflow Editor's `createWorkflowEditorTriggerDeployment` produces for a document with a
 * scheduled export (bound to the "Daily" input profile), two webhooks (one disabled), a file
 * arrival event and a manual trigger.
 */
const deployment = {
  format: "workflow-editor.trigger-deployment",
  version: 1,
  triggers: [
    {
      trigger: { id: "nightly", type: "cron", cron: "* * * * *", inputProfileId: "daily" },
      input: { exportDate: "2026-12-12", currency: "EUR" },
      inputProfile: { id: "daily", name: "Daily" },
    },
    { trigger: { id: "sales", type: "webhook", path: "/hooks/sales" }, input: { currency: "EUR" } },
    {
      trigger: { id: "paused", type: "webhook", path: "/hooks/paused", enabled: false },
      input: { currency: "EUR" },
    },
    {
      trigger: {
        id: "arrivals",
        type: "event",
        source: "file",
        event: "created",
        filter: "incoming/*",
      },
      input: { currency: "EUR" },
    },
    { trigger: { id: "by-hand", type: "manual" }, input: { currency: "EUR" } },
  ],
};

/** A dispatcher whose runs stay unresolved until the test settles them. */
function deferredDispatcher() {
  const pending = new Map<string, (result: WorkflowRunDispatchResult) => void>();
  const requests: WorkflowRunDispatchRequest[] = [];
  const dispatcher: WorkflowRunDispatcher = {
    dispatch(request) {
      requests.push(structuredClone(request));
      return new Promise((resolve) => pending.set(request.runId, resolve));
    },
  };
  return {
    dispatcher,
    requests,
    activeRunIds: () => [...pending.keys()],
    settle(runId: string) {
      const resolve = pending.get(runId);
      assert.ok(resolve, `run ${runId} is not active`);
      pending.delete(runId);
      resolve({ status: "succeeded", output: runId });
    },
  };
}

/** Interval timers the test fires by hand. */
function manualTimers() {
  const callbacks = new Map<number, () => void>();
  let next = 1;
  const timers: WorkflowScheduleTimers = {
    setInterval(callback) {
      callbacks.set(next, callback);
      return next++;
    },
    clearInterval(handle) {
      callbacks.delete(handle as number);
    },
  };
  return { timers, fire: () => [...callbacks.values()].forEach((callback) => callback()) };
}

const servers: WorkflowEngineHostServer[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.close()));
});

async function startHost(startAt = "2026-12-13T08:59:30.000Z") {
  let clock = new Date(startAt);
  const now = () => new Date(clock);
  let nextId = 1;
  const runner = deferredDispatcher();
  const engine = createWorkflowEngine({
    dispatcher: runner.dispatcher,
    now,
    createId: () => `run-${nextId++}`,
  });
  const timers = manualTimers();
  const errors: unknown[] = [];
  const host = createWorkflowEngineHost({
    engine,
    token,
    now,
    timers: timers.timers,
    onError: (error) => errors.push(error),
  });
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
  return {
    host,
    engine,
    runner,
    timers,
    errors,
    call,
    setClock: (iso: string) => {
      clock = new Date(iso);
    },
    activate: (body: unknown = { workflow, deployment }) =>
      call("PUT", "/v1/workflows/sales-report/activation", body),
    inspect: async () =>
      (await call("GET", "/v1/workflows/sales-report/triggers")).body as ConnectedHostActivation,
  };
}

test("an editor deployment descriptor activates over HTTP and inspect reports it", async () => {
  const { activate, inspect, call, engine } = await startHost();

  assert.equal(
    (await call("GET", "/v1/workflows/sales-report/triggers", undefined, "")).status,
    401,
  );
  assert.equal(
    (await call("GET", "/v1/workflows/sales-report/triggers", undefined, "x")).status,
    401,
  );
  assert.deepEqual((await inspect()).triggers, [], "nothing is registered before activation");

  const activated = await activate();
  assert.equal(activated.status, 200);
  const expected = [
    { triggerId: "nightly", state: "active", runCount: 0 },
    { triggerId: "sales", state: "active", runCount: 0 },
    { triggerId: "paused", state: "inactive", runCount: 0 },
    { triggerId: "arrivals", state: "active", runCount: 0 },
    { triggerId: "by-hand", state: "active", runCount: 0 },
  ];
  assert.deepEqual(activated.body, {
    workflowId: "sales-report",
    workflowVersion: 1,
    workflowDigest: engine.listWorkflowVersions("sales-report")[0]?.digest,
    triggers: expected,
  });
  assert.deepEqual((await inspect()).triggers, expected);

  // Triggers are pinned to the registered version and namespaced per workflow.
  assert.deepEqual(
    engine.listTriggers().map((trigger) => [trigger.id, trigger.workflowVersion, trigger.enabled]),
    [
      ["sales-report:nightly", 1, true],
      ["sales-report:sales", 1, true],
      ["sales-report:paused", 1, false],
      ["sales-report:arrivals", 1, true],
      ["sales-report:by-hand", 1, true],
    ],
  );
  assert.deepEqual(
    engine.listTriggers().find((trigger) => trigger.id === "sales-report:arrivals"),
    {
      id: "sales-report:arrivals",
      workflowId: "sales-report",
      workflowVersion: 1,
      enabled: true,
      input: { currency: "EUR" },
      type: "event",
      source: "file",
      event: "created",
      filter: "incoming/*",
    },
  );

  // A malformed descriptor or workflow is rejected without registering anything new.
  const badDeployment = await activate({ workflow, deployment: { format: "other" } });
  assert.equal(badDeployment.status, 400);
  const badWorkflow = await activate({ workflow: { ...workflow, order: ["missing"] }, deployment });
  assert.equal(badWorkflow.status, 400);
  assert.ok(Array.isArray(badWorkflow.body.diagnostics));
  assert.equal(engine.listWorkflowVersions("sales-report").length, 1);
});

test("successive scheduled minutes overlap with distinct runs and never double-dispatch", async () => {
  const { activate, inspect, host, runner, timers, setClock, engine } = await startHost();
  await activate();

  // The ticker observes the clock on start and on every interval, never awaiting earlier work.
  setClock("2026-12-13T09:00:05.000Z");
  host.ticker.start();
  assert.equal(runner.requests.length, 1);
  setClock("2026-12-13T09:01:05.000Z");
  timers.fire();

  // The 09:00 run is still unresolved while the 09:01 run starts.
  assert.equal(runner.requests.length, 2);
  const [first, second] = runner.requests;
  assert.deepEqual(runner.activeRunIds(), [first!.runId, second!.runId]);
  assert.notEqual(first!.runId, second!.runId);
  assert.notEqual(first!.idempotencyKey, second!.idempotencyKey);
  assert.deepEqual(
    [first!.input, second!.input],
    [
      { exportDate: "2026-12-12", currency: "EUR", scheduledAt: "2026-12-13T09:00:00.000Z" },
      { exportDate: "2026-12-12", currency: "EUR", scheduledAt: "2026-12-13T09:01:00.000Z" },
    ],
  );
  // The run record stores exactly the input the dispatcher received.
  assert.deepEqual(engine.getRun(first!.runId)?.input, first!.input);
  assert.equal(host.ticker.pendingObservations(), 2);

  // Re-observing either minute dispatches nothing new.
  setClock("2026-12-13T09:01:40.000Z");
  timers.fire();
  assert.deepEqual(await host.ticker.observe(new Date("2026-12-13T09:00:59.000Z")), []);
  assert.equal(runner.requests.length, 2);

  const nightly = (await inspect()).triggers.find((status) => status.triggerId === "nightly");
  assert.deepEqual(nightly, {
    triggerId: "nightly",
    state: "active",
    runCount: 2,
    lastRunId: second!.runId,
    lastOccurrenceAt: "2026-12-13T09:01:00.000Z",
  });

  // They complete independently, the later one first.
  runner.settle(second!.runId);
  runner.settle(first!.runId);
  host.ticker.stop();
  await host.ticker.settled();
  assert.deepEqual(
    [engine.getRun(first!.runId)?.status, engine.getRun(second!.runId)?.status],
    ["succeeded", "succeeded"],
  );
});

test("a webhook fires once and a disabled trigger never fires", async () => {
  const { activate, inspect, call, host, runner, setClock } = await startHost();
  const disabledSchedule = {
    ...deployment,
    triggers: [
      ...deployment.triggers.filter((binding) => binding.trigger.id !== "nightly"),
      { trigger: { id: "nightly", type: "cron", cron: "* * * * *", enabled: false }, input: {} },
    ],
  };
  await activate({ workflow, deployment: disabledSchedule });

  const fired = await call("POST", "/v1/webhooks/hooks/sales?region=emea", {
    exportDate: "2026-12-01",
  });
  assert.equal(fired.status, 202);
  assert.deepEqual(fired.body, {
    runs: [{ runId: runner.requests[0]?.runId, workflowId: "sales-report", triggerId: "sales" }],
  });
  assert.equal(runner.requests.length, 1);
  const [request] = runner.requests;
  assert.equal(request?.input?.currency, "EUR", "the trigger's frozen inputs reach the run");
  assert.deepEqual(request?.input?.body, { exportDate: "2026-12-01" });
  assert.deepEqual(request?.input?.query, { region: "emea" });
  const headers = request?.input?.headers as Record<string, string>;
  assert.equal(headers.authorization, undefined, "the host token never reaches run input");
  assert.equal(headers["content-type"], "application/json");

  // A disabled webhook, a wrong method and an unknown path dispatch nothing.
  assert.equal((await call("POST", "/v1/webhooks/hooks/paused", {})).status, 404);
  assert.equal((await call("GET", "/v1/webhooks/hooks/sales")).status, 404);
  assert.equal((await call("POST", "/v1/webhooks/hooks/unknown", {})).status, 404);
  assert.equal((await call("POST", "/v1/webhooks/hooks/sales", {}, "wrong")).status, 401);

  // A disabled schedule never fires, however many minutes match.
  for (const minute of ["09:00:05", "09:01:05", "09:02:05"]) {
    setClock(`2026-12-13T${minute}.000Z`);
    await host.ticker.observe();
  }
  assert.equal(runner.requests.length, 1);

  const statuses = Object.fromEntries((await inspect()).triggers.map((s) => [s.triggerId, s]));
  assert.equal(statuses.sales?.runCount, 1);
  assert.equal(statuses.sales?.lastRunId, request?.runId);
  assert.deepEqual(statuses.paused, { triggerId: "paused", state: "inactive", runCount: 0 });
  assert.deepEqual(statuses.nightly, { triggerId: "nightly", state: "inactive", runCount: 0 });

  const run = await call("GET", `/v1/runs/${request?.runId}`);
  assert.equal(run.status, 200);
  assert.equal(run.body.status, "running");
  runner.settle(request!.runId);
});

test("delivered file and repository events dispatch once over HTTP", async () => {
  const { activate, inspect, call, runner, engine } = await startHost();
  const withEvents = {
    ...deployment,
    triggers: [
      ...deployment.triggers,
      {
        trigger: {
          id: "releases",
          type: "event",
          source: "repository",
          event: "push",
          filter: "refs/heads/main",
        },
        input: { channel: "release" },
      },
      {
        trigger: {
          id: "muted",
          type: "event",
          source: "repository",
          event: "push",
          enabled: false,
        },
        input: {},
      },
    ],
  };
  await activate({ workflow, deployment: withEvents });

  const arrival = {
    source: "file",
    event: "created",
    occurrenceId: "incoming/sales.csv@1765616400000",
    subject: "incoming/sales.csv",
    payload: { path: "incoming/sales.csv", size: 512 },
  };
  const delivered = await call("POST", "/v1/events", arrival);
  assert.equal(delivered.status, 202);
  assert.deepEqual(delivered.body, {
    runs: [{ runId: runner.requests[0]?.runId, workflowId: "sales-report", triggerId: "arrivals" }],
  });
  assert.deepEqual(runner.requests[0]?.input, {
    currency: "EUR",
    event: {
      source: "file",
      event: "created",
      occurrenceId: arrival.occurrenceId,
      subject: arrival.subject,
    },
    payload: arrival.payload,
  });

  // The adapter redelivering the same occurrence dispatches nothing, even mid-run.
  assert.deepEqual((await call("POST", "/v1/events", arrival)).body, { runs: [] });
  assert.equal(runner.requests.length, 1);

  // A repository push reaches only the enabled trigger whose ref filter matches.
  const push = {
    source: "repository",
    event: "push",
    occurrenceId: "delivery-1",
    subject: "refs/heads/main",
    payload: { after: "c0ffee" },
  };
  const pushed = await call("POST", "/v1/events", push);
  assert.deepEqual(pushed.body, {
    runs: [{ runId: runner.requests[1]?.runId, workflowId: "sales-report", triggerId: "releases" }],
  });
  assert.equal(runner.requests[1]?.input?.channel, "release");
  const otherBranch = { ...push, occurrenceId: "delivery-2", subject: "refs/heads/dev" };
  assert.deepEqual((await call("POST", "/v1/events", otherBranch)).body, { runs: [] });
  const otherFile = { ...arrival, occurrenceId: "x", subject: "outgoing/sales.csv" };
  assert.deepEqual((await call("POST", "/v1/events", otherFile)).body, { runs: [] });
  assert.equal(runner.requests.length, 2);

  // Malformed, unauthenticated and wrong-method deliveries are rejected.
  assert.equal((await call("POST", "/v1/events", { ...arrival, occurrenceId: "" })).status, 400);
  assert.equal((await call("POST", "/v1/events", ["not", "an", "event"])).status, 400);
  assert.equal((await call("POST", "/v1/events", arrival, "wrong")).status, 401);
  assert.equal((await call("GET", "/v1/events")).status, 405);
  assert.equal(runner.requests.length, 2);

  const statuses = Object.fromEntries((await inspect()).triggers.map((s) => [s.triggerId, s]));
  assert.equal(statuses.arrivals?.runCount, 1);
  assert.equal(statuses.arrivals?.lastRunId, runner.requests[0]?.runId);
  assert.equal(statuses.releases?.runCount, 1);
  assert.deepEqual(statuses.muted, { triggerId: "muted", state: "inactive", runCount: 0 });

  for (const runId of runner.activeRunIds()) runner.settle(runId);
  await new Promise((resolve) => setTimeout(resolve, 0));
  assert.equal(engine.getRun(runner.requests[0]!.runId)?.status, "succeeded");
});

test("re-activation pins a new version and stops triggers the deployment dropped", async () => {
  const { activate, inspect, host, runner, setClock, engine } = await startHost();
  await activate();

  const changed = { ...workflow, nodes: [{ id: "job", kind: "custom.export", label: "Export" }] };
  const onlyWebhook = {
    ...deployment,
    triggers: deployment.triggers.filter((binding) => binding.trigger.id === "sales"),
  };
  const reactivated = await activate({ workflow: changed, deployment: onlyWebhook });
  assert.equal(reactivated.body.workflowVersion, 2);
  assert.deepEqual((await inspect()).triggers, [
    { triggerId: "sales", state: "active", runCount: 0 },
  ]);
  assert.equal(
    engine.listTriggers().find((trigger) => trigger.id === "sales-report:nightly")?.enabled,
    false,
  );
  assert.equal(
    engine.listTriggers().find((trigger) => trigger.id === "sales-report:sales")?.workflowVersion,
    2,
  );

  setClock("2026-12-13T09:00:05.000Z");
  await host.ticker.observe();
  assert.equal(runner.requests.length, 0, "the dropped schedule no longer fires");
});

test("the browser preflight and health check need no token", async () => {
  const { host } = await startHost();
  const preflight = await host.handle({
    method: "OPTIONS",
    url: "/v1/workflows/sales-report/activation",
    headers: { origin: "http://localhost:5173" },
    body: "",
  });
  assert.equal(preflight.status, 204);
  assert.equal(preflight.headers["access-control-allow-origin"], "*");
  assert.match(preflight.headers["access-control-allow-headers"] ?? "", /authorization/u);
  const health = await host.handle({ method: "GET", url: "/v1/health", headers: {}, body: "" });
  assert.equal(health.status, 200);
});
