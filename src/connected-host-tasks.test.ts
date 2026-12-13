import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { afterEach, test } from "node:test";

import {
  createWorkflowEngine,
  createWorkflowEngineHost,
  digestExecutableWorkflow,
  type ExecutableWorkflow,
  type WorkflowEngineHostServer,
  type WorkflowHumanTaskResponseValidator,
  type WorkflowRunDispatchRequest,
  type WorkflowRunDispatcher,
} from "./index";

const token = "local-demo-token";

/** Copied unchanged from workflow-editor fixtures/compiled-v1-human-tasks.json (editor #105). */
const fixture = JSON.parse(
  readFileSync(new URL("../fixtures/compiled-v1-human-tasks.json", import.meta.url), "utf8"),
) as ExecutableWorkflow;

const otherWorkflow: ExecutableWorkflow = {
  ...fixture,
  nodes: fixture.nodes.map((node) =>
    node.id === "review" ? { ...node, label: "Director review" } : node,
  ),
};

/**
 * A deterministic dispatcher shaped like Workflow Runner: it reports node lifecycle events,
 * suspends at the approval node `review` and the typed-input node `correct` with a runner-format
 * continuation checkpoint, and resumes from it without re-running completed nodes. A held
 * continuation stays unresolved until the test releases it.
 */
function runnerShapedDispatcher() {
  const requests: WorkflowRunDispatchRequest[] = [];
  const sideEffects: string[] = [];
  let held: Promise<void> | undefined;
  let release = () => {};
  const dispatcher: WorkflowRunDispatcher = {
    async dispatch(request, hooks) {
      requests.push(structuredClone(request));
      const events: Array<Record<string, unknown>> = [];
      const emit = (type: string, nodeId: string) => {
        const event = { type, runId: request.runId, nodeId, attempt: 1 };
        events.push(event);
        hooks?.onEvent?.(event);
      };
      const suspend = (nodeId: string, completed: string[], context: unknown) => {
        emit("node.started", nodeId);
        emit("node.suspended", nodeId);
        return {
          status: "suspended" as const,
          events,
          checkpoint: {
            format: "@moritzbrantner/workflow-runner/checkpoint",
            version: 1,
            runId: request.runId,
            workflowDigest: digestExecutableWorkflow(request.workflow),
            waiting: { nodeId, taskId: nodeId, attempt: 1, request: context },
            completed: Object.fromEntries(
              completed.map((id) => [id, { status: "succeeded", outputs: {} }]),
            ),
          },
        };
      };

      if (!request.resume) {
        emit("node.started", "expense");
        sideEffects.push(`expense:${request.runId}`);
        emit("node.succeeded", "expense");
        return suspend("review", ["expense"], { id: request.input.id, amount: 120 });
      }

      if (held) await held;
      const checkpoint = request.resume.checkpoint as { waiting: { nodeId: string } };
      const response = request.resume.response as { decision?: string; value?: unknown };
      if (checkpoint.waiting.nodeId === "review") {
        emit("node.succeeded", "review");
        if (response.decision === "rejected") {
          return suspend("correct", ["expense", "review"], { amount: 120 });
        }
        emit("node.started", "pay");
        sideEffects.push(`pay:${request.runId}`);
        emit("node.succeeded", "pay");
        return { status: "succeeded" as const, events, output: { branch: "approved" } };
      }
      emit("node.succeeded", "correct");
      emit("node.started", "record");
      sideEffects.push(`record:${String(response.value)}:${request.runId}`);
      emit("node.succeeded", "record");
      return { status: "succeeded" as const, events, output: { corrected: response.value } };
    },
  };
  return {
    dispatcher,
    requests,
    sideEffects,
    resumes: () => requests.filter((request) => request.resume).length,
    /** Holds every continuation until the returned function is called. */
    hold() {
      held = new Promise((resolve) => {
        release = () => {
          held = undefined;
          resolve();
        };
      });
      return () => release();
    },
  };
}

/** Stands in for workflow-editor's validateWorkflowEditorHumanTaskResponse type check. */
const numberValidator: WorkflowHumanTaskResponseValidator = (humanTask, response) => {
  const task = humanTask as { kind: string; responseType?: { source?: string } };
  const value = (response as { value?: unknown }).value;
  return task.kind === "input" &&
    task.responseType?.source === "number" &&
    typeof value !== "number"
    ? ["The response value does not match the requested type."]
    : [];
};

const servers: WorkflowEngineHostServer[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.close()));
});

async function startHost() {
  let nextId = 1;
  const runner = runnerShapedDispatcher();
  const engine = createWorkflowEngine({
    dispatcher: runner.dispatcher,
    now: () => new Date("2026-12-13T09:00:00.000Z"),
    createId: () => `run-${nextId++}`,
    validateHumanTaskResponse: numberValidator,
  });
  engine.registerWorkflow({ workflowId: "expense", workflow: fixture });
  engine.registerWorkflow({ workflowId: "other", workflow: otherWorkflow });
  const errors: unknown[] = [];
  const host = createWorkflowEngineHost({
    engine,
    token,
    timers: { setInterval: () => 0, clearInterval: () => {} },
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
  /** Starts a manual run and waits until it reaches its first wait. */
  const startWaitingRun = async (workflowId: string, input: Record<string, unknown>) => {
    const started = await call("POST", `/v1/workflows/${workflowId}/runs`, { input });
    assert.equal(started.status, 202);
    const runId = started.body.runId as string;
    await settled(runId);
    return runId;
  };
  /** Lets an unheld dispatch finish. */
  const settled = async (runId: string) => {
    for (let turn = 0; turn < 50 && engine.getRun(runId)?.status === "running"; turn += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const run = engine.getRun(runId);
    assert.ok(run && run.status !== "running", `run ${runId} is still running`);
    return run;
  };
  return { engine, runner, errors, call, startWaitingRun, settled };
}

test("pending tasks are listed with their context, globally and per workflow or run", async () => {
  const { engine, call, startWaitingRun, errors } = await startHost();
  const first = await startWaitingRun("expense", { id: "exp-1" });
  const second = await startWaitingRun("other", { id: "exp-2" });

  assert.equal((await call("GET", "/v1/tasks", undefined, "")).status, 401);
  assert.equal((await call("POST", "/v1/tasks", {})).status, 405);

  const all = await call("GET", "/v1/tasks");
  assert.equal(all.status, 200);
  assert.deepEqual(all.body, {
    tasks: [
      {
        runId: first,
        workflowId: "expense",
        workflowVersion: 1,
        nodeId: "review",
        taskId: "review",
        humanTask: {
          kind: "approval",
          prompt: "Approve this expense?",
          outcomes: ["approved", "rejected"],
        },
        request: { id: "exp-1", amount: 120 },
        since: "2026-12-13T09:00:00.000Z",
      },
      {
        runId: second,
        workflowId: "other",
        workflowVersion: 1,
        nodeId: "review",
        taskId: "review",
        humanTask: {
          kind: "approval",
          prompt: "Approve this expense?",
          outcomes: ["approved", "rejected"],
        },
        request: { id: "exp-2", amount: 120 },
        since: "2026-12-13T09:00:00.000Z",
      },
    ],
  });

  const byWorkflow = await call("GET", "/v1/tasks?workflowId=other");
  assert.deepEqual(
    byWorkflow.body.tasks.map((task: { runId: string }) => task.runId),
    [second],
  );
  const byRun = await call("GET", `/v1/tasks?runId=${first}`);
  assert.deepEqual(
    byRun.body.tasks.map((task: { runId: string }) => task.runId),
    [first],
  );
  assert.deepEqual((await call("GET", "/v1/tasks?workflowId=other&runId=" + first)).body, {
    tasks: [],
  });
  assert.equal((await call("GET", "/v1/tasks?workflowId=..")).status, 400);

  // The waiting run's status: completed nodes from its persisted events, the task's node waiting.
  const live = await call("GET", `/v1/runs/${first}/live`);
  assert.equal(live.status, 200);
  assert.deepEqual(live.body, {
    runId: first,
    workflowId: "expense",
    workflowVersion: 1,
    status: "waiting",
    nodes: {
      expense: { state: "succeeded", attempt: 1 },
      review: { state: "suspended", updatedAt: "2026-12-13T09:00:00.000Z" },
    },
    observations: 4,
    live: false,
  });

  // The waiting record, checkpoint included, is JSON-safe and served unchanged.
  const record = engine.getRun(first);
  assert.deepEqual(JSON.parse(JSON.stringify(record)), record);
  assert.deepEqual((await call("GET", `/v1/runs/${first}`)).body, record);
  assert.deepEqual(errors, []);
});

test("an approval resumes the approved branch of the same run exactly once", async () => {
  const { engine, runner, call, startWaitingRun, settled, errors } = await startHost();
  const runId = await startWaitingRun("expense", { id: "exp-1" });
  const waiting = engine.getRun(runId);
  const release = runner.hold();

  // Two concurrent identical answers (a double submit): one claims the task, the other is stale.
  const answer = { decision: "approved", comment: "fine" };
  const answers = await Promise.all([
    call("POST", `/v1/runs/${runId}/tasks/review/response`, answer),
    call("POST", `/v1/runs/${runId}/tasks/review/response`, answer),
  ]);
  const accepted = answers.find((candidate) => candidate.status === 202);
  const refused = answers.find((candidate) => candidate.status === 409);
  assert.deepEqual(accepted?.body, {
    runId,
    taskId: "review",
    workflowId: "expense",
    workflowVersion: 1,
    status: "running",
  });
  assert.equal(refused?.body.code, "WORKFLOW_TASK_NOT_PENDING");

  // While the continuation is dispatched, live status reports it running.
  const live = await call("GET", `/v1/runs/${runId}/live`);
  assert.equal(live.body.status, "running");
  assert.equal(live.body.live, true);
  assert.deepEqual((await call("GET", "/v1/tasks")).body, { tasks: [] });

  const duplicate = await call("POST", `/v1/runs/${runId}/tasks/review/response`, {
    decision: "approved",
  });
  assert.equal(duplicate.status, 409);
  assert.equal(runner.resumes(), 1);

  release();
  const done = await settled(runId);
  assert.equal(done.status, "succeeded");
  assert.deepEqual(done.output, { branch: "approved" });
  assert.equal(done.idempotencyKey, waiting?.idempotencyKey);
  assert.equal(done.workflowDigest, waiting?.workflowDigest);
  assert.deepEqual(runner.requests[1]?.resume?.response, { decision: "approved", comment: "fine" });
  assert.equal(runner.requests[1]?.runId, runId);
  assert.deepEqual(runner.sideEffects, [`expense:${runId}`, `pay:${runId}`]);

  const finished = await call("GET", `/v1/runs/${runId}/live`);
  assert.equal(finished.body.status, "succeeded");
  assert.equal(finished.body.live, false);

  const late = await call("POST", `/v1/runs/${runId}/tasks/review/response`, {
    decision: "approved",
  });
  assert.equal(late.status, 409);
  assert.equal(runner.requests.length, 2);
  assert.deepEqual(errors, []);
});

test("a rejection continues to the typed input task, which resumes with the typed value", async () => {
  const { engine, runner, call, startWaitingRun, settled, errors } = await startHost();
  const runId = await startWaitingRun("expense", { id: "exp-1" });

  const rejected = await call("POST", `/v1/runs/${runId}/tasks/review/response`, {
    decision: "rejected",
    comment: "too high",
  });
  assert.equal(rejected.status, 202);
  assert.equal((await settled(runId)).status, "waiting");

  const [task] = (await call("GET", `/v1/tasks?runId=${runId}`)).body.tasks;
  assert.equal(task.runId, runId);
  assert.equal(task.taskId, "correct");
  assert.deepEqual(task.humanTask, {
    kind: "input",
    prompt: "Enter the corrected amount.",
    responseType: { kind: "typescript", source: "number" },
  });
  assert.deepEqual(task.request, { amount: 120 });

  // The answered approval task is stale now; invalid values are refused without dispatching.
  assert.equal(
    (await call("POST", `/v1/runs/${runId}/tasks/review/response`, { decision: "approved" }))
      .status,
    409,
  );
  const wrongType = await call("POST", `/v1/runs/${runId}/tasks/correct/response`, {
    value: "80",
  });
  assert.equal(wrongType.status, 400);
  assert.deepEqual(wrongType.body.problems, [
    "The response value does not match the requested type.",
  ]);
  assert.equal((await call("POST", `/v1/runs/${runId}/tasks/correct/response`, {})).status, 400);
  assert.equal(runner.resumes(), 1);
  assert.equal(engine.getRun(runId)?.status, "waiting");

  const typed = await call("POST", `/v1/runs/${runId}/tasks/correct/response`, { value: 80 });
  assert.equal(typed.status, 202);
  const done = await settled(runId);
  assert.equal(done.id, runId);
  assert.equal(done.status, "succeeded");
  assert.deepEqual(done.output, { corrected: 80 });
  assert.deepEqual(runner.requests.at(-1)?.resume?.response, { value: 80 });
  assert.deepEqual(runner.sideEffects, [`expense:${runId}`, `record:80:${runId}`]);
  assert.deepEqual(JSON.parse(JSON.stringify(done)), done);
  assert.deepEqual(errors, []);
});

test("task and live routes refuse unknown runs and methods", async () => {
  const { call, startWaitingRun } = await startHost();
  const runId = await startWaitingRun("expense", {});

  assert.equal(
    (await call("POST", "/v1/runs/missing/tasks/review/response", { decision: "approved" })).status,
    404,
  );
  assert.equal(
    (await call("POST", `/v1/runs/${runId}/tasks/other/response`, { decision: "approved" })).status,
    409,
  );
  assert.equal((await call("GET", `/v1/runs/${runId}/tasks/review/response`)).status, 405);
  assert.equal((await call("GET", "/v1/runs/missing/live")).status, 404);
  assert.equal(
    (
      await call(
        "POST",
        `/v1/runs/${runId}/tasks/review/response`,
        { decision: "approved" },
        "wrong-token",
      )
    ).status,
    401,
  );
});
