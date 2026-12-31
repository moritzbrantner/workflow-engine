import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, test } from "node:test";

import {
  createFileWorkflowEngineStore,
  createInMemoryWorkflowEngineStore,
  createWorkflowEngine,
  createWorkflowEngineHost,
  WorkflowDispatchError,
  type ExecutableWorkflow,
  type WorkflowArtifactReference,
  type WorkflowEngineHostServer,
  type WorkflowEngineStore,
  type WorkflowRunDispatcher,
  type WorkflowRunDispatchResult,
  type WorkflowRunRecord,
} from "./index";

const token = "local-demo-token";
const finishedAt = "2026-12-31T12:00:00.000Z";
const approval = { kind: "approval", prompt: "Continue?", outcomes: ["approved", "rejected"] };

/** The workflow of #87: `a -> b`, where `b` waits for a response. */
const workflow: ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled",
  version: 1,
  nodes: [
    { id: "a", kind: "data.value", outputs: [{ id: "value" }] },
    {
      id: "b",
      kind: "human.task.approval",
      inputs: [{ id: "request" }],
      outputs: [{ id: "approved" }],
      humanTask: approval,
    },
  ],
  edges: [edge("a-b", "a", "value", "b", "request")],
  order: ["a", "b"],
};

/** The same wait, with a file that `a` produced before it wired into the End node. */
const fileWorkflow: ExecutableWorkflow = {
  ...workflow,
  nodes: [
    {
      id: "a",
      kind: "media.generate",
      outputs: [
        { id: "value" },
        { id: "file", payload: { mode: "buffered", mediaType: "image/png" } },
      ],
    },
    workflow.nodes[1]!,
    { id: "result", kind: "control.end", inputs: [{ id: "approved" }, { id: "file" }] },
  ],
  edges: [
    ...workflow.edges,
    edge("b-result", "b", "approved", "result", "approved"),
    edge("a-result", "a", "file", "result", "file"),
  ],
  order: ["a", "b", "result"],
};

function edge(
  id: string,
  sourceNodeId: string,
  sourcePortId: string,
  targetNodeId: string,
  targetPortId: string,
) {
  return { id, sourceNodeId, sourcePortId, targetNodeId, targetPortId };
}

const fileBytes = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 1, 2, 3, 4]);

type ContinuationFault = "offline" | "lost" | "fails";

/**
 * A deterministic dispatcher that reports what Workflow Runner reports (#87): a first dispatch
 * runs `a` and suspends at `b`; a dispatch with `resume` starts with `run.resumed` and reports
 * only its own events. A rejection makes `b` ask again under a new task id. One second passes
 * between events.
 */
function runnerShapedDispatcher() {
  let second = 0;
  let held: Promise<void> | undefined;
  let fault: ContinuationFault | undefined;
  const dispatcher: WorkflowRunDispatcher = {
    async dispatch(request, observer) {
      const { runId } = request;
      const events: Array<Record<string, unknown>> = [];
      const emit = (type: string, fields: Record<string, unknown> = {}) => {
        const timestamp = `2026-12-31T10:00:${String(second++).padStart(2, "0")}.000Z`;
        const event = { type, runId, ...fields, timestamp };
        events.push(event);
        observer?.onEvent(event);
      };
      const withFile = request.workflow.nodes.some((node) => node.id === "result");
      const suspend = (taskId: string): WorkflowRunDispatchResult => {
        emit("node.started", { nodeId: "b", attempt: 1 });
        emit("node.suspended", { nodeId: "b", attempt: 1, taskId });
        const checkpoint = {
          format: "@moritzbrantner/workflow-runner/checkpoint",
          version: 1,
          runId,
          waiting: { nodeId: "b", taskId, attempt: 1, request: { value: 42 } },
          completed: { a: { status: "succeeded", attempts: 1, outputs: { value: 42 } } },
        };
        emit("run.suspended", { checkpoint });
        return { status: "suspended", checkpoint, events };
      };

      if (!request.resume) {
        emit("run.started", { maxWorkers: 1 });
        emit("node.started", { nodeId: "a", attempt: 1 });
        emit("node.succeeded", {
          nodeId: "a",
          attempt: 1,
          outputs: {
            value: 42,
            ...(withFile ? { file: { payload: "binary", byteLength: fileBytes.byteLength } } : {}),
          },
        });
        return suspend("b");
      }

      if (fault === "offline") throw new WorkflowDispatchError("runner offline", "not-dispatched");
      if (fault === "lost") throw new Error("connection lost");
      if (held) await held;
      const { taskId } = (request.resume.checkpoint as { waiting: { taskId: string } }).waiting;
      emit("run.resumed", { nodeId: "b", taskId, maxWorkers: 1 });
      if (fault === "fails") {
        const error = { code: "node-failed", message: "b failed" };
        emit("run.failed", { error });
        return { status: "failed", error, events };
      }
      if ((request.resume.response as { decision: string }).decision === "rejected") {
        return suspend(`${taskId}:again`);
      }
      emit("node.started", { nodeId: "b", attempt: 1 });
      emit("node.succeeded", { nodeId: "b", attempt: 1, outputs: { approved: 42 } });
      const output = withFile ? { approved: 42, file: fileBytes } : { approved: 42 };
      if (withFile) {
        emit("node.started", { nodeId: "result", attempt: 1 });
        emit("node.succeeded", { nodeId: "result", attempt: 1, outputs: {} });
      }
      emit("run.succeeded", { output });
      return { status: "succeeded", output, events };
    },
  };
  return {
    dispatcher,
    /** Makes continuations fail in the given way until it is cleared. */
    setFault(next: ContinuationFault | undefined) {
      fault = next;
    },
    /** Holds every continuation until the returned function is called. */
    hold() {
      let release = () => {};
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

const beforeWait = [
  "run.started",
  "node.started a",
  "node.succeeded a",
  "node.started b",
  "node.suspended b",
  "run.suspended",
];
const afterResponse = ["run.resumed b", "node.started b", "node.succeeded b", "run.succeeded"];
const askedAgain = ["run.resumed b", "node.started b", "node.suspended b", "run.suspended"];

/** Each event as the issue writes it: its type and, for node events, the node. */
function described(events: readonly unknown[] | undefined) {
  return (events ?? []).map((event) => {
    const { type, nodeId } = event as { type: string; nodeId?: string };
    return nodeId === undefined ? type : `${type} ${nodeId}`;
  });
}

const servers: WorkflowEngineHostServer[] = [];
const directories: string[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.close()));
  for (const directory of directories.splice(0)) {
    rmSync(directory, { recursive: true, force: true });
  }
});

function fileStore() {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-resumed-"));
  directories.push(directory);
  return createFileWorkflowEngineStore(join(directory, "engine.json"));
}

function start(definition: ExecutableWorkflow, store?: WorkflowEngineStore) {
  const runner = runnerShapedDispatcher();
  const engine = createWorkflowEngine({
    dispatcher: runner.dispatcher,
    ...(store ? { store } : {}),
    now: () => new Date(finishedAt),
    createId: () => "run-1",
  });
  engine.registerWorkflow({ workflowId: "approval", workflow: definition });
  const respond = (taskId: string, decision: "approved" | "rejected") =>
    engine.respondToTask({ runId: "run-1", taskId, response: { decision } });
  return { engine, runner, respond };
}

const stores: Array<[string, () => WorkflowEngineStore]> = [
  ["in-memory", createInMemoryWorkflowEngineStore],
  ["file", fileStore],
];

for (const [name, createStore] of stores) {
  test(`a response keeps the events from before the wait in results and live status (${name} store)`, async () => {
    const { engine, runner } = start(workflow, createStore());
    const host = createWorkflowEngineHost({ engine, token });
    const server = await host.listen();
    servers.push(server);
    const call = async (method: string, path: string, body?: unknown) => {
      const response = await fetch(`${server.url}${path}`, {
        method,
        headers: {
          authorization: `Bearer ${token}`,
          ...(body === undefined ? {} : { "content-type": "application/json" }),
        },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      return { status: response.status, body: (await response.json()) as Record<string, any> };
    };

    const waiting = await engine.startRun({ workflowId: "approval" });
    assert.equal(waiting.status, "waiting");
    assert.deepEqual(described(waiting.events), beforeWait);

    const release = runner.hold();
    const { run: claimed, completion } = engine.submitTaskResponse({
      runId: "run-1",
      taskId: "b",
      response: { decision: "approved" },
    });
    assert.deepEqual(claimed.events, waiting.events);

    // While the continuation is dispatched, the node that finished before the wait is still shown.
    const dispatching = await call("GET", "/v1/runs/run-1/live");
    assert.equal(dispatching.body.live, true);
    assert.equal(dispatching.body.status, "running");
    assert.deepEqual(dispatching.body.nodes.a, {
      state: "succeeded",
      attempt: 1,
      updatedAt: "2026-12-31T10:00:02.000Z",
    });

    release();
    const done = await completion;
    assert.equal(done.status, "succeeded");
    assert.deepEqual(described(done.events), [...beforeWait, ...afterResponse]);
    assert.deepEqual(done.events?.slice(0, beforeWait.length), waiting.events);
    assert.deepEqual(engine.getRun("run-1"), done);

    const results = await call("GET", "/v1/runs/run-1/results");
    assert.equal(results.body.state, "succeeded");
    assert.deepEqual(results.body.outputs, { approved: 42 });
    assert.deepEqual(results.body.events, done.events);
    assert.deepEqual(results.body.events[2], {
      type: "node.succeeded",
      runId: "run-1",
      nodeId: "a",
      attempt: 1,
      outputs: { value: 42 },
      timestamp: "2026-12-31T10:00:02.000Z",
    });

    const live = await call("GET", "/v1/runs/run-1/live");
    assert.equal(live.body.live, false);
    assert.equal(live.body.status, "succeeded");
    assert.equal(live.body.observations, beforeWait.length + afterResponse.length);
    assert.deepEqual(live.body.nodes, {
      a: { state: "succeeded", attempt: 1, updatedAt: "2026-12-31T10:00:02.000Z" },
      b: { state: "succeeded", attempt: 1, updatedAt: "2026-12-31T10:00:08.000Z" },
    });
  });
}

test("an undelivered response and a second wait record each event once", async () => {
  const { engine, runner, respond } = start(workflow);
  const waiting = await engine.startRun({ workflowId: "approval" });

  runner.setFault("offline");
  const undelivered = await respond("b", "approved");
  runner.setFault(undefined);
  assert.equal(undelivered.status, "waiting");
  assert.deepEqual(undelivered.events, waiting.events);

  const again = await respond("b", "rejected");
  assert.equal(again.status, "waiting");
  assert.equal(again.waiting?.taskId, "b:again");
  assert.deepEqual(described(again.events), [...beforeWait, ...askedAgain]);

  const done = await respond("b:again", "approved");
  assert.equal(done.status, "succeeded");
  assert.deepEqual(described(done.events), [...beforeWait, ...askedAgain, ...afterResponse]);
  const timestamps = (done.events as Array<{ timestamp: string }>).map((event) => event.timestamp);
  assert.deepEqual(timestamps, timestamps.toSorted());
  assert.equal(new Set(timestamps).size, timestamps.length);
});

test("a continuation that fails or is lost keeps the events from before the wait", async () => {
  const failing = start(workflow);
  await failing.engine.startRun({ workflowId: "approval" });
  failing.runner.setFault("fails");
  const failed = await failing.respond("b", "approved");
  assert.equal(failed.status, "failed");
  assert.deepEqual(described(failed.events), [...beforeWait, "run.resumed b", "run.failed"]);

  const losing = start(workflow);
  const waiting = await losing.engine.startRun({ workflowId: "approval" });
  losing.runner.setFault("lost");
  const interrupted = await losing.respond("b", "approved");
  assert.equal(interrupted.status, "interrupted");
  assert.equal(interrupted.recoveryDisposition, "manual");
  assert.deepEqual(interrupted.events, waiting.events);
});

test("a first dispatch that is retried starts its events again", async () => {
  let attempts = 0;
  const engine = createWorkflowEngine({
    dispatcher: {
      async dispatch({ runId }) {
        attempts += 1;
        if (attempts === 1) throw new WorkflowDispatchError("runner offline", "not-dispatched");
        return { status: "succeeded", output: {}, events: [{ type: "run.started", runId }] };
      },
    },
  });
  engine.registerWorkflow({ workflowId: "approval", workflow });
  const interrupted = await engine.startRun({ workflowId: "approval" });
  assert.equal(interrupted.recoveryDisposition, "retryable");

  const [recovered] = (await engine.recoverRuns()).recovered as [WorkflowRunRecord];
  assert.equal(recovered.status, "succeeded");
  assert.deepEqual(described(recovered.events), ["run.started"]);
});

test("a file produced before the wait keeps its attempt and time of production", async () => {
  const { engine, respond } = start(fileWorkflow);
  await engine.startRun({ workflowId: "approval" });
  const done = await respond("b", "approved");
  assert.equal(done.status, "succeeded");
  assert.deepEqual(JSON.parse(JSON.stringify(done)), done);

  const results = engine.getRunResults("run-1")!;
  const file = results.outputs.file as WorkflowArtifactReference;
  assert.deepEqual(
    {
      nodeId: file.provenance.nodeId,
      portId: file.provenance.portId,
      attempt: file.provenance.attempt,
      producedAt: file.provenance.producedAt,
    },
    { nodeId: "a", portId: "file", attempt: 1, producedAt: "2026-12-31T10:00:02.000Z" },
  );
  assert.notEqual(file.provenance.producedAt, done.finishedAt);
  assert.deepEqual(engine.readArtifact(file.artifactId)?.bytes, fileBytes);

  // The summary Runner reported before the wait is kept; the repeated output is the reference.
  const events = results.events as Array<{ outputs?: unknown; output?: unknown }>;
  assert.deepEqual(events[2]?.outputs, { value: 42, file: { payload: "binary", byteLength: 8 } });
  assert.deepEqual(events.at(-1)?.output, results.outputs);
});
