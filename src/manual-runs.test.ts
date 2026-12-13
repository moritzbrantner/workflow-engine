import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, test } from "node:test";

import {
  createFileWorkflowArtifactStore,
  createFileWorkflowEngineStore,
  createWorkflowEngine,
  createWorkflowEngineHost,
  WorkflowDispatchError,
  type ExecutableWorkflow,
  type WorkflowArtifactReference,
  type WorkflowArtifactStore,
  type WorkflowEngineHostServer,
  type WorkflowEngineStore,
  type WorkflowRunDispatchRequest,
  type WorkflowRunDispatcher,
} from "./index";

const token = "local-demo-token";
const png = { mode: "buffered", mediaType: "image/png" };

/** Generates an image, or (in the reuse workflow) receives one as a typed workflow input. */
const workflow: ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled",
  version: 1,
  nodes: [
    { id: "generate", kind: "media.generate", outputs: [{ id: "image", payload: png }] },
    { id: "result", kind: "control.end", inputs: [{ id: "variant", payload: png }] },
  ],
  edges: [
    {
      id: "e1",
      sourceNodeId: "generate",
      sourcePortId: "image",
      targetNodeId: "result",
      targetPortId: "variant",
    },
  ],
  order: ["generate", "result"],
};

const variantBytes = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 9, 8, 7]);

/**
 * Deterministic dispatcher: records every request and returns `variantBytes` as the End node's
 * binary output, so a first run retains an artifact the next run can take as input.
 */
function recordingDispatcher() {
  const requests: WorkflowRunDispatchRequest[] = [];
  const dispatcher: WorkflowRunDispatcher = {
    async dispatch(request) {
      requests.push(request);
      return { status: "succeeded", output: { variant: variantBytes } };
    },
  };
  return { dispatcher, requests };
}

const servers: WorkflowEngineHostServer[] = [];
const directories: string[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.close()));
  for (const directory of directories.splice(0))
    rmSync(directory, { recursive: true, force: true });
});

async function startHost(
  dispatcher: WorkflowRunDispatcher,
  stores: { store?: WorkflowEngineStore; artifacts?: WorkflowArtifactStore } = {},
) {
  let nextId = 1;
  const errors: unknown[] = [];
  const engine = createWorkflowEngine({
    dispatcher,
    ...stores,
    now: () => new Date("2026-12-13T09:00:05.000Z"),
    createId: () => `run-${nextId++}`,
  });
  const host = createWorkflowEngineHost({ engine, token, onError: (error) => errors.push(error) });
  const server = await host.listen();
  servers.push(server);
  const request = async (method: string, path: string, body?: unknown, auth = token) => {
    const response = await fetch(`${server.url}${path}`, {
      method,
      headers: {
        ...(auth ? { authorization: `Bearer ${auth}` } : {}),
        ...(body === undefined ? {} : { "content-type": "application/json" }),
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    return { status: response.status, body: (await response.json()) as any };
  };
  const startRun = (workflowId: string, body?: unknown, auth = token) =>
    request("POST", `/v1/workflows/${workflowId}/runs`, body, auth);
  /** Waits until the run's dispatch has settled. */
  const settled = async (runId: string) => {
    for (let attempt = 0; attempt < 100; attempt += 1) {
      const run = engine.getRun(runId);
      if (run && run.status !== "queued" && run.status !== "running") return run;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    throw new Error(`Run ${runId} did not settle.`);
  };
  return { engine, host, request, startRun, settled, errors };
}

const deployment = {
  format: "workflow-editor.trigger-deployment",
  version: 1,
  triggers: [
    { trigger: { id: "on-demand", type: "manual" }, input: { prompt: "profile" } },
    { trigger: { id: "nightly", type: "cron", cron: "0 3 * * *" } },
  ],
};

function containsBinary(value: unknown): boolean {
  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) return true;
  if (typeof value !== "object" || value === null) return false;
  return Object.values(value).some(containsBinary);
}

test("a manual run dispatches the posted inputs and answers 202 with the run id", async () => {
  const { dispatcher, requests } = recordingDispatcher();
  const { host, startRun, settled } = await startHost(dispatcher);
  host.activate({ workflowId: "media", workflow, deployment });

  const input = { prompt: "studio lighting", count: 3, tags: ["a", "b"], options: { seed: 7 } };
  const started = await startRun("media", { input, maxWorkers: 2 });
  assert.equal(started.status, 202);
  assert.deepEqual(started.body, {
    runId: "run-1",
    workflowId: "media",
    workflowVersion: 1,
    mode: "real",
  });

  const run = await settled("run-1");
  assert.equal(run.status, "succeeded");
  assert.equal(run.triggerId, undefined);
  assert.equal(run.maxWorkers, 2);
  assert.equal(requests.length, 1);
  assert.deepEqual(requests[0]?.input, input);
  assert.equal(requests[0]?.maxWorkers, 2);
  assert.equal(requests[0]?.mode, undefined);
});

test("artifact references in the input reach the dispatcher as the original bytes", async () => {
  const { dispatcher, requests } = recordingDispatcher();
  const { engine, startRun, settled, request } = await startHost(dispatcher);
  engine.registerWorkflow({ workflowId: "media", workflow });

  // A first run retains the image; the editor offers its reference as a typed input.
  await startRun("media", {});
  await settled("run-1");
  const listed = await request("GET", "/v1/artifacts");
  const artifact = listed.body.artifacts[0] as WorkflowArtifactReference;
  assert.equal(artifact.byteLength, variantBytes.byteLength);

  const started = await startRun("media", {
    input: { image: artifact, gallery: [artifact], caption: "reuse" },
  });
  assert.equal(started.status, 202);
  const run = await settled(started.body.runId);
  assert.equal(run.status, "succeeded");

  const received = requests[1]?.input as Record<string, unknown>;
  assert.ok(received.image instanceof Uint8Array);
  assert.deepEqual([...(received.image as Uint8Array)], [...variantBytes]);
  assert.deepEqual([...((received.gallery as Uint8Array[])[0] as Uint8Array)], [...variantBytes]);
  assert.equal(received.caption, "reuse");

  // The run record keeps the JSON-safe reference, never the bytes.
  assert.deepEqual(run.input.image, artifact);
  assert.equal(containsBinary(run), false);
  assert.deepEqual(JSON.parse(JSON.stringify(run)), run);
});

test("an unknown or stale artifact reference is refused before any run exists", async () => {
  const { dispatcher, requests } = recordingDispatcher();
  const { engine, startRun, settled, request } = await startHost(dispatcher);
  engine.registerWorkflow({ workflowId: "media", workflow });
  await startRun("media", {});
  await settled("run-1");
  const artifact = (await request("GET", "/v1/artifacts")).body.artifacts[0];

  const unknown = await startRun("media", {
    input: { image: { ...artifact, artifactId: "art-missing" } },
  });
  assert.equal(unknown.status, 400);
  assert.equal(unknown.body.path, "input.image");
  assert.match(unknown.body.error, /not retained/u);

  const stale = await startRun("media", {
    input: { image: { ...artifact, sha256: "0".repeat(64) } },
  });
  assert.equal(stale.status, 400);
  assert.match(stale.body.error, /different size or SHA-256/u);

  assert.equal(engine.listRuns().length, 1);
  assert.equal(requests.length, 1);
});

test("a simulated run is passed to the dispatcher and marked simulated in its results", async () => {
  const { dispatcher, requests } = recordingDispatcher();
  const { engine, startRun, settled, request } = await startHost(dispatcher);
  engine.registerWorkflow({ workflowId: "media", workflow });

  const started = await startRun("media", { input: { prompt: "test" }, mode: "simulated" });
  assert.equal(started.status, 202);
  assert.equal(started.body.mode, "simulated");
  const run = await settled(started.body.runId);
  assert.equal(run.mode, "simulated");
  assert.equal(run.simulated, true);
  assert.equal(requests[0]?.mode, "simulated");

  const results = await request("GET", `/v1/runs/${run.id}/results`);
  assert.equal(results.body.evidence, "simulated");
  assert.equal(results.body.outputs.variant.provenance.simulated, true);

  const real = await startRun("media", { mode: "real" });
  const realRun = await settled(real.body.runId);
  assert.equal(requests[1]?.mode, "real");
  assert.equal((await request("GET", `/v1/runs/${realRun.id}/results`)).body.evidence, "real");
});

test("a manual run leaves the trigger registry and trigger status unchanged", async () => {
  const { dispatcher, requests } = recordingDispatcher();
  const { engine, host, startRun, settled, request } = await startHost(dispatcher);
  host.activate({ workflowId: "media", workflow, deployment });
  const triggersBefore = engine.listTriggers();
  const statusBefore = await request("GET", "/v1/workflows/media/triggers");

  const started = await startRun("media", { input: { prompt: "manual" } });
  await settled(started.body.runId);

  assert.deepEqual(engine.listTriggers(), triggersBefore);
  assert.deepEqual(await request("GET", "/v1/workflows/media/triggers"), statusBefore);
  assert.equal(statusBefore.body.triggers[0].runCount, 0);
  // The manual trigger's frozen profile is not laid over the posted input.
  assert.deepEqual(requests[0]?.input, { prompt: "manual" });
  assert.equal(engine.listWorkflowVersions("media").length, 1);
});

test("a manual run needs the bearer token", async () => {
  const { dispatcher, requests } = recordingDispatcher();
  const { engine, startRun } = await startHost(dispatcher);
  engine.registerWorkflow({ workflowId: "media", workflow });

  assert.equal((await startRun("media", {}, "")).status, 401);
  assert.equal((await startRun("media", {}, "wrong-token")).status, 401);
  assert.equal(engine.listRuns().length, 0);
  assert.equal(requests.length, 0);
});

test("an unknown workflow or version is 404 and invalid options are 400", async () => {
  const { dispatcher, requests } = recordingDispatcher();
  const { engine, startRun } = await startHost(dispatcher);
  engine.registerWorkflow({ workflowId: "media", workflow });

  assert.equal((await startRun("missing", { input: {} })).status, 404);
  assert.equal((await startRun("media", { workflowVersion: 2 })).status, 404);
  for (const body of [
    { maxWorkers: 0 },
    { maxWorkers: 1.5 },
    { maxWorkers: "4" },
    { mode: "dry-run" },
    { input: ["not", "a", "record"] },
    { input: { value: "ok" }, workflowVersion: "1" },
  ]) {
    assert.equal((await startRun("media", body)).status, 400, JSON.stringify(body));
  }
  assert.equal(engine.listRuns().length, 0);
  assert.equal(requests.length, 0);
});

test("a manual run uses the activated version, not merely the latest one", async () => {
  const { dispatcher, requests } = recordingDispatcher();
  const { engine, host, startRun, settled } = await startHost(dispatcher);
  const changed: ExecutableWorkflow = {
    ...workflow,
    nodes: workflow.nodes.map((node) =>
      node.id === "generate" ? { ...node, label: "Generate v2" } : node,
    ),
  };
  host.activate({ workflowId: "media", workflow, deployment });
  host.activate({ workflowId: "media", workflow: changed, deployment });
  host.activate({ workflowId: "media", workflow, deployment });
  assert.equal(engine.listWorkflowVersions("media").length, 2);

  const started = await startRun("media", {});
  assert.equal(started.body.workflowVersion, 1);
  await settled(started.body.runId);
  assert.equal(requests[0]?.workflow.nodes[0]?.label, undefined);

  const pinned = await startRun("media", { workflowVersion: 2 });
  assert.equal(pinned.body.workflowVersion, 2);
});

test("recovery re-sends mode, maxWorkers and freshly read artifact bytes", async () => {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-manual-runs-"));
  directories.push(directory);
  const stores = () => ({
    store: createFileWorkflowEngineStore(join(directory, "state.json")),
    artifacts: createFileWorkflowArtifactStore(join(directory, "artifacts")),
  });

  const first = recordingDispatcher();
  const before = createWorkflowEngine({ dispatcher: first.dispatcher, ...stores() });
  before.registerWorkflow({ workflowId: "media", workflow });
  const produced = await before.startRun({ workflowId: "media" });
  const artifact = produced.artifacts?.[0];
  assert.ok(artifact);

  // The first dispatch attempt is refused before delivery, so the run stays retryable.
  const refusing = createWorkflowEngine({
    dispatcher: {
      async dispatch() {
        throw new WorkflowDispatchError("runner offline", "not-dispatched");
      },
    },
    ...stores(),
  });
  const { run, completion } = refusing.submitRun({
    workflowId: "media",
    input: { image: artifact },
    mode: "simulated",
    maxWorkers: 1,
  });
  assert.equal(run.status, "running");
  assert.equal((await completion).status, "interrupted");

  const second = recordingDispatcher();
  const after = createWorkflowEngine({ dispatcher: second.dispatcher, ...stores() });
  const recovery = await after.recoverRuns();
  assert.equal(recovery.recovered.length, 1);
  assert.equal(recovery.recovered[0]?.simulated, true);
  const request = second.requests[0];
  assert.equal(request?.mode, "simulated");
  assert.equal(request?.maxWorkers, 1);
  assert.deepEqual([...((request?.input?.image as Uint8Array) ?? [])], [...variantBytes]);
});

test("a run whose input artifact disappeared before dispatch fails without dispatching", async () => {
  const { dispatcher, requests } = recordingDispatcher();
  let lost = false;
  const backing = new Map<string, { reference: WorkflowArtifactReference; bytes: Uint8Array }>();
  const artifacts: WorkflowArtifactStore = {
    saveArtifact: (reference, bytes) =>
      void backing.set(reference.artifactId, { reference, bytes }),
    getArtifact: (id) => backing.get(id)?.reference,
    readArtifact: (id) => (lost ? undefined : backing.get(id)?.bytes.slice()),
    listArtifacts: () => [...backing.values()].map((entry) => entry.reference),
  };
  const engine = createWorkflowEngine({ dispatcher, artifacts });
  engine.registerWorkflow({ workflowId: "media", workflow });
  const artifact = (await engine.startRun({ workflowId: "media" })).artifacts?.[0];

  // The bytes are present when the run is queued and gone by the time it dispatches.
  const original = artifacts.readArtifact;
  artifacts.readArtifact = (id) => {
    const bytes = original(id);
    lost = true;
    return bytes;
  };
  const run = await engine.startRun({ workflowId: "media", input: { image: artifact } });
  assert.equal(run.status, "failed");
  assert.equal(run.failureKind, "dispatch");
  assert.equal((run.error as { code: string }).code, "INVALID_WORKFLOW_RUN_REQUEST");
  assert.equal(requests.length, 1);
});
