import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, test } from "node:test";

import {
  createFileWorkflowArtifactStore,
  createFileWorkflowEngineStore,
  createInMemoryWorkflowArtifactStore,
  createWorkflowEngine,
  createWorkflowEngineHost,
  WorkflowArtifactConflictError,
  type ExecutableWorkflow,
  type WorkflowArtifactReference,
  type WorkflowArtifactStore,
  type WorkflowEngineHostServer,
  type WorkflowEngineStore,
  type WorkflowRunDispatcher,
  type WorkflowRunResults,
} from "./index";

const token = "local-demo-token";
const png = { mode: "buffered", mediaType: "image/png" };

/** A compiled dataset + media workflow, as Workflow Editor compiles it (End node `result`). */
const workflow: ExecutableWorkflow = {
  format: "@moritzbrantner/workflow/compiled",
  version: 1,
  typeDeclarations: "type SalesRecord = { region: string; amountCents: number };",
  nodes: [
    {
      id: "load",
      kind: "data.load",
      outputs: [{ id: "records" }, { id: "count" }],
    },
    {
      id: "generate",
      kind: "media.generate",
      outputs: [{ id: "image", payload: png }, { id: "caption" }],
    },
    {
      id: "result",
      kind: "control.end",
      inputs: [
        { id: "records" },
        { id: "count" },
        { id: "variant", payload: png },
        { id: "caption" },
      ],
    },
  ],
  edges: [
    edge("e1", "load", "records", "result", "records"),
    edge("e2", "load", "count", "result", "count"),
    edge("e3", "generate", "image", "result", "variant"),
    edge("e4", "generate", "caption", "result", "caption"),
  ],
  order: ["load", "generate", "result"],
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

const records = [
  { region: "north", amountCents: 12000 },
  { region: "south", amountCents: 7550 },
];
const variantBytes = new Uint8Array([
  0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3, 4, 5, 6, 7, 8,
]);
const sha256 = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");

/**
 * Deterministic stand-in for Workflow Runner's dispatch result: `output` holds the End node's
 * named values with raw bytes for the binary port, `node.succeeded` events summarize the bytes as
 * `{ payload: "binary", byteLength }`, and `run.succeeded` repeats the raw output.
 */
function mediaDispatcher(options: { simulated?: boolean; extra?: Record<string, unknown> } = {}) {
  const dispatcher: WorkflowRunDispatcher = {
    async dispatch({ runId }) {
      const at = (second: number) => `2026-12-13T09:00:0${second}.000Z`;
      const output = {
        records,
        count: records.length,
        variant: variantBytes,
        caption: "Studio lighting variant",
        ...options.extra,
      };
      return {
        status: "succeeded",
        output,
        ...(options.simulated ? { simulated: true } : {}),
        events: [
          { type: "run.started", runId, timestamp: at(0) },
          {
            type: "node.succeeded",
            runId,
            nodeId: "load",
            attempt: 1,
            timestamp: at(1),
            outputs: { records, count: 2 },
          },
          {
            type: "node.succeeded",
            runId,
            nodeId: "generate",
            attempt: 2,
            timestamp: at(2),
            outputs: {
              image: { payload: "binary", byteLength: 16 },
              caption: "Studio lighting variant",
            },
          },
          { type: "run.succeeded", runId, timestamp: at(3), output },
        ],
      };
    },
  };
  return dispatcher;
}

const servers: WorkflowEngineHostServer[] = [];
const directories: string[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.close()));
  for (const directory of directories.splice(0))
    rmSync(directory, { recursive: true, force: true });
});

function temporaryDirectory() {
  const directory = mkdtempSync(join(tmpdir(), "workflow-engine-artifacts-"));
  directories.push(directory);
  return directory;
}

async function startHost(
  dispatcher: WorkflowRunDispatcher,
  stores: { store?: WorkflowEngineStore; artifacts?: WorkflowArtifactStore } = {},
) {
  let nextId = 1;
  const engine = createWorkflowEngine({
    dispatcher,
    ...stores,
    now: () => new Date("2026-12-13T09:00:05.000Z"),
    createId: () => `run-${nextId++}`,
  });
  const host = createWorkflowEngineHost({ engine, token });
  const server = await host.listen();
  servers.push(server);
  const get = (path: string, auth = token) =>
    fetch(`${server.url}${path}`, {
      headers: auth ? { authorization: `Bearer ${auth}` } : {},
    });
  const getJson = async (path: string) => {
    const response = await get(path);
    return { status: response.status, body: (await response.json()) as any };
  };
  return { engine, get, getJson };
}

function containsBinary(value: unknown): boolean {
  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) return true;
  if (typeof value !== "object" || value === null) return false;
  return Object.values(value).some(containsBinary);
}

test("results return typed outputs and artifact references; the download is the exact bytes", async () => {
  const { engine, get, getJson } = await startHost(mediaDispatcher());
  const definition = engine.registerWorkflow({ workflowId: "sales-media", workflow });
  const run = await engine.startRun({ workflowId: "sales-media" });
  assert.equal(run.status, "succeeded");

  // The persisted run record is JSON-safe: the file is a reference, never bytes.
  assert.equal(containsBinary(run), false);
  assert.deepEqual(JSON.parse(JSON.stringify(run)), run);

  const results = await getJson(`/v1/runs/${run.id}/results`);
  assert.equal(results.status, 200);
  const body = results.body as WorkflowRunResults;
  const variant = body.outputs.variant as WorkflowArtifactReference;
  assert.deepEqual(variant, {
    kind: "artifact",
    artifactId: variant.artifactId,
    mediaType: "image/png",
    byteLength: 16,
    sha256: sha256(variantBytes),
    name: "variant.png",
    provenance: {
      runId: "run-1",
      nodeId: "generate",
      portId: "image",
      attempt: 2,
      workflowId: "sales-media",
      workflowVersion: 1,
      workflowDigest: definition.digest,
      producedAt: "2026-12-13T09:00:02.000Z",
    },
  });
  assert.match(variant.artifactId, /^art-[0-9a-f]{32}$/u);
  assert.deepEqual(
    { ...body, outputs: { ...body.outputs, variant: "<reference>" }, events: "<events>" },
    {
      runId: "run-1",
      workflowId: "sales-media",
      workflowVersion: 1,
      workflowDigest: definition.digest,
      state: "succeeded",
      mode: "historical",
      evidence: "real",
      outputs: {
        records,
        count: 2,
        variant: "<reference>",
        caption: "Studio lighting variant",
      },
      artifacts: [variant],
      events: "<events>",
      finishedAt: "2026-12-13T09:00:05.000Z",
    },
  );
  // Runner summaries stay as they are; the raw output repeated in run.succeeded is a reference.
  assert.deepEqual(body.events?.[2], {
    type: "node.succeeded",
    runId: "run-1",
    nodeId: "generate",
    attempt: 2,
    timestamp: "2026-12-13T09:00:02.000Z",
    outputs: { image: { payload: "binary", byteLength: 16 }, caption: "Studio lighting variant" },
  });
  assert.deepEqual((body.events![3] as { output: unknown }).output, body.outputs);

  // The plain run route serves the same JSON-safe record.
  assert.deepEqual((await getJson(`/v1/runs/${run.id}`)).body, run);
  assert.deepEqual((await getJson("/v1/artifacts")).body, { artifacts: [variant] });

  const download = await get(`/v1/artifacts/${variant.artifactId}`);
  assert.equal(download.status, 200);
  assert.equal(download.headers.get("content-type"), "image/png");
  assert.equal(download.headers.get("content-length"), "16");
  assert.equal(download.headers.get("x-artifact-sha256"), variant.sha256);
  assert.equal(download.headers.get("content-disposition"), 'attachment; filename="variant.png"');
  const bytes = new Uint8Array(await download.arrayBuffer());
  assert.equal(bytes.byteLength, variant.byteLength);
  assert.equal(sha256(bytes), variant.sha256);
  assert.deepEqual(bytes, variantBytes);
});

test("artifact and result routes need the token and report unknown ids", async () => {
  const { engine, get, getJson } = await startHost(mediaDispatcher());
  engine.registerWorkflow({ workflowId: "sales-media", workflow });
  const run = await engine.startRun({ workflowId: "sales-media" });
  const { artifactId } = run.artifacts![0]!;

  for (const path of [
    `/v1/artifacts/${artifactId}`,
    `/v1/runs/${run.id}/results`,
    "/v1/artifacts",
  ]) {
    assert.equal((await get(path, "")).status, 401, path);
    assert.equal((await get(path, "wrong-token")).status, 401, path);
  }
  assert.equal((await getJson("/v1/artifacts/art-missing")).status, 404);
  assert.equal((await getJson("/v1/artifacts/..%2Fsecret")).status, 404);
  assert.equal((await getJson("/v1/runs/run-missing/results")).status, 404);
});

test("a simulated run and its artifacts are labelled simulated", async () => {
  const { engine, getJson } = await startHost(mediaDispatcher({ simulated: true }));
  engine.registerWorkflow({ workflowId: "sales-media", workflow });
  const run = await engine.startRun({ workflowId: "sales-media" });
  assert.equal(run.simulated, true);

  const { body } = await getJson(`/v1/runs/${run.id}/results`);
  assert.equal(body.evidence, "simulated");
  assert.equal(body.outputs.variant.provenance.simulated, true);
  assert.equal(body.artifacts[0].provenance.simulated, true);
});

test("a result that is not JSON-safe beside its bytes is parked and retains nothing", async () => {
  const artifacts = createInMemoryWorkflowArtifactStore();
  const { engine } = await startHost(mediaDispatcher({ extra: { when: new Date(0) } }), {
    artifacts,
  });
  engine.registerWorkflow({ workflowId: "sales-media", workflow });
  const run = await engine.startRun({ workflowId: "sales-media" });
  assert.equal(run.status, "interrupted");
  assert.equal(run.recoveryDisposition, "manual");
  assert.equal(run.artifacts, undefined);
  assert.deepEqual(artifacts.listArtifacts(), []);
});

test("a binary output without a declared media type is retained as octet-stream", async () => {
  const bytes = new Uint8Array([1, 2, 3]);
  const engine = createWorkflowEngine({
    dispatcher: { dispatch: async () => ({ status: "succeeded", output: bytes.buffer }) },
    createId: () => "run-bytes",
  });
  engine.registerWorkflow({
    workflowId: "bytes",
    workflow: {
      format: "@moritzbrantner/workflow/compiled",
      version: 1,
      nodes: [{ id: "make", kind: "custom.bytes" }],
      edges: [],
      order: ["make"],
    },
  });
  await engine.startRun({ workflowId: "bytes" });
  const results = engine.getRunResults("run-bytes")!;
  const reference = results.outputs.result as WorkflowArtifactReference;
  assert.equal(reference.mediaType, "application/octet-stream");
  assert.equal(reference.name, "result.bin");
  assert.deepEqual(
    { nodeId: reference.provenance.nodeId, portId: reference.provenance.portId },
    { nodeId: "make", portId: "result" },
  );
  assert.deepEqual(engine.readArtifact(reference.artifactId)?.bytes, bytes);
});

test("the file artifact store keeps exact bytes and references across a restart", async () => {
  const directory = temporaryDirectory();
  const stateFile = join(directory, "state.json");
  const artifactDirectory = join(directory, "artifacts");
  const first = await startHost(mediaDispatcher(), {
    store: createFileWorkflowEngineStore(stateFile),
    artifacts: createFileWorkflowArtifactStore(artifactDirectory),
  });
  first.engine.registerWorkflow({ workflowId: "sales-media", workflow });
  const run = await first.engine.startRun({ workflowId: "sales-media" });
  const reference = run.artifacts![0]!;
  assert.deepEqual(readdirSync(artifactDirectory).sort(), [
    `${reference.artifactId}.bin`,
    `${reference.artifactId}.json`,
  ]);

  // A new host on the same state file and directory serves the same results and bytes.
  const restarted = await startHost(mediaDispatcher(), {
    store: createFileWorkflowEngineStore(stateFile),
    artifacts: createFileWorkflowArtifactStore(artifactDirectory),
  });
  const results = await restarted.getJson(`/v1/runs/${run.id}/results`);
  assert.deepEqual(results.body.outputs.variant, reference);
  const download = await restarted.get(`/v1/artifacts/${reference.artifactId}`);
  assert.deepEqual(new Uint8Array(await download.arrayBuffer()), variantBytes);

  // Bytes altered on disk are never served as the recorded artifact.
  writeFileSync(join(artifactDirectory, `${reference.artifactId}.bin`), new Uint8Array(16));
  assert.equal((await restarted.get(`/v1/artifacts/${reference.artifactId}`)).status, 500);
});

for (const [name, create] of [
  ["in-memory", () => createInMemoryWorkflowArtifactStore()],
  ["file", () => createFileWorkflowArtifactStore(temporaryDirectory())],
] as const) {
  test(`${name} artifact store saves idempotently and rejects mismatched content`, () => {
    const store = create();
    const bytes = new Uint8Array([7, 7, 7]);
    const reference: WorkflowArtifactReference = {
      kind: "artifact",
      artifactId: "art-sample",
      mediaType: "application/octet-stream",
      byteLength: 3,
      sha256: sha256(bytes),
      name: "sample.bin",
      provenance: {
        runId: "run-1",
        nodeId: "make",
        portId: "result",
        workflowId: "w",
        workflowVersion: 1,
        workflowDigest: "d",
        producedAt: "2026-12-13T09:00:00.000Z",
      },
    };
    store.saveArtifact(reference, bytes);
    store.saveArtifact(reference, bytes);
    assert.deepEqual(store.listArtifacts(), [reference]);
    assert.deepEqual(store.getArtifact("art-sample"), reference);
    assert.deepEqual(store.readArtifact("art-sample"), bytes);
    assert.equal(store.readArtifact("art-missing"), undefined);

    const other = new Uint8Array([8, 8, 8]);
    assert.throws(
      () => store.saveArtifact({ ...reference, sha256: sha256(other) }, other),
      WorkflowArtifactConflictError,
    );
    assert.throws(() => store.saveArtifact(reference, other), /does not match/u);
    assert.throws(
      () => store.saveArtifact({ ...reference, artifactId: "../escape" }, bytes),
      /Invalid workflow artifact id/u,
    );
  });
}
