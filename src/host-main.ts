/**
 * Local demo composition root for the connected Workflow Engine host (TECH-003).
 *
 *   WORKFLOW_ENGINE_HOST_TOKEN   bearer token (a random one is generated and printed if unset)
 *   WORKFLOW_ENGINE_HOST_PORT    port, default 8790
 *   WORKFLOW_ENGINE_HOST_ADDRESS bind address, default 127.0.0.1
 *   WORKFLOW_ENGINE_STATE_FILE   JSON store path; in-memory when unset
 *   WORKFLOW_ENGINE_ARTIFACT_DIR directory retaining run artifact bytes; `<state file>.artifacts`
 *                                with a state file, in-memory otherwise
 *   WORKFLOW_ENGINE_DISPATCHER   module exporting `createDispatcher()`, e.g. a two-line
 *                                workflow-runner wrapper; a demo echo dispatcher when unset
 *   WORKFLOW_ENGINE_ALLOWED_ORIGIN  CORS origin for the editor, default *
 */
import { randomBytes } from "node:crypto";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

import { createFileWorkflowArtifactStore } from "./artifact-file-store.js";
import { createInMemoryWorkflowArtifactStore } from "./artifacts.js";
import { createWorkflowEngineHost } from "./connected-host.js";
import { createWorkflowEngine } from "./engine.js";
import { createFileWorkflowEngineStore } from "./file-store.js";
import { createInMemoryWorkflowEngineStore } from "./memory-store.js";
import type { WorkflowRunDispatcher } from "./types.js";

const log = (message: string) => process.stdout.write(`[workflow-engine-host] ${message}\n`);

/** Succeeds at once and echoes its input; stands in for workflow-runner in the demo. */
const echoDispatcher: WorkflowRunDispatcher = {
  async dispatch(request) {
    log(`dispatch ${request.runId} (${request.workflow.order.length} nodes)`);
    return { status: "succeeded", output: { echo: request.input ?? {} } };
  },
};

async function loadDispatcher(specifier: string): Promise<WorkflowRunDispatcher> {
  const target =
    specifier.startsWith(".") || specifier.startsWith("/")
      ? pathToFileURL(resolve(specifier)).href
      : specifier;
  const module = (await import(target)) as { createDispatcher?: () => unknown };
  const dispatcher = await module.createDispatcher?.();
  if (
    typeof dispatcher !== "object" ||
    dispatcher === null ||
    typeof (dispatcher as WorkflowRunDispatcher).dispatch !== "function"
  ) {
    throw new Error(`${specifier} must export createDispatcher() returning { dispatch }.`);
  }
  return dispatcher as WorkflowRunDispatcher;
}

const env = process.env;
const token = env.WORKFLOW_ENGINE_HOST_TOKEN || randomBytes(24).toString("base64url");
const dispatcher = env.WORKFLOW_ENGINE_DISPATCHER
  ? await loadDispatcher(env.WORKFLOW_ENGINE_DISPATCHER)
  : echoDispatcher;
const store = env.WORKFLOW_ENGINE_STATE_FILE
  ? createFileWorkflowEngineStore(env.WORKFLOW_ENGINE_STATE_FILE)
  : createInMemoryWorkflowEngineStore();
const artifactDirectory =
  env.WORKFLOW_ENGINE_ARTIFACT_DIR ||
  (env.WORKFLOW_ENGINE_STATE_FILE ? `${env.WORKFLOW_ENGINE_STATE_FILE}.artifacts` : undefined);
const artifacts = artifactDirectory
  ? createFileWorkflowArtifactStore(artifactDirectory)
  : createInMemoryWorkflowArtifactStore();
const engine = createWorkflowEngine({ dispatcher, store, artifacts });
const host = createWorkflowEngineHost({
  engine,
  token,
  ...(env.WORKFLOW_ENGINE_ALLOWED_ORIGIN
    ? { allowedOrigin: env.WORKFLOW_ENGINE_ALLOWED_ORIGIN }
    : {}),
  onError: (error) => log(`error: ${error instanceof Error ? error.message : String(error)}`),
});

const recovery = await engine.recoverRuns();
if (recovery.recovered.length || recovery.ambiguous.length) {
  log(
    `recovered ${recovery.recovered.length} run(s); ${recovery.ambiguous.length} need manual review`,
  );
}

const server = await host.listen({
  port: Number(env.WORKFLOW_ENGINE_HOST_PORT ?? 8790),
  hostname: env.WORKFLOW_ENGINE_HOST_ADDRESS ?? "127.0.0.1",
});
host.ticker.start();
log(`listening on ${server.url}`);
log(env.WORKFLOW_ENGINE_HOST_TOKEN ? "using WORKFLOW_ENGINE_HOST_TOKEN" : `token ${token}`);
log(
  env.WORKFLOW_ENGINE_DISPATCHER
    ? `dispatcher ${env.WORKFLOW_ENGINE_DISPATCHER}`
    : "echo dispatcher",
);

const shutdown = () => {
  host.ticker.stop();
  void server.close().then(() => process.exit(0));
};
process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);
