# workflow-engine

Workflow orchestration service for versioned definitions, triggers, runs, scheduling, and runner dispatch.

## MVP

The engine stores immutable compiled workflow versions and run history behind a `WorkflowEngineStore`, supports manual, webhook, five-field UTC cron and external event (file arrival, repository) triggers, and dispatches runs through a small structural `WorkflowRunDispatcher` interface. It ships both an in-memory store and an atomic local JSON store for restart-safe single-process use.

`workflow-runner` satisfies that dispatcher interface directly, but this repository intentionally does not depend on it. The composition root can install/import both and wire them together:

```ts
import { createWorkflowEngine } from "@moritzbrantner/workflow-engine";
import { createWorkflowRunner } from "@moritzbrantner/workflow-runner";

const runner = createWorkflowRunner();
const engine = createWorkflowEngine({ dispatcher: runner });

const definition = engine.registerWorkflow({
  workflowId: "daily-report",
  workflow: compiledWorkflow,
});

engine.registerTrigger({
  type: "cron",
  workflowId: definition.workflowId,
  workflowVersion: definition.version,
  cron: "0 8 * * *",
});
```

### Trigger input values

A trigger may carry frozen input values, for example Workflow Editor's resolved input profile:

```ts
engine.registerTrigger({
  type: "cron",
  workflowId: "daily-report",
  cron: "0 8 * * *",
  input: { currency: "EUR", rows: 100 },
});
```

Each run the trigger starts is dispatched with these values and the occurrence data laid over them, in one flat object. The occurrence data wins when a key appears in both:

| Trigger   | Occurrence data                                                       | Run input for `{ currency: "EUR" }`                            |
| --------- | --------------------------------------------------------------------- | -------------------------------------------------------------- |
| `cron`    | `scheduledAt`, the UTC minute                                         | `{ currency: "EUR", scheduledAt: "2026-12-13T08:00:00.000Z" }` |
| `webhook` | `body` (when sent), `headers`, `query`                                | `{ currency: "EUR", body, headers, query }`                    |
| `manual`  | the input passed to `fireTrigger(triggerId, input)`                   | `{ currency: "EUR", ...input }`                                |
| `event`   | `event` (source, name, occurrence id, subject), `payload` (when sent) | `{ currency: "EUR", event, payload }`                          |

The run record stores exactly the input the dispatcher received. Values must be JSON-safe plain objects and are copied at registration, so re-registering the trigger with new values affects only later occurrences, and earlier run records keep their inputs. Trigger inputs are ordinary stored values: do not put secrets in them.

### Event triggers

An `event` trigger mirrors Workflow Editor's `event` trigger: a `source` (for example `file` or `repository`), an `event` name within it (for example `created` or `push`) and an optional `filter`.

```ts
engine.registerTrigger({
  type: "event",
  workflowId: "ingest",
  source: "file",
  event: "created",
  filter: "incoming/**/*.csv",
});

await engine.handleEvent({
  source: "file",
  event: "created",
  occurrenceId: "incoming/2026/sales.csv@1765616400000",
  subject: "incoming/2026/sales.csv",
  payload: { path: "incoming/2026/sales.csv", size: 1024 },
});
```

The engine does not watch a filesystem or a Git provider. A host adapter observes events and delivers each one through `engine.handleEvent(occurrence)`, or over HTTP through the connected host's `POST /v1/events`.

- **Matching:** `source` and `event` match exactly. The `filter` is a glob matched against the occurrence's `subject`: `*` and `?` stay within one `/` segment and `**` spans segments. Without a filter every occurrence of that source and event matches; with one, an occurrence without a `subject` does not.
- **Subjects:** a file adapter sends the arrived path relative to its watched root; a repository adapter sends the full ref, for example `refs/heads/main`.
- **Occurrence id:** the observer's stable id for the occurrence, for example a provider delivery id or a path with its modification time. Each trigger dispatches at most one run per occurrence id. The store admits one run per idempotency key (`event:` plus a digest of trigger id and occurrence id), so redelivering an occurrence dispatches nothing. This holds for concurrent deliveries, for other engines sharing the store, and after a restart with the file store. A new id for the same file is a new arrival.
- **Disabled triggers** never fire. An occurrence delivered while a trigger is disabled is not claimed for it.
- `handleEvent` claims and starts every matching run before awaiting any dispatch, then resolves with the runs this call started. It returns `[]` when nothing matched or every match already saw the occurrence.

The engine remains deliberately single-process by default. The store and dispatcher are explicit boundaries so queue-backed dispatch or another durable store can be added without changing workflow documents.

## Durable local store

```ts
import {
  createFileWorkflowEngineStore,
  createWorkflowEngine,
} from "@moritzbrantner/workflow-engine";

const store = createFileWorkflowEngineStore(".local/workflow-engine/state.json");
const engine = createWorkflowEngine({ dispatcher, store });
```

The file store keeps local JSON files beside the path it is given:

| File                                                                                          | Contents                                                                             |
| --------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `state.json`                                                                                  | definitions and triggers                                                             |
| `state.json.lock`                                                                             | present while one process changes the store                                          |
| `state.json.records/runs/<sha256 of the run id>.json`                                         | one run                                                                              |
| `state.json.records/run-keys/<sha256 of the idempotency key>.json`                            | the id of the run that holds the key                                                 |
| `state.json.records/schedule-claims/<sha256 of the JSON array [triggerId, scheduledAt]>.json` | one claimed occurrence, with the id of its run when it was claimed together with one |

- **Cost:** reading or saving one run, claiming an occurrence, and reading definitions or triggers touch a fixed number of files. They do not slow down as runs accumulate. `listRuns()`, and with it `recoverRuns()` and `listPendingTasks()`, reads every run file.
- **Growth:** nothing removes finished runs. A scheduled run leaves three files: the run, its key and its claim.
- **Interrupted writes:** every file is written to a temporary file and renamed into place. A change that needs several files writes the run file last, and a key or claim that names a run counts only when that run exists. A writer that dies halfway leaves nothing a reader takes for stored. Its `.tmp` files are ignored and stay until someone deletes them. The files are not flushed to disk with `fsync`, so this covers a killed process, not a power failure.
- **Damaged files:** a run file that is not valid JSON fails every call that reads it, and the error names the file. Other runs stay readable through `getRun`.
- **Older stores:** a `state.json` written before the run files existed holds everything in one file and is rejected as an unsupported schema. There is no migration: start with a new path.

`bun run bench:file-store` times the store's calls against a history of finished runs.

Mutations are serialized through the lock file. Workflow-version reservation is conflict-aware, schedule claims survive restart, run identity is immutable, and terminal run states cannot regress. Lock ownership (the holder's pid, its Linux process start time, and a unique token) is published atomically. A lock whose holder process is gone, or whose pid now belongs to a different process incarnation, is reclaimed through an exclusive per-instance reclaim marker, so concurrent reclaimers can never remove a replacement lock.

Stored values must be JSON-safe so every store returns exactly what was saved: run input/context passed to `startRun` and dispatcher results may only contain plain objects, dense arrays, strings, booleans, `null`, and finite numbers. Non-JSON input is rejected with `WorkflowValueNotJsonSafeError`. Binary values in a succeeded output are the one exception: they are retained in the artifact store and recorded as references (see [Run results and artifacts](#run-results-and-artifacts)). Any other dispatcher result that is not JSON-safe is recorded as an `interrupted` run with `recoveryDisposition: "manual"` and a diagnostic instead of being altered or replayed.

Every logical run has an idempotency key. Dispatcher failures explicitly classified as `not-dispatched` can be recovered with the same run ID/key:

```ts
const recovery = await engine.recoverRuns();
console.log(recovery.recovered, recovery.ambiguous);
```

An unclassified dispatcher exception becomes `interrupted` with `manual` disposition and is not replayed automatically. A persisted `running` record is also reported through `recovery.ambiguous`, but recovery leaves it unchanged because another engine instance may still own the active dispatch. A dispatcher adapter that knows delivery never occurred may throw `WorkflowDispatchError(message, "not-dispatched")` to make that interruption retryable.

Cron scheduling commits the occurrence claim and its initial queued run in one store transaction, so a process cannot durably claim a minute without leaving a recoverable run. Dispatch/recovery similarly uses an atomic store claim before invoking the dispatcher, preventing two engine instances from executing the same queued run concurrently.

Scheduled occurrences may overlap (TECH-002). `tick()` claims and starts every matching occurrence synchronously, then resolves once those dispatches finish. A host should therefore call `tick()` for each minute **without awaiting earlier ticks**: a long-running occurrence must not delay the next one. Each occurrence gets its own run ID, idempotency key and pinned workflow version, and re-observing a minute, on any engine instance sharing the store or after a restart, never dispatches it twice. `src/cron-overlap.test.ts` proves this with an unresolved first run, using both the in-memory and the file store.

## Connected host for Workflow Editor

`createWorkflowEngineHost({ engine, token })` serves the engine over HTTP to Workflow Editor's connected-host interface (TECH-003). It also runs its own schedule ticker, which observes the clock every few seconds and never waits for earlier dispatches, so overlapping occurrences behave as TECH-002 requires. The engine and its dispatcher come from the composition root, so this package still does not depend on `workflow-runner`.

Run the local demo:

```sh
WORKFLOW_ENGINE_HOST_TOKEN=dev-token bun run host
```

Configure it with these environment variables:

| Variable                         | Default                    | Meaning                                                                        |
| -------------------------------- | -------------------------- | ------------------------------------------------------------------------------ |
| `WORKFLOW_ENGINE_HOST_TOKEN`     | random, printed at startup | Bearer token for every API, webhook and event request                          |
| `WORKFLOW_ENGINE_HOST_PORT`      | `8790`                     | Port                                                                           |
| `WORKFLOW_ENGINE_HOST_ADDRESS`   | `127.0.0.1`                | Bind address                                                                   |
| `WORKFLOW_ENGINE_STATE_FILE`     | in-memory                  | Path of the durable JSON store                                                 |
| `WORKFLOW_ENGINE_ARTIFACT_DIR`   | see below                  | Directory that retains run artifact bytes                                      |
| `WORKFLOW_ENGINE_DISPATCHER`     | echo dispatcher            | Module exporting `createDispatcher()` that returns a `{ dispatch }` dispatcher |
| `WORKFLOW_ENGINE_ALLOWED_ORIGIN` | `*`                        | CORS origin of the browser-hosted editor                                       |

To run workflows for real, point `WORKFLOW_ENGINE_DISPATCHER` at a small wrapper in your composition root:

```ts
// runner-dispatcher.ts
import { createWorkflowRunner } from "@moritzbrantner/workflow-runner";
export const createDispatcher = () => createWorkflowRunner();
```

Every route except `GET /v1/health` and the CORS preflight needs `Authorization: Bearer <token>`:

| Route                                         | Body / result                                                                                                                                                                                                                                                                                                                          |
| --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `PUT /v1/workflows/:workflowId/activation`    | Body `{ workflow, deployment }`: the compiled workflow and the editor's `workflow-editor.trigger-deployment` descriptor. Returns `{ workflowId, workflowVersion, workflowDigest, triggers }`                                                                                                                                           |
| `POST /v1/workflows/:workflowId/versions`     | Body `{ workflow }`: the compiled workflow. Registers it as a version without touching triggers or the activation; see [Registering a version for test runs](#registering-a-version-for-test-runs). `201 { workflowId, workflowVersion, workflowDigest, created: true }` for a new digest, `200` with `created: false` for a known one |
| `GET /v1/workflows/:workflowId/triggers`      | The same shape for the last activation; `triggers` is `[]` before any activation                                                                                                                                                                                                                                                       |
| `<METHOD> /v1/webhooks/<trigger path>`        | `202 { runs: [{ runId, workflowId, triggerId }] }` without waiting for the runs to finish; `404` when no enabled trigger matches                                                                                                                                                                                                       |
| `POST /v1/events`                             | JSON body `{ source, event, occurrenceId, subject?, payload? }` from a host adapter. `202 { runs: [{ runId, workflowId, triggerId }] }` without waiting; `runs` is `[]` when nothing matched or the occurrence was already delivered; `400` for a malformed event                                                                      |
| `POST /v1/workflows/:workflowId/runs`         | JSON body `{ input?, mode?, maxWorkers?, workflowVersion? }`. Starts one run with these inputs and answers `202 { runId, workflowId, workflowVersion, mode }` without waiting; see [Manual runs with inputs](#manual-runs-with-inputs)                                                                                                 |
| `GET /v1/runs/:runId`                         | The run record                                                                                                                                                                                                                                                                                                                         |
| `GET /v1/runs/:runId/results`                 | Named outputs and artifact references in the editor's run-snapshot shape; see [Run results and artifacts](#run-results-and-artifacts)                                                                                                                                                                                                  |
| `GET /v1/runs/:runId/live`                    | Live status in the editor's `WorkflowEngineLiveRunStatus` shape: `{ runId, workflowId, workflowVersion, status, nodes, observations, live }`. `live: true` while this host dispatches the run; otherwise read from the record, with a waiting run's task node `suspended`; see [Live run status](#live-run-status)                     |
| `GET /v1/tasks?workflowId=&runId=`            | `{ tasks: [{ runId, workflowId, workflowVersion, nodeId, taskId, humanTask?, request?, since }] }`: pending human tasks, oldest first, optionally narrowed to one workflow and/or run; see [Human task waits](#human-task-waits)                                                                                                       |
| `POST /v1/runs/:runId/tasks/:taskId/response` | JSON body is the response: `{ decision: "approved" \| "rejected", comment? }` or `{ value, comment? }`. `202 { runId, taskId, workflowId, workflowVersion, status: "running" }` once the same run resumes, without waiting; `409` for a stale or duplicate response, `400 { problems }` for an invalid one, `404` for an unknown run   |
| `GET /v1/artifacts`                           | `{ artifacts: [reference, ...] }`: every retained artifact, oldest first, for the editor's `artifactAccess.available`                                                                                                                                                                                                                  |
| `GET /v1/artifacts/:artifactId`               | The exact retained bytes with the artifact's `content-type`, `content-length`, `x-artifact-sha256` and `content-disposition`; `404` for an unknown id                                                                                                                                                                                  |

Each entry in `triggers` has Workflow Editor's `WorkflowEditorTriggerStatus` shape: `triggerId`, `state` (`active`, `inactive`, `unsupported` or `failed`), plus `runCount`, `lastRunId`, `lastOccurrenceAt` and `message` when known.

Activation behaves like this:

- It registers the workflow (a changed digest becomes a new version) and pins every trigger to that version.
- Engine trigger ids are namespaced as `<workflowId>:<triggerId>`.
- A trigger the new deployment drops, or one that fails to register, is disabled.
- `event` triggers (file arrival, repository event) of any source are registered. A host adapter delivers their occurrences through `POST /v1/events` (see [Event triggers](#event-triggers)). The demo host does not watch a directory or a Git provider itself.
- Each deployment entry's frozen `input` is registered with its trigger, so every run the trigger starts receives it (see [Trigger input values](#trigger-input-values)). Re-activating with changed values affects only later occurrences.
- Trigger status reflects activations since the host started. After a restart, activate again; triggers in a file store keep firing meanwhile.
- Webhook paths are global, so two workflows on the same path both fire. Webhook headers reach run input without credential headers.

## Registering a version for test runs

`POST /v1/workflows/:workflowId/versions` with `{ workflow }` registers a compiled workflow as a version and does nothing else. Workflow Editor's Test action uses it to run the open document without making it live: it registers the compiled document, then starts `POST /v1/workflows/:workflowId/runs` with the returned `workflowVersion`.

- Registration is idempotent by digest. A new digest becomes the next version (`201`, `created: true`); a digest already registered returns its existing version (`200`, `created: false`), even when that is not the latest version.
- Trigger registrations, their enabled state and pinned versions stay unchanged, so live schedules, webhooks and events keep firing on the activated version. The activation record and `GET .../triggers` are unchanged too.
- A manual run without `workflowVersion` still uses the last activation's version. Before any activation it uses the latest registered version, which may be a version registered here.
- A later activation of the same design reuses the registered version.
- The host answers `400` for a missing or malformed `workflow` (with `diagnostics` when the compiled workflow is invalid) or workflow id, and `401` without the bearer token.

In code, `host.registerVersion({ workflowId, workflow })` does the same.

## Manual runs with inputs

`POST /v1/workflows/:workflowId/runs` starts one run of a registered workflow with the caller's input values. It serves Workflow Editor's Inputs panel "Run with these inputs" and its real and isolated Test runs. The body is optional JSON:

| Field             | Meaning                                                                                                                                                                                          |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `input`           | JSON object of typed input values, as the run's `input`. Artifact references may appear at any depth                                                                                             |
| `mode`            | `real` or `simulated`. A `simulated` run is labelled simulated from the start: the record has `simulated: true` and its results report `evidence: "simulated"`. Without `mode` the run is `real` |
| `maxWorkers`      | Positive whole number of simultaneous node executions for this run (Workflow Runner TECH-012)                                                                                                    |
| `workflowVersion` | Pins a registered version. Otherwise the run uses the version of the last activation since the host started, or else the latest registered version                                               |

The answer is `202 { runId, workflowId, workflowVersion, mode }` once the run is persisted and its dispatch has begun. Follow it with `GET /v1/runs/:runId/results`. The host answers `404` for an unregistered workflow or version, and `400` for a malformed body, an invalid option, or an artifact reference it cannot resolve (with the input `path`).

A manual run never registers or activates a workflow and never fires or changes a trigger. It has no `triggerId`, so trigger `runCount` and `lastRunId` are unchanged, and no trigger's frozen input profile is laid over the posted input.

**Artifact inputs.** Any input value shaped like a retained artifact reference (`{ kind: "artifact", artifactId, provenance, ... }`, the editor's `WorkflowExecutionArtifact`) reaches the dispatcher as the exact retained bytes, a `Uint8Array`. A real Workflow Runner behind `host-main` therefore receives the file itself. The engine resolves the references:

- When the run is queued, it refuses an unknown artifact, or one whose `sha256` or `byteLength` differs from the retained artifact, so no run is created.
- On every dispatch attempt (also after recovery), it reads the bytes again from the artifact store and checks their SHA-256. If they disappeared or changed meanwhile, the run fails with `failureKind: "dispatch"` and code `INVALID_WORKFLOW_RUN_REQUEST` without calling the dispatcher.
- The run record keeps the JSON-safe references, never the bytes.

The same resolution applies to every run the engine dispatches, so a trigger's frozen input profile can also carry artifact references.

**Mode and workers reach the dispatcher.** The run record keeps `mode` and `maxWorkers`, and every dispatch attempt passes them as `WorkflowRunDispatchRequest.mode` and `.maxWorkers`. Workflow Runner already honours `maxWorkers`. Running mocked operations for `mode: "simulated"` is the dispatcher's job; the engine only labels the run.

In code, `engine.submitRun(input)` does the same: it validates and persists the queued run, begins dispatching it and returns `{ run, completion }` at once. `engine.startRun(input)` accepts the same `mode` and `maxWorkers` and awaits the dispatch.

## Run results and artifacts

Workflow Runner returns a succeeded run's End node values as `output`, with raw `Uint8Array`s for binary ports. Its `node.succeeded` events summarize those bytes as `{ payload: "binary", byteLength }`. Before the run record is saved, the engine copies every binary value of `output` (`Uint8Array`, any typed array or `ArrayBuffer`) into an engine-owned **artifact store**. It replaces the value with a JSON-safe reference. The run record, its events and the store never hold raw bytes:

```json
{
  "kind": "artifact",
  "artifactId": "art-6c8fb474d7a356d8179d0a848b324524",
  "mediaType": "image/png",
  "byteLength": 16,
  "sha256": "<lowercase hex>",
  "name": "variant.png",
  "provenance": {
    "runId": "run-1",
    "nodeId": "generate",
    "portId": "image",
    "attempt": 1,
    "workflowId": "sales-media",
    "workflowVersion": 1,
    "workflowDigest": "<digest>",
    "producedAt": "2026-12-13T09:00:02.000Z"
  }
}
```

This is Workflow Editor's `WorkflowExecutionArtifact`. The fields come from these sources:

- **Provenance** follows the compiled workflow. An End node output resolves to the node and port wired into it. `attempt` and `producedAt` come from that node's last `node.succeeded` event.
- **`mediaType`** is the End port's, or else the producing port's, concrete `payload.mediaType`. Without one it is `application/octet-stream`.
- **The run record** lists the run's references in `artifacts`. Runner's `run.succeeded` event repeats the output, and there the same reference replaces the bytes.
- **A failed save** happens when the rest of the output is not JSON-safe or the artifact store throws. Then nothing is retained, and the run becomes `interrupted` with `manual` disposition.

A dispatcher that ran mocked operations, such as an isolated test run (Workflow Editor Decision Atlas 5.17), returns `simulated: true` beside its result. The run record then gets `simulated: true`, the results report `evidence: "simulated"`, and each artifact's provenance carries `simulated: true`.

`GET /v1/runs/:runId/results` (or `engine.getRunResults(runId)`) returns:

| Field                                                      | Meaning                                                                                                                                                                |
| ---------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `runId`, `workflowId`, `workflowVersion`, `workflowDigest` | Run identity                                                                                                                                                           |
| `state`                                                    | The run status                                                                                                                                                         |
| `mode`                                                     | `historical` once the run is `succeeded`, `failed`, `cancelled` or `interrupted`; otherwise `live`                                                                     |
| `evidence`                                                 | `real`, or `simulated` for a simulated run                                                                                                                             |
| `outputs`                                                  | Named outputs keyed by End port id, with file outputs as references. An output that is not a record (one terminal value) is `{ result }`. Empty until the run succeeds |
| `artifacts`                                                | Every reference the run retained                                                                                                                                       |
| `events`, `error`, `finishedAt`                            | When present, for the editor's `createWorkflowExecutionSnapshotFromRunnerEvents`                                                                                       |

The editor's HTTP adapter builds its `WorkflowExecutionSnapshot` from `outputs`, `evidence`, `state`, `mode` and the events. Its `artifactAccess` maps like this:

- `read(artifact)` fetches `GET /v1/artifacts/:artifactId` with the bearer token. The editor then checks `byteLength` and `sha256` before saving the file.
- `available` comes from `GET /v1/artifacts`.

The host also recomputes the hash before serving the bytes. If the retained bytes no longer match the reference, it answers `500` rather than serving them.

The artifact store sits beside `WorkflowEngineStore`. Pass one as `createWorkflowEngine({ artifacts })`:

- `createInMemoryWorkflowArtifactStore()` is the default.
- `createFileWorkflowArtifactStore(directory)` writes `<artifactId>.bin` (the bytes) and then `<artifactId>.json` (the reference), each atomically. A listed reference therefore always has its bytes.

Saving an id again with the same hash does nothing; different content throws `WorkflowArtifactConflictError`. Pair a durable run store with a durable artifact store. The demo host uses `WORKFLOW_ENGINE_ARTIFACT_DIR`, which defaults to `<WORKFLOW_ENGINE_STATE_FILE>.artifacts` when a state file is set and to memory otherwise. Retention has no size limit or expiry yet.

## Roadmap

See [ROADMAP.md](./ROADMAP.md) for the next implementation slices and boundary constraints.

## Development

```sh
bun install
bun run verify
```

## Live run status

A dispatcher can report lifecycle events while a run executes. `dispatch(request, observer)` receives an optional second argument `{ onEvent(event) }`; the request itself stays plain data. Dispatchers that ignore the observer keep working unchanged. Events are structural, for example Runner's `node.started`, `node.succeeded`, `node.failed`, `node.skipped`, `node.retrying` and `node.suspended`, with `nodeId`, `attempt` and `timestamp`.

A connected host reads the current progress with these calls:

- `engine.getLiveRun(runId)` returns the run's identity (run, workflow and version), `status: "running"`, and one entry per node with its current state, attempt and update time.
- `engine.observeRun(runId, listener)` calls the listener on every change, and once more with the persisted terminal status. Listener errors never affect the run.

A run that resumes after a wait starts its live status with the node states it had recorded before the wait.

Live status is ephemeral and bounded:

- It is held in memory only, with one entry per node.
- Event payloads such as outputs are never retained.
- It is never written to the store.
- It is dropped once the terminal run record is persisted.

After a restart, only the durable run records and their recovery state remain.

The connected host serves this status at `GET /v1/runs/:runId/live`, which you can poll. While the host dispatches the run, it answers with the live status and `live: true`. Otherwise it answers `live: false` with the persisted status (`queued`, `waiting`, `succeeded` and so on) and the node states replayed from the record's events; a waiting run shows its task's node as `suspended`. Server-Sent Events are not offered yet.

## Human task waits

A dispatcher may return `{ status: "suspended", checkpoint }` (Runner #30 format). The engine then stores the run as `waiting`, with a `waiting` record holding:

- the node and task ID;
- the waiting node's compiled `humanTask` contract (workflow-editor #105);
- the task request;
- the JSON-safe checkpoint.

The runner is not kept active while the run waits.

- **Pending tasks:** `engine.listPendingTasks()` lists open tasks, and they survive a restart with the file store.
- **Responding:** `engine.respondToTask({ runId, taskId, response })` takes a response the host has already authorized, and the engine validates it:
  - structurally: approval needs `{ decision: "approved" | "rejected" }`, input needs `{ value }`, plus an optional text `comment` and a JSON payload;
  - with the optional `validateHumanTaskResponse` engine option, for example workflow-editor's `validateWorkflowEditorHumanTaskResponse` with the workflow's `typeDeclarations`.
- **Resuming:** the engine then atomically claims the task and dispatches `{ resume: { checkpoint, response } }` for the **same run** (same run ID, workflow version, digest and idempotency key).
- **Events across a wait:** a resumed dispatch reports only the events since the resumption. The engine appends them to the events recorded before the wait, so the record holds the run's whole history in order, for example `run.started … node.suspended, run.suspended, run.resumed, node.started … run.succeeded`. Results, live status and artifact provenance (`attempt`, `producedAt`) are read from that whole list. The kept `run.suspended` events still carry their checkpoint.
- **Stale responses:** duplicate or concurrent responses throw `WorkflowTaskNotPendingError` and never dispatch a second continuation.
- **Invalid responses:** these throw `WorkflowTaskResponseInvalidError` and leave the task waiting.
- **Undelivered responses:** when the dispatcher reports the continuation as `not-dispatched`, the run returns to `waiting` with its checkpoint and the dispatch `error`, and the task can be answered again. Completed nodes never run twice.
- **Recovery:** waiting runs are never recovered or redispatched automatically.
- **Without waiting:** `engine.submitTaskResponse(input)` validates and claims the same way, but throws synchronously and returns `{ run, completion }` as soon as the continuation has begun.

Over the connected host, `GET /v1/tasks` lists pending tasks and `POST /v1/runs/:runId/tasks/:taskId/response` answers one. The host's bearer token is the only authorization: anyone holding it may answer any task. A response answers `202` once the run resumes, `409` when the task is stale or already answered, and `400` with `problems` when validation fails.
