# AGENTS.md

Apply the live coding-agent conventions for TypeScript, repository structure, dependencies, and testing.

## Boundary

`workflow-engine` owns immutable workflow registration/versioning, trigger definitions, run records, scheduling decisions, and dispatch to a runner-shaped interface.

It does not execute workflow nodes itself and must not import executor implementations. Keep the dependency on `workflow-runner` structural through `WorkflowRunDispatcher` so each repository remains independently developable in source mode.

Stores sit behind the engine-owned `WorkflowEngineStore` seam: an in-memory store and a single-host local JSON file store (`createFileWorkflowEngineStore`) are in scope, and every adapter must pass the shared store conformance tests. Database-backed stores, durable queues, distributed workers, authentication, and deployment are later concerns.

Cron matching is evaluated in UTC and follows standard five-field day-of-month/day-of-week OR semantics when both fields are restricted.

## Validation

Use `bun run verify` for the canonical repository check. Keep behavior tests colocated with the smallest source scope they exercise.

## ComfyUI orchestration boundary

ComfyUI is authoritative for a native media graph's internal inference queue and execution. Engine schedules **top-level** compiled workflows and dispatches opaque ComfyUI-backed operations through the existing runner-shaped interface; never import ComfyUI executors, persist ComfyUI model graphs as an alternate authority or replicate its per-node queue. Retain JSON-safe run records, versioned references and conservative recovery semantics. See the cross-repository `asset-tooling/docs/comfyui-first.md` decision.

## Design for reuse from the start

Build reusable solutions by default, even when the request names only one example. Before implementing, identify the underlying problem and a materially different next use case. Design the first implementation so both use the same entry point, core logic and validation. Reuse existing tools and contracts. Keep case-specific choices in data, configuration or small, replaceable strategies. Adding a related case should not require copying the workflow or rebuilding its foundations.

Exercise the shared path on both cases where feasible, document how to extend it and state any unverified limits. Avoid speculative frameworks. Only deliver a one-off, proof of concept or minimal prototype when the owner explicitly requests that scope.
