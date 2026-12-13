# Workflow Engine Context

A **workflow definition** is an immutable registered copy of one compiled workflow. A changed digest creates a new monotonically increasing version; registering the same definition again is idempotent.

A **trigger** references a workflow and optionally pins a version. Unpinned triggers resolve the latest version when they fire. A trigger may carry frozen **trigger input values**; each run it starts receives them with the occurrence data (scheduled time, webhook request, manual caller input) laid over them, and occurrence fields win on a key collision.

A **run record** pins the exact workflow version and digest it dispatched, carries one stable idempotency key across dispatch attempts, and has monotonic lifecycle transitions. `interrupted` means a dispatch attempt ended without a trustworthy workflow result; only interruptions explicitly proven `not-dispatched` are automatically retryable. A persisted `running` record is treated as ambiguous during recovery and is not mutated or replayed automatically because a different engine instance may still own it. The engine supports manual, webhook, five-field UTC cron, and external **event** triggers (file arrival, repository event). A host adapter observes events and delivers them; the engine dispatches at most one run per (trigger, occurrence id).

A **dispatcher** is the engine/runner boundary. `workflow-runner` satisfies this interface structurally, so `workflow-engine` has no source or package dependency on the private runner repository.

A **durable store** is still an engine-owned adapter. The built-in file store is for restart-safe local/single-process deployments; distributed queue or worker semantics remain outside the store contract.

An **artifact** is a binary value from a succeeded run's output. The engine-owned **artifact store** retains its exact bytes beside the durable store; the run record keeps only a JSON-safe **artifact reference** (media type, size, SHA-256 and provenance: run, producing node and port, attempt, workflow version). A run is **simulated** when its dispatcher reports mocked operations, and its results and artifacts carry that label.

A **manual run** is one run a host starts directly with caller input, outside any trigger. Artifact references in its input reach the dispatcher as the retained bytes; it may be started in `simulated` mode and with a per-run `maxWorkers`, both passed to the dispatcher.
