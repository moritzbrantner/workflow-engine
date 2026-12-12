import { createHash } from "node:crypto";

import { assertValidCron } from "./cron.js";
import { stableStringify } from "./digest.js";
import { assertEventTriggerFields } from "./events.js";
import { assertJsonSafe, clone } from "./json-value.js";
import type { WorkflowTrigger, WorkflowTriggerInput } from "./types.js";

export function normalizeTrigger(
  input: WorkflowTriggerInput,
  createId: () => string,
): WorkflowTrigger {
  const base = {
    id: input.id ?? createId(),
    workflowId: input.workflowId,
    ...(input.workflowVersion === undefined ? {} : { workflowVersion: input.workflowVersion }),
    enabled: input.enabled ?? true,
    ...(input.input === undefined ? {} : { input: frozenTriggerInput(input.input) }),
  };

  switch (input.type) {
    case "manual":
      return { ...base, type: "manual" };
    case "cron":
      assertValidCron(input.cron);
      return { ...base, type: "cron", cron: input.cron };
    case "webhook":
      if (!input.path.startsWith("/")) {
        throw new Error("Webhook trigger paths must start with '/'.");
      }
      return {
        ...base,
        type: "webhook",
        path: input.path,
        method: (input.method ?? "POST").toUpperCase(),
      };
    case "event":
      assertEventTriggerFields(input);
      return {
        ...base,
        type: "event",
        source: input.source,
        event: input.event,
        ...(input.filter === undefined ? {} : { filter: input.filter }),
      };
    default:
      throw new Error(
        `Trigger type "${String((input as { type?: unknown }).type)}" is not supported.`,
      );
  }
}

function frozenTriggerInput(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error("Trigger input must be a plain object of input values.");
  }
  assertJsonSafe(value, "trigger.input");
  return clone(value as Record<string, unknown>);
}

/**
 * The input a trigger's run is dispatched with: the trigger's frozen input values with the
 * occurrence data laid over them, so occurrence fields win on a key collision.
 */
export function triggerRunInput(
  trigger: WorkflowTrigger,
  occurrence: Record<string, unknown>,
): Record<string, unknown> {
  return { ...clone(trigger.input ?? {}), ...occurrence };
}

export function scheduledMinute(date: Date): string {
  const scheduledAt = new Date(date);
  scheduledAt.setUTCSeconds(0, 0);
  return scheduledAt.toISOString();
}

export function scheduleIdempotencyKey(triggerId: string, scheduledAt: string): string {
  const digest = createHash("sha256")
    .update(stableStringify({ triggerId, scheduledAt }))
    .digest("hex");
  return `schedule:${digest}`;
}
