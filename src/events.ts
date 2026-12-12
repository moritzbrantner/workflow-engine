import { createHash } from "node:crypto";

import { stableStringify } from "./digest.js";
import { assertJsonSafe, clone } from "./json-value.js";
import type { EventWorkflowTrigger, WorkflowEventOccurrence } from "./types.js";

/** Same rule as Workflow Editor's event source and event name validation. */
const eventName = /^[A-Za-z][A-Za-z0-9._:-]*$/u;

export function assertEventTriggerFields(input: {
  source: unknown;
  event: unknown;
  filter?: unknown;
}): void {
  if (typeof input.source !== "string" || !eventName.test(input.source)) {
    throw new Error(
      `Event source "${String(input.source)}" must start with a letter and use letters, digits, ".", "_", ":" or "-".`,
    );
  }
  if (typeof input.event !== "string" || !eventName.test(input.event)) {
    throw new Error(
      `Event name "${String(input.event)}" must start with a letter and use letters, digits, ".", "_", ":" or "-".`,
    );
  }
  if (input.filter !== undefined && (typeof input.filter !== "string" || !input.filter)) {
    throw new Error("Event trigger filters must be non-empty strings.");
  }
}

function nonEmptyString(value: unknown, name: string): string {
  if (typeof value !== "string" || !value) {
    throw new Error(`Event ${name} must be a non-empty string.`);
  }
  return value;
}

/** Checks an observed event and returns a JSON-safe copy of it. */
export function normalizeEventOccurrence(value: WorkflowEventOccurrence): WorkflowEventOccurrence {
  const occurrence = {
    source: nonEmptyString(value.source, "source"),
    event: nonEmptyString(value.event, "event"),
    occurrenceId: nonEmptyString(value.occurrenceId, "occurrenceId"),
    ...(value.subject === undefined ? {} : { subject: nonEmptyString(value.subject, "subject") }),
    ...(value.payload === undefined ? {} : { payload: value.payload }),
  };
  assertJsonSafe(occurrence, "event");
  return clone(occurrence);
}

const globCache = new Map<string, RegExp>();

/**
 * Compiles an event filter glob: `**` spans `/` segments (`**\/` also matches no directory),
 * `*` matches within one segment, `?` matches one non-`/` character; everything else is literal.
 */
export function eventFilterPattern(filter: string): RegExp {
  const cached = globCache.get(filter);
  if (cached) return cached;
  let source = "";
  for (let index = 0; index < filter.length; index += 1) {
    const character = filter[index] as string;
    if (character === "*" && filter[index + 1] === "*") {
      if (filter[index + 2] === "/") {
        source += "(?:.*/)?";
        index += 2;
      } else {
        source += ".*";
        index += 1;
      }
    } else if (character === "*") {
      source += "[^/]*";
    } else if (character === "?") {
      source += "[^/]";
    } else {
      source += character.replace(/[.+^${}()|[\]\\]/gu, "\\$&");
    }
  }
  const pattern = new RegExp(`^${source}$`, "u");
  globCache.set(filter, pattern);
  return pattern;
}

export function eventTriggerMatches(
  trigger: EventWorkflowTrigger,
  occurrence: WorkflowEventOccurrence,
): boolean {
  if (trigger.source !== occurrence.source || trigger.event !== occurrence.event) return false;
  if (trigger.filter === undefined) return true;
  return (
    occurrence.subject !== undefined && eventFilterPattern(trigger.filter).test(occurrence.subject)
  );
}

/** The occurrence data an event run receives over the trigger's frozen input values. */
export function eventOccurrenceInput(occurrence: WorkflowEventOccurrence): Record<string, unknown> {
  return {
    event: {
      source: occurrence.source,
      event: occurrence.event,
      occurrenceId: occurrence.occurrenceId,
      ...(occurrence.subject === undefined ? {} : { subject: occurrence.subject }),
    },
    ...(occurrence.payload === undefined ? {} : { payload: clone(occurrence.payload) }),
  };
}

/** One idempotency key per (trigger, occurrence): the store admits one run per key. */
export function eventIdempotencyKey(triggerId: string, occurrenceId: string): string {
  const digest = createHash("sha256")
    .update(stableStringify({ triggerId, occurrenceId }))
    .digest("hex");
  return `event:${digest}`;
}
