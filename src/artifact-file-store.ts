import { randomUUID } from "node:crypto";
import { mkdirSync, readdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";

import {
  assertArtifactMatchesBytes,
  isWorkflowArtifactId,
  WorkflowArtifactConflictError,
  type WorkflowArtifactReference,
  type WorkflowArtifactStore,
} from "./artifacts.js";

function isErrno(error: unknown, code: string): error is NodeJS.ErrnoException {
  return error instanceof Error && (error as NodeJS.ErrnoException).code === code;
}

function writeAtomically(path: string, data: string | Uint8Array): void {
  const temporaryPath = `${path}.${process.pid}.${randomUUID()}.tmp`;
  writeFileSync(temporaryPath, data, { mode: 0o600 });
  renameSync(temporaryPath, path);
}

/**
 * Single-host artifact retention in a local directory: `<artifactId>.bin` holds the exact bytes
 * and `<artifactId>.json` the JSON-safe reference. The reference is written after the bytes, so a
 * listed artifact always has its bytes. Pair it with `createFileWorkflowEngineStore`.
 */
export function createFileWorkflowArtifactStore(directory: string): WorkflowArtifactStore {
  const root = resolve(directory);
  mkdirSync(root, { recursive: true, mode: 0o700 });
  const bytesPath = (artifactId: string) => join(root, `${artifactId}.bin`);
  const referencePath = (artifactId: string) => join(root, `${artifactId}.json`);

  const getArtifact = (artifactId: string): WorkflowArtifactReference | undefined => {
    if (!isWorkflowArtifactId(artifactId)) return undefined;
    try {
      return JSON.parse(
        readFileSync(referencePath(artifactId), "utf8"),
      ) as WorkflowArtifactReference;
    } catch (error) {
      if (isErrno(error, "ENOENT")) return undefined;
      throw error;
    }
  };

  return {
    saveArtifact(reference, bytes) {
      assertArtifactMatchesBytes(reference, bytes);
      const existing = getArtifact(reference.artifactId);
      if (existing) {
        if (existing.sha256 !== reference.sha256) {
          throw new WorkflowArtifactConflictError(reference.artifactId);
        }
        return;
      }
      writeAtomically(bytesPath(reference.artifactId), bytes);
      writeAtomically(referencePath(reference.artifactId), `${JSON.stringify(reference)}\n`);
    },
    getArtifact,
    readArtifact(artifactId) {
      if (!getArtifact(artifactId)) return undefined;
      try {
        return new Uint8Array(readFileSync(bytesPath(artifactId)));
      } catch (error) {
        if (isErrno(error, "ENOENT")) return undefined;
        throw error;
      }
    },
    listArtifacts() {
      return readdirSync(root)
        .filter((file) => file.endsWith(".json"))
        .flatMap((file) => getArtifact(file.slice(0, -".json".length)) ?? [])
        .sort(
          (left, right) =>
            left.provenance.producedAt.localeCompare(right.provenance.producedAt) ||
            left.artifactId.localeCompare(right.artifactId),
        );
    },
  };
}
