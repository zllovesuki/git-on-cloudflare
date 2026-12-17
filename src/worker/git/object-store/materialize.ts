import type { Logger } from "@/worker/common/logger";
import type { Limiter } from "@/worker/git/operations/limits";
import type { BoundedPackedObjectReadResult, PackedObjectReadResult } from "./types";

import { createBlobFromBytes, createInflateStream, inflate } from "@/worker/common";
import { readPackHeaderExFromBuf, readPackRange } from "@/worker/git/pack/packMeta";
import { candidateFromIndex, type PackedObjectCandidate } from "./candidates";
import { applyGitDelta, readDeltaHeader } from "./delta";
import { findOffsetIndex } from "./idxView";
import { toPackedObjectResult, typeCodeToObjectType } from "./support";

export type PackedMaterializerCyclePolicy = "throw" | "miss";

// Undefined permits trying another copy. Null means the OID is a non-blob,
// so no other copy can satisfy a raw blob request.
export type PackedBlobReadResult = PackedObjectReadResult | ReadableStream<Uint8Array> | null;

export type PackedRefBaseResolver = (
  oid: string,
  visited: Set<string>,
  maxBlobBytes?: number
) => Promise<BoundedPackedObjectReadResult>;

export type PackedMaterializerAbortCheck = (stage: string) => void;

export type PackedMaterializerOptions = {
  env: Env;
  candidate: PackedObjectCandidate;
  limiter: Limiter;
  countSubrequest: (n?: number) => boolean | void;
  log: Logger;
  cyclePolicy: PackedMaterializerCyclePolicy;
  resolveRefBase: PackedRefBaseResolver;
  visited: Set<string>;
  signal?: AbortSignal;
  checkAborted?: PackedMaterializerAbortCheck;
};

export class PackedObjectCycleError extends Error {
  constructor() {
    super("pack object recursion cycle");
  }
}

export function makeVisitKey(candidate: PackedObjectCandidate): string {
  return `${candidate.source.packKey}#${candidate.objectIndex}`;
}

// Small entries fit in a single range read, even on a preview or raw download.
const INLINE_ENTRY_BYTES = 64 * 1024;
const HEADER_PROBE_BYTES = 128;

function packedSize(sizeVarBytes: Uint8Array): number {
  // The first byte shares three bits with the type. Arithmetic keeps the
  // unsigned 32-bit sizes validated at pack ingestion intact.
  let size = sizeVarBytes[0] & 0x0f;
  let factor = 16;
  for (let index = 1; index < sizeVarBytes.length; index++) {
    size += (sizeVarBytes[index] & 0x7f) * factor;
    factor *= 128;
  }
  return size;
}

async function streamBlob(
  options: PackedMaterializerOptions,
  entry: Uint8Array,
  headerLen: number
): Promise<ReadableStream<Uint8Array> | undefined> {
  const { candidate, env, limiter, log } = options;
  const offset = candidate.offset + headerLen;
  const length = candidate.nextOffset - offset;
  if (length <= 0) return undefined;
  if (entry.length === headerLen + length) {
    return createBlobFromBytes(entry.subarray(headerLen))
      .stream()
      .pipeThrough(createInflateStream());
  }

  // The idx defines an exact zlib span. Pass the R2 body directly through
  // decompression so a large download never needs a full compressed buffer.
  const packKey = candidate.source.packKey;
  log.debug("packed-materialize:stream-blob", { packKey, oid: candidate.oid, offset, length });
  options.countSubrequest();
  const object = await limiter.run("r2:get-pack-blob", () =>
    env.REPO_BUCKET.get(packKey, { range: { offset, length } })
  );
  if (!object) {
    log.debug("packed-materialize:stream-miss", { packKey, oid: candidate.oid });
    return undefined;
  }
  return object.body.pipeThrough(createInflateStream());
}

export function materializePackedObjectCandidate(
  options: PackedMaterializerOptions
): Promise<PackedObjectReadResult>;
export function materializePackedObjectCandidate(
  options: PackedMaterializerOptions,
  maxBlobBytes: number | undefined
): Promise<BoundedPackedObjectReadResult>;
export function materializePackedObjectCandidate(
  options: PackedMaterializerOptions,
  mode: "stream"
): Promise<PackedBlobReadResult>;
export async function materializePackedObjectCandidate(
  options: PackedMaterializerOptions,
  mode?: number | "stream"
): Promise<BoundedPackedObjectReadResult | PackedBlobReadResult> {
  const { candidate } = options;
  const maxBlobBytes = typeof mode === "number" ? mode : undefined;
  options.checkAborted?.("packed-materialize:entry");

  const visitKey = makeVisitKey(candidate);
  if (options.visited.has(visitKey)) {
    options.log.debug("packed-materialize:cycle", {
      packKey: candidate.source.packKey,
      objectIndex: candidate.objectIndex,
      oid: candidate.oid,
      cyclePolicy: options.cyclePolicy,
    });
    if (options.cyclePolicy === "throw") throw new PackedObjectCycleError();
    return undefined;
  }

  options.visited.add(visitKey);
  try {
    const entryLength = candidate.nextOffset - candidate.offset;
    if (entryLength <= 0) {
      options.log.warn("packed-materialize:invalid-entry-span", {
        packKey: candidate.source.packKey,
        objectIndex: candidate.objectIndex,
        oid: candidate.oid,
        offset: candidate.offset,
        nextOffset: candidate.nextOffset,
      });
      return undefined;
    }

    const probe =
      mode !== undefined && entryLength > Math.max(INLINE_ENTRY_BYTES, maxBlobBytes ?? 0);
    options.log.debug("packed-materialize:read-entry", {
      packKey: candidate.source.packKey,
      objectIndex: candidate.objectIndex,
      oid: candidate.oid,
      offset: candidate.offset,
      length: entryLength,
      probe,
    });
    let entry = await readPackRange(
      options.env,
      candidate.source.packKey,
      candidate.offset,
      probe ? HEADER_PROBE_BYTES : entryLength,
      options
    );
    if (!entry) {
      options.log.debug("packed-materialize:entry-miss", {
        packKey: candidate.source.packKey,
        objectIndex: candidate.objectIndex,
        oid: candidate.oid,
      });
      return undefined;
    }

    options.checkAborted?.("packed-materialize:inflate");
    const header = readPackHeaderExFromBuf(entry, 0);
    if (!header) {
      options.log.warn("packed-materialize:bad-header", {
        packKey: candidate.source.packKey,
        objectIndex: candidate.objectIndex,
        oid: candidate.oid,
      });
      return undefined;
    }

    const objectType = typeCodeToObjectType(header.type);
    if (objectType === "blob") {
      if (mode === "stream") return await streamBlob(options, entry, header.headerLen);
      if (maxBlobBytes !== undefined) {
        const size = packedSize(header.sizeVarBytes);
        if (size > maxBlobBytes) {
          options.log.debug("packed-materialize:blob-too-large", {
            oid: candidate.oid,
            size,
            maxBlobBytes,
          });
          return { type: "blob", size, tooLarge: true };
        }
      }
    } else if (mode === "stream" && objectType) {
      return null;
    }

    if (probe) {
      options.log.debug("packed-materialize:read-after-probe", {
        packKey: candidate.source.packKey,
        oid: candidate.oid,
        length: entryLength,
      });
      entry = await readPackRange(
        options.env,
        candidate.source.packKey,
        candidate.offset,
        entryLength,
        options
      );
      if (!entry) return undefined;
    }
    const payload = await inflate(entry.subarray(header.headerLen));
    if (objectType) return toPackedObjectResult(candidate, objectType, payload);

    // Deltas inherit their type. For an oversized result only its base's
    // type is needed if it is a blob. A small result can depend on a much
    // larger base, so its base must still be materialized without a limit.
    const resultSize = maxBlobBytes === undefined ? undefined : readDeltaHeader(payload).resultSize;
    const oversized =
      maxBlobBytes !== undefined && resultSize !== undefined && resultSize > maxBlobBytes;
    const baseLimit = oversized ? 0 : undefined;
    let base: BoundedPackedObjectReadResult;
    if (header.type === 6) {
      const baseOffset = candidate.offset - (header.baseRel || 0);
      const baseIndex = findOffsetIndex(candidate.source.idx, baseOffset);
      if (baseIndex === undefined) {
        options.log.debug("packed-materialize:ofs-base-miss", {
          packKey: candidate.source.packKey,
          objectIndex: candidate.objectIndex,
          oid: candidate.oid,
          baseOffset,
        });
        return undefined;
      }

      const baseCandidate = candidateFromIndex(candidate.source, candidate.packSlot, baseIndex);
      if (!baseCandidate) return undefined;
      base = await materializePackedObjectCandidate(
        { ...options, candidate: baseCandidate },
        baseLimit
      );
    } else if (header.type === 7 && header.baseOid) {
      base = await options.resolveRefBase(header.baseOid, options.visited, baseLimit);
    }

    if (!base) {
      options.log.debug("packed-materialize:base-miss", {
        packKey: candidate.source.packKey,
        objectIndex: candidate.objectIndex,
        oid: candidate.oid,
        typeCode: header.type,
        baseOid: header.baseOid,
      });
      return undefined;
    }

    options.checkAborted?.("packed-materialize:delta");
    if (oversized && base.type === "blob") {
      options.log.debug("packed-materialize:delta-too-large", {
        oid: candidate.oid,
        resultSize,
        maxBlobBytes,
      });
      return { type: "blob", size: resultSize, tooLarge: true };
    }
    if ("tooLarge" in base) throw new Error("packed-materialize: missing required base payload");
    return toPackedObjectResult(candidate, base.type, applyGitDelta(base.payload, payload));
  } finally {
    options.visited.delete(visitKey);
  }
}
