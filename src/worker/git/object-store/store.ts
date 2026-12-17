import { parseCommitRefs, parseTagTarget, parseTreeChildOids } from "@/worker/git/core";
import type { CacheContext, MemoContext } from "@/worker/cache";
import type { Logger } from "@/worker/common/logger";
import type { BoundedPackedObjectReadResult, PackedObjectReadResult } from "./types";

import { asBodyInit } from "@/worker/common";
import {
  MAX_SIMULTANEOUS_CONNECTIONS,
  countSubrequest,
  getLimiter,
} from "@/worker/git/operations/limits";
import { findObject, findObjectCandidates } from "./lookup";
import {
  makeVisitKey,
  materializePackedObjectCandidate,
  PackedObjectCycleError,
  type PackedBlobReadResult,
  type PackedMaterializerOptions,
} from "./materialize";
import { ensureMemo, getPackedObjectStoreLogger, logOnce } from "./support";

function countPackedSubrequest(
  cacheCtx: MemoContext | undefined,
  log: Logger,
  details: { op: string; oid?: string; packKey?: string },
  flag: string,
  n?: number
) {
  if (countSubrequest(cacheCtx, n)) return;
  logOnce(cacheCtx, flag, () => {
    log.warn("soft-budget-exhausted", details);
  });
}

function createObjectReader(env: Env, repoId: string, cacheCtx: MemoContext, visited: Set<string>) {
  ensureMemo(cacheCtx, repoId);
  const limiter = getLimiter(cacheCtx);
  const log = getPackedObjectStoreLogger(env, repoId);
  const memo = cacheCtx.memo;

  // A delta has just one base. Once a branch fails, trying that exact entry
  // again through another duplicate would replay the same chain. Keep these
  // failures local to the walk, never in the request's OID memo.
  let failed: Set<string> | undefined;

  function read(oid: string, limit: number | undefined): Promise<BoundedPackedObjectReadResult>;
  function read(oid: string, mode: "stream"): Promise<PackedBlobReadResult>;
  async function read(
    oid: string,
    mode: number | "stream" | undefined
  ): Promise<BoundedPackedObjectReadResult | PackedBlobReadResult> {
    const cached = memo?.packedObjects?.get(oid);
    if (cached?.type === "blob" && typeof mode === "number" && cached.payload.byteLength > mode) {
      return { type: "blob", tooLarge: true, size: cached.payload.byteLength };
    }
    if (cached) return cached;

    let cycle: PackedObjectCycleError | undefined;
    for await (const candidate of findObjectCandidates(env, repoId, oid, cacheCtx)) {
      if (failed?.has(makeVisitKey(candidate))) continue;
      const packKey = candidate.source.packKey;
      const options: PackedMaterializerOptions = {
        env,
        candidate,
        limiter,
        countSubrequest: (n) =>
          countPackedSubrequest(
            cacheCtx,
            log,
            { op: "r2:get-pack-entry", oid, packKey },
            "packed-read-entry-soft-budget-warned",
            n
          ),
        log,
        cyclePolicy: "throw",
        // Never join another root's in-flight promise from inside a chain.
        resolveRefBase: (baseOid, _visited, limit) => read(baseOid, limit),
        visited,
      };

      try {
        const result =
          mode === "stream"
            ? await materializePackedObjectCandidate(options, "stream")
            : await materializePackedObjectCandidate(options, mode);
        if (result === null) return null;
        if (result) {
          // Streams have one consumer, and an oversized preview is specific
          // to the caller's limit. Only complete payloads are reusable.
          if (result instanceof ReadableStream || "tooLarge" in result) return result;
          if (memo && mode !== "stream") {
            memo.packedObjects ??= new Map();
            memo.packedObjects.set(oid, result);
          }
          logOnce(cacheCtx, "packed-object-read-logged", () => {
            log.debug("object-read", { source: "pack-catalog", packKey, type: result.type });
          });
          return result;
        }
      } catch (error) {
        // A cycle disqualifies a physical copy, not the OID. Storage errors
        // and malformed delta programs must still surface immediately.
        if (!(error instanceof PackedObjectCycleError)) throw error;
        cycle = error;
      }
      failed ??= new Set();
      failed.add(makeVisitKey(candidate));
      log.debug("packed-object:candidate-unusable", {
        oid,
        packKey,
        objectIndex: candidate.objectIndex,
      });
    }
    if (cycle) throw cycle;
    return undefined;
  }

  return read;
}

export function readObject(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx?: MemoContext,
  visited?: Set<string>
): Promise<PackedObjectReadResult> {
  return readObjectBounded(env, repoId, oid, cacheCtx, undefined, visited);
}

export function readObjectBounded(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx: MemoContext | undefined,
  maxBlobBytes: undefined,
  visited?: Set<string>
): Promise<PackedObjectReadResult>;
export function readObjectBounded(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx: MemoContext | undefined,
  maxBlobBytes: number | undefined,
  visited?: Set<string>
): Promise<BoundedPackedObjectReadResult>;
export async function readObjectBounded(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx: MemoContext | undefined,
  maxBlobBytes: number | undefined,
  visited?: Set<string>
): Promise<BoundedPackedObjectReadResult> {
  const oidLc = oid.toLowerCase();
  ensureMemo(cacheCtx, repoId);
  const memo = cacheCtx?.memo;

  // Only independent roots can share in-flight reads. A REF_DELTA could
  // otherwise await itself, or two concurrent roots could await each other
  // before the materializer checks the repeated pack position.
  const root = !visited?.size;
  const key = maxBlobBytes === undefined ? oidLc : `${oidLc}:${maxBlobBytes}`;
  if (root) {
    const inflight = memo?.packedObjectPromises?.get(key);
    if (inflight) return inflight;
  }

  const read = createObjectReader(env, repoId, cacheCtx ?? {}, visited ?? new Set());
  const promise = read(oidLc, maxBlobBytes);
  if (!root || !memo) return promise;
  memo.packedObjectPromises ??= new Map();
  memo.packedObjectPromises.set(key, promise);

  try {
    return await promise;
  } finally {
    memo.packedObjectPromises.delete(key);
  }
}

export async function hasObjectsBatch(
  env: Env,
  repoId: string,
  oids: string[],
  cacheCtx?: MemoContext
): Promise<boolean[]> {
  const results: boolean[] = [];
  for (let i = 0; i < oids.length; i += MAX_SIMULTANEOUS_CONNECTIONS) {
    const batch = oids.slice(i, i + MAX_SIMULTANEOUS_CONNECTIONS);
    const batchResults = await Promise.all(
      batch.map(async (oid) => {
        const found = await findObject(env, repoId, oid, cacheCtx);
        return !!found;
      })
    );
    results.push(...batchResults);
  }
  return results;
}

export async function readPackedBlobBody(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx?: MemoContext
): Promise<BodyInit | null> {
  const read = createObjectReader(env, repoId, cacheCtx ?? {}, new Set());
  const result = await read(oid.toLowerCase(), "stream");
  if (result instanceof ReadableStream) return result;
  return result?.type === "blob" ? asBodyInit(result.payload) : null;
}

export { findObject } from "./lookup";
export async function readObjectRefsBatch(
  env: Env,
  repoId: string,
  oids: string[],
  cacheCtx?: CacheContext
): Promise<Map<string, string[]>> {
  const out = new Map<string, string[]>();
  for (let index = 0; index < oids.length; index += MAX_SIMULTANEOUS_CONNECTIONS) {
    const batch = oids.slice(index, index + MAX_SIMULTANEOUS_CONNECTIONS);
    const objects = await Promise.all(batch.map((oid) => readObject(env, repoId, oid, cacheCtx)));

    for (let batchIndex = 0; batchIndex < batch.length; batchIndex++) {
      const oid = batch[batchIndex];
      const obj = objects[batchIndex];
      if (!obj) {
        // Omit missing objects so fetch closure can return the partial pack-first
        // result it actually discovered instead of inventing compatibility reads.
        continue;
      }
      if (obj.type === "commit") {
        const refs = parseCommitRefs(obj.payload);
        out.set(
          oid,
          [refs.tree, ...refs.parents].filter((value): value is string => !!value)
        );
        continue;
      }
      if (obj.type === "tree") {
        out.set(oid, parseTreeChildOids(obj.payload));
        continue;
      }
      if (obj.type === "tag") {
        const tag = parseTagTarget(obj.payload);
        out.set(oid, tag?.targetOid ? [tag.targetOid] : []);
        continue;
      }
      out.set(oid, []);
    }
  }
  return out;
}
