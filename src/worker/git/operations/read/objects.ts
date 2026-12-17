import type { CacheContext, CachedObject, ObjectRead } from "@/worker/cache";
import type { TreeEntry } from "./types";

import {
  buildObjectCacheKey,
  cacheMatchObject,
  cacheOrLoadObject,
  isRequestPrivate,
} from "@/worker/cache";
import { bytesToHex, createLogger } from "@/worker/common";
import { readObjectBounded, readPackedBlobBody } from "@/worker/git/object-store";
import { ensureMemo } from "@/worker/git/object-store/support";

export const MAX_PREVIEW_BYTES = 5 * 1024 * 1024;

function canCacheObject(cacheCtx: CacheContext): boolean {
  return !isRequestPrivate(cacheCtx) && !cacheCtx.memo?.flags?.has("no-cache-write");
}

export function parseTree(buf: Uint8Array): TreeEntry[] {
  const td = new TextDecoder();
  const out: TreeEntry[] = [];
  let i = 0;
  while (i < buf.length) {
    let sp = i;
    while (sp < buf.length && buf[sp] !== 0x20) sp++;
    if (sp >= buf.length) break;
    const mode = td.decode(buf.subarray(i, sp));
    let nul = sp + 1;
    while (nul < buf.length && buf[nul] !== 0x00) nul++;
    if (nul + 21 > buf.length) break;
    const name = td.decode(buf.subarray(sp + 1, nul));
    const oidBytes = buf.subarray(nul + 1, nul + 21);
    const oid = bytesToHex(oidBytes);
    out.push({ mode, name, oid });
    i = nul + 21;
  }
  return out;
}

/**
 * Pack-first object reader. Reads git objects from the active pack catalog
 * via the worker-local object store.
 */
export function readObjectRaw(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx?: CacheContext
): Promise<CachedObject | undefined>;
export function readObjectRaw(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx: CacheContext | undefined,
  maxBlobBytes: number
): Promise<ObjectRead | undefined>;
export async function readObjectRaw(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx?: CacheContext,
  maxBlobBytes?: number
): Promise<ObjectRead | undefined> {
  const oidLc = oid.toLowerCase();
  ensureMemo(cacheCtx, repoId);

  if (cacheCtx?.memo?.objects?.has(oidLc)) {
    const cached = cacheCtx.memo.objects.get(oidLc);
    if (
      cached?.type === "blob" &&
      maxBlobBytes !== undefined &&
      cached.payload.byteLength > maxBlobBytes
    ) {
      return { type: "blob", size: cached.payload.byteLength, tooLarge: true };
    }
    return cached;
  }

  const logger = createLogger(env.LOG_LEVEL, {
    service: "readObjectRaw",
    repoId,
  });
  const loadFromPacks = async (): Promise<ObjectRead | undefined> => {
    const packed = await readObjectBounded(env, repoId, oidLc, cacheCtx, maxBlobBytes);
    if (packed && "tooLarge" in packed) {
      logger.debug("object-read:preview-skipped", { oid: oidLc, size: packed.size, maxBlobBytes });
      return packed;
    }
    if (packed) {
      logger.debug("object-read", {
        source: "pack-catalog",
        oid: oidLc,
        type: packed.type,
        packKey: packed.packKey,
      });
      return { type: packed.type, payload: packed.payload };
    }
    return undefined;
  };

  const loaded =
    cacheCtx && canCacheObject(cacheCtx)
      ? await cacheOrLoadObject(
          buildObjectCacheKey(cacheCtx.req, repoId, oidLc),
          loadFromPacks,
          cacheCtx.ctx,
          maxBlobBytes
        )
      : await loadFromPacks();
  // A size refusal belongs only to this caller. It must not turn a later
  // read with a larger limit into a missing object.
  if (cacheCtx?.memo && (!loaded || !("tooLarge" in loaded))) {
    cacheCtx.memo.objects ??= new Map();
    cacheCtx.memo.objects.set(oidLc, loaded);
  }
  return loaded;
}

export async function readBlob(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx?: CacheContext,
  maxBlobBytes = MAX_PREVIEW_BYTES
): Promise<{
  content: Uint8Array | null;
  type: CachedObject["type"] | null;
  tooLarge?: boolean;
  size?: number;
}> {
  const obj = await readObjectRaw(env, repoId, oid, cacheCtx, maxBlobBytes);
  if (!obj) return { content: null, type: null };
  if ("tooLarge" in obj) return { ...obj, content: null };
  return { content: obj.payload, type: obj.type };
}

export async function readBlobStream(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx?: CacheContext
): Promise<Response | null> {
  const cached =
    cacheCtx && canCacheObject(cacheCtx)
      ? await cacheMatchObject(buildObjectCacheKey(cacheCtx.req, repoId, oid))
      : null;
  if (cached && cached.headers.get("X-Git-Type") !== "blob") {
    await cached.body?.cancel();
    return null;
  }
  // Only buffered previews populate the object cache. Forking a large download
  // into a background cache write can buffer the entire response for a slow peer.
  const body = cached?.body ?? (await readPackedBlobBody(env, repoId, oid, cacheCtx));
  if (body === null) return null;
  return new Response(body, {
    headers: {
      "Content-Type": "application/octet-stream",
      "Cache-Control": "public, max-age=31536000, immutable",
      ETag: `"${oid.toLowerCase()}"`,
    },
  });
}
