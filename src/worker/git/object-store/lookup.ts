import type { MemoContext } from "@/worker/cache";

import { hexToBytes, isValidOid } from "@/worker/common/hex";
import { loadActivePackCatalog } from "./catalog";
import { candidateFromIndex, findOidRunInIdx, type PackedObjectCandidate } from "./candidates";
import { findOidIndexFromBytes, loadIdxView } from "./idxView";
import { ensureMemo, getPackedObjectStoreLogger, logOnce } from "./support";

export async function findObject(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx?: MemoContext
): Promise<PackedObjectCandidate | undefined> {
  for await (const candidate of findObjectCandidates(env, repoId, oid, cacheCtx)) {
    return candidate;
  }
  return undefined;
}

/**
 * Resume the search only if the caller needs another physical copy. A normal
 * hit keeps the original binary-search position and opens no later indexes.
 */
export async function* findObjectCandidates(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx?: MemoContext
): AsyncGenerator<PackedObjectCandidate> {
  ensureMemo(cacheCtx, repoId);
  const log = getPackedObjectStoreLogger(env, repoId);
  if (!isValidOid(oid)) return;
  const oidBytes = hexToBytes(oid);
  const oidHex = oid.toLowerCase();
  const packs = await loadActivePackCatalog(env, repoId, cacheCtx);
  let matched = false;

  for (let packSlot = 0; packSlot < packs.length; packSlot++) {
    const pack = packs[packSlot];
    const idx = await loadIdxView(env, pack.packKey, cacheCtx, pack.packBytes);
    if (!idx) continue;

    const objectIndex = findOidIndexFromBytes(idx, oidBytes);
    if (objectIndex < 0) continue;
    const source = { packKey: pack.packKey, packBytes: pack.packBytes, idx };
    const candidate = candidateFromIndex(source, packSlot, objectIndex, oidHex);
    if (!candidate) continue;

    matched = true;
    logOnce(cacheCtx, "packed-chosen-pack-logged", () => {
      log.debug("chosen-pack", {
        oid: oidHex,
        packKey: pack.packKey,
        packsScanned: packSlot + 1,
      });
    });

    yield candidate;

    // A duplicate may also be in this very pack. Probe the remaining rows
    // in idx order before continuing to the next catalog entry.
    const run = findOidRunInIdx(idx, oidBytes);
    if (!run) continue;
    for (let index = run.startIndex; index <= run.endIndex; index++) {
      if (index === objectIndex) continue;
      const alternate = candidateFromIndex(source, packSlot, index, oidHex);
      if (alternate) yield alternate;
    }
  }

  if (!matched) log.debug("packed-object:miss", { oid: oidHex, packsScanned: packs.length });
}
