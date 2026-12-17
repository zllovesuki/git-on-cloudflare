import type { CacheContext } from "@/worker/cache";
import type { CommitInfo, MergeSideOptions } from "./types";
import { parseCommitText, parseTagTarget } from "@/worker/git/core";
import { findObject } from "@/worker/git/object-store";
import {
  getPackRefObjectType,
  getPackRefRawRefAt,
  loadPackRefView,
} from "@/worker/git/pack/refIndex";
import { readObjectRaw } from "./objects";
import { resolveRef } from "./refs";
import { bytesToHex, createLogger, BinaryHeap } from "@/worker/common";
import { HttpError } from "@/shared/web";

export async function readCommitInfo(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx?: CacheContext
): Promise<CommitInfo> {
  const obj = await readObjectRaw(env, repoId, oid, cacheCtx, 0);
  if (!obj || obj.type !== "commit") throw new Error("Not a commit");
  const text = new TextDecoder().decode(obj.payload);
  const parsed = parseCommitText(text);
  return { oid, ...parsed };
}

export async function listCommitsFirstParentRange(
  env: Env,
  repoId: string,
  start: string,
  offset: number,
  limit: number,
  cacheCtx?: CacheContext
): Promise<CommitInfo[]> {
  let oid = await resolveRef(env, repoId, start, cacheCtx);
  if (!oid) throw new Error("Ref not found");
  const first = await readObjectRaw(env, repoId, oid, cacheCtx, 0);
  if (first?.type === "tag") {
    const target = parseTagTarget(first.payload);
    if (!target || target.targetType !== "commit") throw new Error("Not a commit");
    oid = target.targetOid;
  }
  const log = createLogger(env.LOG_LEVEL, { service: "CommitHistory", repoId });
  const seen = new Set<string>();
  const unavailable = new Set<string>();
  const commits: CommitInfo[] = [];

  // Numbered bookmarks and Newer links may skip a long prefix. Load only
  // the validated sidecars we visit. Older packs can lack one, in which case
  // the ordinary commit reader remains authoritative for that pack.
  const skipCommit = async (current: string): Promise<string | undefined> => {
    const location = await findObject(env, repoId, current, cacheCtx);
    if (location && !unavailable.has(location.source.packKey)) {
      const { source, objectIndex } = location;
      try {
        const refs = await loadPackRefView(env, source.packKey, source.idx, cacheCtx);
        if (refs.type === "Ready" && getPackRefObjectType(refs.view, objectIndex) === "commit") {
          // Commit references are ordered as tree, first parent, other parents.
          const parent = getPackRefRawRefAt(refs.view, objectIndex, 1);
          return parent ? bytesToHex(parent) : undefined;
        }
        log.debug("history:ref-index-unavailable", { packKey: source.packKey, status: refs.type });
      } catch (error) {
        log.warn("history:ref-index-read-failed", {
          packKey: source.packKey,
          error: String(error),
        });
      }
      unavailable.add(source.packKey);
    }
    return (await readCommitInfo(env, repoId, current, cacheCtx)).parents[0];
  };

  while (oid && !seen.has(oid) && commits.length < limit) {
    if ((cacheCtx?.memo?.subreqBudget ?? 1) <= 0) {
      log.warn("history:soft-budget-exhausted", { offset, visited: seen.size });
      throw new HttpError(503, "Commit history temporarily unavailable");
    }
    seen.add(oid);
    if (seen.size <= offset) {
      oid = await skipCommit(oid);
      continue;
    }
    const info = await readCommitInfo(env, repoId, oid, cacheCtx);
    commits.push(info);
    oid = info.parents[0];
  }
  log.debug("history:listed", { offset, visited: seen.size, count: commits.length });
  return commits;
}

export async function listMergeSideFirstParent(
  env: Env,
  repoId: string,
  mergeOid: string,
  limit = 20,
  options: MergeSideOptions = {},
  cacheCtx?: CacheContext
): Promise<CommitInfo[]> {
  const logger = createLogger(env.LOG_LEVEL, { service: "listMergeSideFirstParent", repoId });
  const scanLimit = Math.min(400, Math.max(limit * 3, options.scanLimit ?? 120));
  const timeBudgetMs = Math.max(50, Math.min(10000, options.timeBudgetMs ?? 150));
  const mainlineProbe = Math.min(1000, Math.max(50, options.mainlineProbe ?? 100));
  const started = Date.now();

  const merge = await readCommitInfo(env, repoId, mergeOid, cacheCtx);
  const parents = merge.parents || [];
  if (parents.length < 2) return [];

  const mainlineSet = new Set<string>();
  try {
    let cur: string | undefined = parents[0];
    let seen = 0;
    const visited = new Set<string>();
    const probeStarted = Date.now();
    const probeTimeBudget = Math.min(1500, timeBudgetMs / 3);

    while (
      cur &&
      seen < mainlineProbe &&
      !visited.has(cur) &&
      Date.now() - probeStarted < probeTimeBudget
    ) {
      visited.add(cur);
      mainlineSet.add(cur);
      const info = await readCommitInfo(env, repoId, cur, cacheCtx);
      cur = info.parents?.[0];
      seen++;
    }

    logger.info("Mainline probe completed", {
      commits: seen,
      timeMs: Date.now() - probeStarted,
      mergeOid,
    });
  } catch {}

  const newerFirst = (a: CommitInfo, b: CommitInfo) => {
    const aw = a.author?.when ?? 0;
    const bw = b.author?.when ?? 0;
    if (aw !== bw) return bw - aw;
    return b.oid.localeCompare(a.oid);
  };

  const visited = new Set<string>();
  const frontier: CommitInfo[] = [];
  for (let i = 1; i < parents.length; i++) {
    const p = parents[i];
    try {
      const info = await readCommitInfo(env, repoId, p, cacheCtx);
      frontier.push(info);
    } catch {}
  }
  const heap = new BinaryHeap<CommitInfo>(newerFirst, frontier);

  const out: CommitInfo[] = [];
  let scanned = 0;

  while (
    out.length < limit &&
    !heap.isEmpty() &&
    scanned < scanLimit &&
    Date.now() - started < timeBudgetMs
  ) {
    const current = heap.pop()!;
    scanned++;
    if (visited.has(current.oid)) continue;
    visited.add(current.oid);

    if (mainlineSet.has(current.oid)) continue;

    out.push(current);
    if (out.length >= limit) break;

    const next = current.parents?.[0];
    if (next && !visited.has(next)) {
      try {
        const ni = await readCommitInfo(env, repoId, next, cacheCtx);
        heap.push(ni);
      } catch {}
    }
  }

  return out;
}
