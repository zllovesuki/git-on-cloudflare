import type { DebugCommitCheck, DebugObjectKind, DebugOidCheck } from "@/worker/do/repo/debug";
import { getRepoStub } from "@/worker/common";
import { inflateAndParseHeader, parseCommitRefs } from "@/worker/git/core/object-parse";
import { findOidIndex, loadIdxView, readObjectBounded } from "@/worker/git/object-store";
import { countSubrequest } from "@/worker/git/operations/limits";
import { doPrefix, r2LooseKey } from "@/worker/keys";
import type { AppContext } from "./hono";

export async function inspectRepositoryObject(
  c: AppContext,
  repoId: string,
  oid: string,
  kind: DebugObjectKind
): Promise<DebugCommitCheck | DebugOidCheck> {
  const { cacheCtx, limiter } = c.var;
  const env = c.env;
  const stub = getRepoStub(env, repoId);
  const prefix = doPrefix(stub.id.toString());
  const log = c.var.logFor({ service: "AdminDebug", repoId });

  // The object store accounts for its own reads. The extra diagnostic
  // probes share the same request budget and connection limiter.
  async function probe<T>(label: string, read: () => Promise<T>): Promise<T> {
    if (!countSubrequest(cacheCtx)) {
      log.warn("admin-debug:budget-exhausted", { label, oid });
      throw new Error("Repository diagnostic subrequest budget exhausted");
    }
    return await limiter.run(label, read);
  }

  async function hasR2LooseObject(target: string): Promise<boolean> {
    try {
      const head = await probe("r2:head-debug-loose", () =>
        env.REPO_BUCKET.head(r2LooseKey(prefix, target))
      );
      log.debug("admin-debug:loose-presence", { oid: target, present: !!head });
      return !!head;
    } catch (error) {
      log.warn("admin-debug:loose-head-failed", { oid: target, error: String(error) });
      return false;
    }
  }

  const { catalog, hasLoose, looseData } = await probe("do:debug-object-snapshot", () =>
    stub.debugObjectSnapshot(oid, kind)
  );
  log.debug("admin-debug:snapshot", { oid, kind, packs: catalog.length, hasLoose });

  if (kind === "oid") {
    const inPacks: string[] = [];
    for (const pack of catalog) {
      const idx = await loadIdxView(env, pack.packKey, cacheCtx, pack.packBytes);
      if (idx && findOidIndex(idx, oid) >= 0) inPacks.push(pack.packKey);
    }
    const hasR2Loose = await hasR2LooseObject(oid);
    return { oid, presence: { hasLoose, hasR2Loose }, inPacks };
  }

  // Pin materialization, including REF_DELTA bases, to the active subset
  // of the same catalog used to report active and superseded membership.
  cacheCtx.memo ??= {};
  cacheCtx.memo.packCatalog = catalog.filter((pack) => pack.state === "active");
  let commit: DebugCommitCheck["commit"] = { oid, parents: [] };
  try {
    // A caller can enter a blob OID here. Its bytes are never needed.
    const packed = await readObjectBounded(env, repoId, oid, cacheCtx, 0);
    if (packed?.type === "commit") {
      commit = { oid, ...parseCommitRefs(packed.payload) };
    } else {
      // Only this diagnostic can fall back to a legacy loose commit.
      const data =
        looseData ??
        (await probe("r2:get-debug-loose-commit", async () => {
          const object = await env.REPO_BUCKET.get(r2LooseKey(prefix, oid));
          return await object?.arrayBuffer();
        }));
      log.debug("admin-debug:loose-commit", { oid, hasLoose, found: !!data });
      if (data) {
        const loose = await inflateAndParseHeader(
          data instanceof Uint8Array ? data : new Uint8Array(data)
        );
        if (loose?.type === "commit") commit = { oid, ...parseCommitRefs(loose.payload) };
      }
    }
  } catch (error) {
    // Keep reporting index membership even when the commit cannot be decoded.
    log.warn("admin-debug:commit-unreadable", { oid, error: String(error) });
  }

  const membership: DebugCommitCheck["membership"] = {};
  const { tree } = commit;
  for (const pack of catalog) {
    const idx = await loadIdxView(env, pack.packKey, cacheCtx, pack.packBytes);
    membership[pack.packKey] = {
      hasCommit: !!idx && findOidIndex(idx, oid) >= 0,
      hasTree: !!idx && !!tree && findOidIndex(idx, tree) >= 0,
    };
  }
  const hasLooseTree = tree
    ? await probe("do:debug-has-loose-tree", () => stub.debugHasLooseObject(tree))
    : false;
  const hasR2LooseTree = tree ? await hasR2LooseObject(tree) : false;
  return {
    commit,
    presence: { hasLooseCommit: hasLoose, hasLooseTree, hasR2LooseTree },
    membership,
  };
}
