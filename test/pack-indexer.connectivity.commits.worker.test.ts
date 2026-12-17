import { describe, expect, it } from "vitest";
import { env } from "cloudflare:workers";
import { buildAppendOnlyDelta, buildPack, makeCommit, makeTree, zero40 } from "./util/git-pack";
import { buildTreePayload } from "./util/packed-repo";
import { createTestCacheContext } from "./util/pack-first";
import { uniqueRepoId } from "./util/test-helpers";
import {
  makeActiveCatalogRow,
  makeLimiter,
  makeTracingLimiter,
  packIndexerLog as log,
} from "./util/pack-indexer.helpers";

import {
  runPackConnectivityCheck,
  scanPack,
  resolveDeltasAndWriteIdx,
  type ResolveOptions,
} from "@/worker/git/pack/indexer";
import { computeOid } from "@/worker/git/core/objects";
import { concatChunks } from "@/worker/git/core/pktline";
import { findOidIndex } from "@/worker/git/object-store/idxView";
import { findObject } from "@/worker/git/object-store/store";
import type { ReceiveStatus } from "@/worker/git/operations/validation";
import { packRefsKey } from "@/worker/keys";

async function indexPack(
  packKey: string,
  packBytes: Uint8Array,
  repoId: string,
  checkConnectivity?: ResolveOptions["checkConnectivity"]
) {
  await env.REPO_BUCKET.put(packKey, packBytes);
  const head = await env.REPO_BUCKET.head(packKey);

  const scanResult = await scanPack({
    env,
    packKey,
    packSize: head!.size,
    limiter: makeLimiter(),
    countSubrequest: () => {},
    log,
  });

  const resolveResult = await resolveDeltasAndWriteIdx({
    env,
    packKey,
    packSize: head!.size,
    limiter: makeLimiter(),
    countSubrequest: () => {},
    log,
    scanResult,
    repoId,
    checkConnectivity,
  });

  return {
    head: head!,
    resolveResult,
    row: makeActiveCatalogRow({
      packKey,
      packBytes: packBytes.byteLength,
      objectCount: resolveResult.objectCount,
      idxBytes: resolveResult.idxBytes,
    }),
  };
}

describe("runPackConnectivityCheck commit reachability", () => {
  it("accepts a valid push with commit pointing to an existing tree", async () => {
    const tree = await makeTree();
    const commit = await makeCommit(tree.oid, "valid commit");

    const packBytes = await buildPack([
      { type: "tree", payload: tree.payload },
      { type: "commit", payload: commit.payload },
    ]);

    const packKey = "test/conn-valid.pack";
    await env.REPO_BUCKET.put(packKey, packBytes);
    const head = await env.REPO_BUCKET.head(packKey);

    const scanResult = await scanPack({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
    });

    const repoId = uniqueRepoId();
    const resolveResult = await resolveDeltasAndWriteIdx({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
      scanResult,
      repoId,
    });

    const statuses: ReceiveStatus[] = [{ ref: "refs/heads/main", ok: true }];
    const cacheCtx = createTestCacheContext("http://localhost/test");

    await runPackConnectivityCheck({
      env,
      repoId,
      newPackKey: packKey,
      newIdxView: resolveResult.idxView,
      newRefs: resolveResult.newRefs,
      newPackSize: head!.size,
      activeCatalog: [],
      commands: [{ oldOid: "0".repeat(40), newOid: commit.oid, ref: "refs/heads/main" }],
      statuses,
      log,
      cacheCtx,
    });

    expect(statuses[0].ok).toBe(true);
  });

  it("rejects a push with commit pointing to a missing tree", async () => {
    const fakeTreeOid = "a".repeat(40);
    const commitPayload = new TextEncoder().encode(
      `tree ${fakeTreeOid}\nauthor You <you@example.com> 0 +0000\ncommitter You <you@example.com> 0 +0000\n\nbad commit\n`
    );
    const commitOid = await computeOid("commit", commitPayload);

    const packBytes = await buildPack([{ type: "commit", payload: commitPayload }]);

    const packKey = "test/conn-missing-tree.pack";
    await env.REPO_BUCKET.put(packKey, packBytes);
    const head = await env.REPO_BUCKET.head(packKey);

    const scanResult = await scanPack({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
    });

    const repoId = uniqueRepoId();
    const resolveResult = await resolveDeltasAndWriteIdx({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
      scanResult,
      repoId,
    });

    const statuses: ReceiveStatus[] = [{ ref: "refs/heads/main", ok: true }];
    const cacheCtx = createTestCacheContext("http://localhost/test");

    await runPackConnectivityCheck({
      env,
      repoId,
      newPackKey: packKey,
      newIdxView: resolveResult.idxView,
      newRefs: resolveResult.newRefs,
      newPackSize: head!.size,
      activeCatalog: [],
      commands: [{ oldOid: "0".repeat(40), newOid: commitOid, ref: "refs/heads/main" }],
      statuses,
      log,
      cacheCtx,
    });

    expect(statuses[0].ok).toBe(false);
    expect(statuses[0].msg).toBe("missing-objects");
  });

  it("rejects a push when a commit parent is missing", async () => {
    const tree = await makeTree();
    const missingParentOid = "b".repeat(40);
    const commitPayload = new TextEncoder().encode(
      `tree ${tree.oid}\nparent ${missingParentOid}\nauthor You <you@example.com> 0 +0000\ncommitter You <you@example.com> 0 +0000\n\nmissing parent\n`
    );
    const commitOid = await computeOid("commit", commitPayload);

    const packBytes = await buildPack([
      { type: "tree", payload: tree.payload },
      { type: "commit", payload: commitPayload },
    ]);

    const packKey = "test/conn-missing-parent.pack";
    await env.REPO_BUCKET.put(packKey, packBytes);
    const head = await env.REPO_BUCKET.head(packKey);

    const scanResult = await scanPack({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
    });

    const repoId = uniqueRepoId();
    const resolveResult = await resolveDeltasAndWriteIdx({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
      scanResult,
      repoId,
    });

    const statuses: ReceiveStatus[] = [{ ref: "refs/heads/main", ok: true }];
    const cacheCtx = createTestCacheContext("http://localhost/test");

    await runPackConnectivityCheck({
      env,
      repoId,
      newPackKey: packKey,
      newIdxView: resolveResult.idxView,
      newRefs: resolveResult.newRefs,
      newPackSize: head!.size,
      activeCatalog: [],
      commands: [{ oldOid: "0".repeat(40), newOid: commitOid, ref: "refs/heads/main" }],
      statuses,
      log,
      cacheCtx,
    });

    expect(statuses[0].ok).toBe(false);
    expect(statuses[0].msg).toBe("missing-objects");
  });

  it("checks the second parent's ancestry and shares both successes and failures across refs", async () => {
    const repoId = uniqueRepoId();
    const tree = await makeTree();
    const first = await makeCommit(tree.oid, "first");
    const second = new TextEncoder().encode(
      `tree ${tree.oid}\nparent ${"d".repeat(40)}\n\nsecond\n`
    );
    const secondOid = await computeOid("commit", second);
    const merge = new TextEncoder().encode(
      `tree ${tree.oid}\nparent ${first.oid}\nparent ${secondOid}\n\nmerge\n`
    );
    // A parent must never be mistaken for a root tree in the flattened edge list.
    const noTree = new TextEncoder().encode(`parent ${first.oid}\n\nno tree\n`);
    const pack = await buildPack([
      { type: "commit", payload: merge },
      { type: "tree", payload: tree.payload },
      { type: "commit", payload: first.payload },
      { type: "commit", payload: second },
      { type: "commit", payload: noTree },
    ]);
    const newPackKey = `test/${repoId}/merge.pack`;
    const { resolveResult } = await indexPack(newPackKey, pack, repoId);
    const commands = [
      { oldOid: zero40(), newOid: await computeOid("commit", merge), ref: "refs/heads/merge" },
      { oldOid: zero40(), newOid: secondOid, ref: "refs/heads/second" },
      { oldOid: zero40(), newOid: first.oid, ref: "refs/heads/first" },
      { oldOid: zero40(), newOid: await computeOid("commit", noTree), ref: "refs/heads/broken" },
    ];
    const statuses = commands.map(({ ref }) => ({ ref, ok: true }));

    await runPackConnectivityCheck({
      env,
      repoId,
      newPackKey,
      newIdxView: resolveResult.idxView,
      newRefs: resolveResult.newRefs,
      newPackSize: pack.byteLength,
      activeCatalog: [],
      commands,
      statuses,
      log,
      cacheCtx: createTestCacheContext("http://localhost/test"),
    });

    expect(statuses).toEqual([
      { ref: "refs/heads/merge", ok: false, msg: "missing-objects" },
      { ref: "refs/heads/second", ok: false, msg: "missing-objects" },
      { ref: "refs/heads/first", ok: true },
      { ref: "refs/heads/broken", ok: false, msg: "missing-objects" },
    ]);
  });

  it("skips gitlinks but checks a delta-resolved tree reached through an annotated tag", async () => {
    const repoId = uniqueRepoId();
    const tree = buildTreePayload([{ mode: "160000", name: "module", oid: "e".repeat(40) }]);
    const suffix = buildTreePayload([{ mode: "100644", name: "other", oid: "f".repeat(40) }]);
    const brokenTreeOid = await computeOid("tree", concatChunks([tree, suffix]));
    const tag = new TextEncoder().encode(`object ${brokenTreeOid}\ntype tree\ntag broken\n\n`);
    const pack = await buildPack([
      { type: "tree", payload: tree },
      { type: "ofs-delta", baseIndex: 0, delta: buildAppendOnlyDelta(tree, suffix) },
      { type: "tag", payload: tag },
    ]);
    const newPackKey = `test/${repoId}/gitlink.pack`;
    const { resolveResult } = await indexPack(newPackKey, pack, repoId);
    const commands = [
      { oldOid: zero40(), newOid: await computeOid("tree", tree), ref: "refs/tags/gitlink" },
      { oldOid: zero40(), newOid: await computeOid("tag", tag), ref: "refs/tags/broken" },
    ];
    const statuses = commands.map(({ ref }) => ({ ref, ok: true }));

    await runPackConnectivityCheck({
      env,
      repoId,
      newPackKey,
      newIdxView: resolveResult.idxView,
      newRefs: resolveResult.newRefs,
      newPackSize: pack.byteLength,
      activeCatalog: [],
      commands,
      statuses,
      log,
      cacheCtx: createTestCacheContext("http://localhost/test"),
    });

    expect(statuses).toEqual([
      { ref: "refs/tags/gitlink", ok: true },
      { ref: "refs/tags/broken", ok: false, msg: "missing-objects" },
    ]);
  });

  it("checks only reachable staged objects without reading the pack or sidecars again", async () => {
    const tree = await makeTree();
    const commit = await makeCommit(tree.oid, "budgeted connectivity commit");
    const unreachable = await makeCommit("c".repeat(40), "unreachable");

    const packBytes = await buildPack([
      { type: "tree", payload: tree.payload },
      { type: "commit", payload: commit.payload },
      { type: "commit", payload: unreachable.payload },
    ]);

    const packKey = "test/conn-budget.pack";
    const repoId = uniqueRepoId();
    const { resolveResult } = await indexPack(packKey, packBytes, repoId);

    const statuses: ReceiveStatus[] = [{ ref: "refs/heads/main", ok: true }];
    const labels: string[] = [];
    const cacheCtx = createTestCacheContext("http://localhost/test", 10);
    cacheCtx.memo = { ...cacheCtx.memo, limiter: makeTracingLimiter(labels) };

    const verified = await runPackConnectivityCheck({
      env,
      repoId,
      newPackKey: packKey,
      newIdxView: resolveResult.idxView,
      newRefs: resolveResult.newRefs,
      newPackSize: packBytes.byteLength,
      activeCatalog: [],
      commands: [{ oldOid: "0".repeat(40), newOid: commit.oid, ref: "refs/heads/main" }],
      statuses,
      log,
      cacheCtx,
    });

    expect(statuses[0].ok).toBe(true);
    expect(verified[findOidIndex(resolveResult.idxView, commit.oid)]).toBe(1);
    expect(verified[findOidIndex(resolveResult.idxView, tree.oid)]).toBe(1);
    expect(verified[findOidIndex(resolveResult.idxView, unreachable.oid)]).toBe(0);
    expect(labels).toEqual([]);
    expect(cacheCtx.memo?.subreqBudget).toBe(10);
  });

  it.each(["present", "missing"])(
    "walks unproven active parents and trees with a %s sidecar",
    async (sidecar) => {
      const repoId = uniqueRepoId();

      const blob = new TextEncoder().encode("legacy content");
      const baseTree = await makeTree(
        buildTreePayload([
          { mode: "100644", name: "file", oid: await computeOid("blob", blob) },
          { mode: "160000", name: "module", oid: "e".repeat(40) },
        ])
      );
      const parentCommit = await makeCommit(baseTree.oid, "base commit");
      const incompleteTree = await makeTree(
        buildTreePayload([{ mode: "100644", name: "missing", oid: "f".repeat(40) }])
      );
      const incompleteParent = await makeCommit(incompleteTree.oid, "unreferenced");
      const basePackKey = `test/${repoId}/conn-active-base.pack`;
      const basePack = await buildPack([
        { type: "blob", payload: blob },
        { type: "tree", payload: baseTree.payload },
        { type: "commit", payload: parentCommit.payload },
        { type: "tree", payload: incompleteTree.payload },
        { type: "commit", payload: incompleteParent.payload },
      ]);
      const baseIndexed = await indexPack(basePackKey, basePack, repoId);
      if (sidecar === "missing") await env.REPO_BUCKET.delete(packRefsKey(basePackKey));

      const child = await makeCommit(baseTree.oid, "child", [parentCommit.oid]);
      const broken = await makeCommit(baseTree.oid, "broken", [incompleteParent.oid]);
      const newPackKey = `test/${repoId}/conn-active-new.pack`;
      const newPack = await buildPack([
        { type: "commit", payload: child.payload },
        { type: "commit", payload: broken.payload },
      ]);
      const newIndexed = await indexPack(newPackKey, newPack, repoId);

      const commands = [
        { oldOid: zero40(), newOid: child.oid, ref: "refs/heads/main" },
        { oldOid: zero40(), newOid: broken.oid, ref: "refs/heads/broken" },
        { oldOid: zero40(), newOid: incompleteTree.oid, ref: "refs/tags/incomplete" },
      ];
      const statuses = commands.map(({ ref }) => ({ ref, ok: true }));
      const labels: string[] = [];
      const cacheCtx = createTestCacheContext("http://localhost/test", 10);
      cacheCtx.memo = { ...cacheCtx.memo, limiter: makeTracingLimiter(labels) };

      const verified = await runPackConnectivityCheck({
        env,
        repoId,
        newPackKey,
        newIdxView: newIndexed.resolveResult.idxView,
        newRefs: newIndexed.resolveResult.newRefs,
        newPackSize: newIndexed.head.size,
        activeCatalog: [baseIndexed.row],
        commands,
        statuses,
        log,
        cacheCtx,
      });

      expect(statuses).toEqual([
        { ref: "refs/heads/main", ok: true },
        { ref: "refs/heads/broken", ok: false, msg: "missing-objects" },
        { ref: "refs/tags/incomplete", ok: false, msg: "missing-objects" },
      ]);
      expect(verified[findOidIndex(newIndexed.resolveResult.idxView, child.oid)]).toBe(1);
      expect(verified[findOidIndex(newIndexed.resolveResult.idxView, broken.oid)]).toBe(0);
      expect(labels.filter((label) => label === "r2:get-pack-refs")).toHaveLength(1);
      expect(labels.includes("r2:get-range")).toBe(sidecar === "missing");
      expect(cacheCtx.memo?.subreqBudget).toBe(10 - labels.length);
    }
  );

  it.each([
    { graph: "verified", accepted: true },
    { graph: "invalid", accepted: false },
  ])(
    "stops at a $graph parent graph without opening its older tree pack",
    async ({ graph, accepted }) => {
      const repoId = uniqueRepoId();
      const tree = await makeTree();
      const parent = await makeCommit(tree.oid, "parent");
      const older = await indexPack(
        `test/${repoId}/tree.pack`,
        await buildPack([{ type: "tree", payload: tree.payload }]),
        repoId
      );
      // Model a previous successful receive that proved its one staged row.
      const previous = await indexPack(
        `test/${repoId}/parent.pack`,
        await buildPack([{ type: "commit", payload: parent.payload }]),
        repoId,
        async () => Uint8Array.of(1)
      );
      if (graph === "invalid") {
        await env.REPO_BUCKET.put(packRefsKey(previous.row.packKey), Uint8Array.of(0));
      }

      const root = await makeTree(
        buildTreePayload([{ mode: "160000", name: "module", oid: "d".repeat(40) }])
      );
      const child = await makeCommit(root.oid, "child", [parent.oid]);
      const pack = await buildPack([
        { type: "tree", payload: root.payload },
        { type: "commit", payload: child.payload },
      ]);
      const newPackKey = `test/${repoId}/child.pack`;
      const { resolveResult } = await indexPack(newPackKey, pack, repoId);
      const labels: string[] = [];
      const cacheCtx = createTestCacheContext("http://localhost/test");
      cacheCtx.memo = { limiter: makeTracingLimiter(labels) };
      const ref = "refs/heads/main";
      const statuses = [{ ref, ok: true }];
      await runPackConnectivityCheck({
        env,
        repoId,
        newPackKey,
        newIdxView: resolveResult.idxView,
        newRefs: resolveResult.newRefs,
        newPackSize: pack.byteLength,
        activeCatalog: [previous.row, older.row],
        commands: [{ ref, oldOid: parent.oid, newOid: child.oid }],
        statuses,
        cacheCtx,
        log,
      });
      expect(statuses[0].ok).toBe(accepted);
      expect(labels).toEqual(["r2:get-pack-idx", "r2:get-pack-refs"]);
    }
  );

  it("stops probing active indexes on cancellation without rejecting the current ref", async () => {
    const repoId = uniqueRepoId();
    const commit = await makeCommit("f".repeat(40), "requires an active tree");
    const pack = await buildPack([{ type: "commit", payload: commit.payload }]);
    const newPackKey = `test/${repoId}/incoming.pack`;
    const { resolveResult } = await indexPack(newPackKey, pack, repoId);
    const abort = new AbortController();
    const labels: string[] = [];
    const cacheCtx = createTestCacheContext("http://localhost/test", 10);
    cacheCtx.memo = {
      ...cacheCtx.memo,
      limiter: {
        async run(label, fn) {
          labels.push(label);
          const result = await fn();
          abort.abort(new Error("cancelled during index read"));
          return result;
        },
      },
    };
    const commands = ["main", "topic"].map((name) => ({
      oldOid: zero40(),
      newOid: commit.oid,
      ref: `refs/heads/${name}`,
    }));
    const statuses = commands.map(({ ref }) => ({ ref, ok: true }));
    await expect(
      runPackConnectivityCheck({
        env,
        repoId,
        newPackKey,
        newIdxView: resolveResult.idxView,
        newRefs: resolveResult.newRefs,
        newPackSize: pack.byteLength,
        activeCatalog: ["one", "two"].map((name) =>
          makeActiveCatalogRow({
            packKey: `test/${repoId}/${name}.pack`,
            packBytes: pack.byteLength,
            objectCount: 1,
            idxBytes: resolveResult.idxBytes,
          })
        ),
        commands,
        statuses,
        log,
        cacheCtx,
        signal: abort.signal,
      })
    ).rejects.toThrow("cancelled during index read");
    expect(statuses).toEqual(commands.map(({ ref }) => ({ ref, ok: true })));
    expect(labels).toEqual(["r2:get-pack-idx"]);
    expect(cacheCtx.memo.subreqBudget).toBe(9);
  });

  it("retains direct commit checks through a staged tag and a legacy tag", async () => {
    const repoId = uniqueRepoId();
    const commit = await makeCommit("f".repeat(40), "old commit with a missing tree");
    const legacyTag = new TextEncoder().encode(`object ${commit.oid}\ntype commit\ntag legacy\n\n`);
    const legacyPack = await buildPack([
      { type: "commit", payload: commit.payload },
      { type: "tag", payload: legacyTag },
    ]);
    const packKey = `test/${repoId}/legacy.pack`;
    const legacy = await indexPack(packKey, legacyPack, repoId);
    await env.REPO_BUCKET.delete(packRefsKey(packKey));
    const tag = new TextEncoder().encode(
      `object ${await computeOid("tag", legacyTag)}\ntype tag\ntag new\n\n`
    );
    const pack = await buildPack([{ type: "tag", payload: tag }]);
    const newPackKey = `test/${repoId}/new.pack`;
    const { resolveResult } = await indexPack(newPackKey, pack, repoId);
    const ref = "refs/tags/new";
    const statuses = [{ ref, ok: true }];
    const labels: string[] = [];
    const cacheCtx = createTestCacheContext("http://localhost/test", 10);
    cacheCtx.memo = { ...cacheCtx.memo, limiter: makeTracingLimiter(labels) };

    await runPackConnectivityCheck({
      env,
      repoId,
      newPackKey,
      newIdxView: resolveResult.idxView,
      newRefs: resolveResult.newRefs,
      newPackSize: pack.byteLength,
      activeCatalog: [legacy.row],
      commands: [{ oldOid: zero40(), newOid: await computeOid("tag", tag), ref }],
      statuses,
      log,
      cacheCtx,
    });

    expect(statuses).toEqual([{ ref, ok: false, msg: "missing-objects" }]);
    expect(labels).toContain("r2:get-range");
    expect(cacheCtx.memo?.subreqBudget).toBe(10 - labels.length);
    expect(cacheCtx.memo?.packedObjects).toBeUndefined();
    expect(cacheCtx.memo?.idxViews?.has(newPackKey)).toBeFalsy();
  });

  it("does not leak the staged pack back into the caller cache memo", async () => {
    const tree = await makeTree();
    const commit = await makeCommit(tree.oid, "scoped commit");
    const repoId = uniqueRepoId();

    const packKey = "test/conn-scoped-memo.pack";
    const packBytes = await buildPack([
      { type: "tree", payload: tree.payload },
      { type: "commit", payload: commit.payload },
    ]);
    const indexed = await indexPack(packKey, packBytes, repoId);

    const statuses: ReceiveStatus[] = [{ ref: "refs/heads/main", ok: true }];
    const cacheCtx = createTestCacheContext("http://localhost/test", 20);

    await runPackConnectivityCheck({
      env,
      repoId,
      newPackKey: packKey,
      newIdxView: indexed.resolveResult.idxView,
      newRefs: indexed.resolveResult.newRefs,
      newPackSize: indexed.head.size,
      activeCatalog: [],
      commands: [{ oldOid: "0".repeat(40), newOid: commit.oid, ref: "refs/heads/main" }],
      statuses,
      log,
      cacheCtx,
    });

    expect(statuses[0].ok).toBe(true);
    expect(cacheCtx.memo?.packCatalog).toBeUndefined();
    expect(cacheCtx.memo?.idxViews?.has(packKey)).toBeFalsy();
    await expect(findObject(env, repoId, commit.oid, cacheCtx)).resolves.toBeUndefined();
  });
});
