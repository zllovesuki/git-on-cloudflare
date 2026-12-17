import { describe, expect, it, vi } from "vitest";
import { env, exports as workerExports } from "cloudflare:workers";
import { getRepoStub } from "@/worker/common";
import type { DebugStateSnapshot } from "@/worker/do/repo/debug";
import type { PreviewCompactionResult } from "@/worker/do/repo/catalog";
import { computeOid } from "@/worker/git/core/objects";
import { readObject } from "@/worker/git/object-store";
import type { CachedObject } from "@/worker/cache";
import { compactionPackKey, packIndexKey, packRefsKey } from "@/worker/keys";
import { SubrequestLimiter } from "@/worker/git/operations/limits";
import { postFetch, readFetchPack, readFetchOids } from "./util/fetch-protocol";
import { buildReceiveBody, expectReportStatus } from "./util/streaming-helpers";
import {
  deleteLooseObjectCopies,
  readRepoCatalogState,
  uniqueRepoId,
  runAlarmWithRetry,
  runDOWithRetry,
  seedPackedRepoState,
  buildTreePayload,
  buildPack,
  makeCommit,
  makeTree,
  buildAppendOnlyDelta,
  postReceivePack,
  zero40,
} from "./util/test-helpers";
import { setupRepoForTests } from "./util/repoSeed";
import { seedPackFirstRepo } from "./util/pack-first";
import { COMPACTION_DELETE_PREFIX, type PendingCompactionDelete } from "@/worker/do/repo/repoState";
import {
  getDb,
  getPackCatalogRow,
  listActivePackCatalog,
  upsertPackCatalogRow,
} from "@/worker/do/repo/db";
import { AUTO_COMPACTION_MAX_SOURCE_OBJECTS } from "@/worker/do/repo/catalog/compaction/plan";
import { createQueueSendResponse, runQueueMessage } from "./util/queue";
import {
  compactOnce,
  deleteSupersededOnce,
  collectPackObjects,
  pushOverflowingStreamingHistory,
} from "./util/compaction-helpers";

async function getDebugState(repoId: string, cookieHeader: string) {
  const response = await workerExports.default.fetch(
    `https://example.com/${repoId}/admin/debug-state`,
    { headers: { Cookie: cookieHeader } }
  );
  expect(response.status).toBe(200);
  return await response.json<DebugStateSnapshot>();
}

async function pushOverflowingRepo(prefix: string, updates = 4) {
  const owner = "o";
  const repo = uniqueRepoId(prefix);
  const { cookieHeader, doName: repoId } = await setupRepoForTests(env, owner, repo);
  const seeded = await seedPackFirstRepo(repoId);
  const pushed = await pushOverflowingStreamingHistory({
    owner,
    repo,
    repoId,
    startingCommitOid: seeded.nextCommit.oid,
    updates,
  });
  return { repoId, cookieHeader, seeded, pushed };
}

async function adminCompaction(
  repoId: string,
  cookieHeader: string,
  action: "preview" | "request" | "clear"
) {
  return await workerExports.default.fetch(`https://example.com/${repoId}/admin/compact`, {
    method: action === "clear" ? "DELETE" : "POST",
    headers: {
      Cookie: cookieHeader,
      "Content-Type": "application/json",
      Origin: "https://example.com",
    },
    body:
      action === "clear"
        ? undefined
        : JSON.stringify(action === "request" ? { dryRun: false } : {}),
  });
}

async function seedCompactionWindow() {
  const repoId = uniqueRepoId("compaction-window");
  const getStub = () => getRepoStub(env, repoId);
  const packs = [];
  for (let index = 0; index < 5; index++) {
    const payload = new TextEncoder().encode(`object ${index}`);
    const packBytes = await buildPack([{ type: "blob", payload }]);
    packs.push({ name: `pack-${index}.pack`, packBytes });
  }
  const { packKeys } = await seedPackedRepoState({ env, repoId, getStub, packs });
  expect((await getStub().requestCompaction()).status).toBe("queued");
  return { repoId, getStub, packKeys };
}

// The newest non-source pack can encode the same OID as an identity delta.
// Give its full base a home in a source pack and connect all four commits so
// a clone exercises every object from the compacted history.
async function buildSharedBlobHistory() {
  const sharedPayload = new TextEncoder().encode("shared content\n");
  const sharedOid = await computeOid("blob", sharedPayload);
  const sourceOids = [sharedOid];
  const sourcePacks = [];
  let tip = "";
  for (let i = 0; i < 4; i++) {
    const payload = new TextEncoder().encode(`source content ${i}\n`);
    const oid = await computeOid("blob", payload);
    const entries = [{ mode: "100644", name: `file-${i}.txt`, oid }];
    const objects: CachedObject[] = [{ type: "blob", payload }];
    if (i === 0) {
      entries.push({ mode: "100644", name: "shared.txt", oid: sharedOid });
      objects.unshift({ type: "blob", payload: sharedPayload });
    }
    const tree = await makeTree(buildTreePayload(entries));
    const commit = await makeCommit(tree.oid, `source ${i}\n`, tip ? [tip] : []);
    objects.push(
      { type: "tree", payload: tree.payload },
      { type: "commit", payload: commit.payload }
    );
    sourceOids.push(oid, tree.oid, commit.oid);
    sourcePacks.push({ name: `pack-source-${i}.pack`, packBytes: await buildPack(objects) });
    tip = commit.oid;
  }
  const identityDelta = buildAppendOnlyDelta(sharedPayload, new Uint8Array(0));
  return { sourcePacks, sourceOids, tip, sharedPayload, sharedOid, identityDelta };
}

describe("streaming compaction", () => {
  it("recovers a lost commit reply and retries missed superseded deletion from the alarm", async () => {
    const { repoId, getStub, packKeys } = await seedCompactionWindow();
    const doId = getStub().id.toString();
    const run = SubrequestLimiter.prototype.run;
    const rpc = vi.spyOn(SubrequestLimiter.prototype, "run").mockImplementation(async function (
      this: SubrequestLimiter,
      label,
      fn
    ) {
      const result = await run.call(this, label, fn);
      if (label === "do:commit-compaction") throw new Error("lost commit reply");
      return result;
    });
    const send = vi
      .spyOn(env.REPO_TASKS_QUEUE, "send")
      .mockRejectedValueOnce(new Error("queue unavailable"))
      .mockResolvedValue(createQueueSendResponse());
    try {
      expect(await compactOnce(repoId)).toEqual({ acked: true, retried: false });
      expect(rpc).toHaveBeenCalledWith("do:resolve-compaction-publication", expect.any(Function));
      const target = (await getStub().getActivePackCatalog()).find(
        (pack) => pack.kind === "compact"
      );
      if (!target) throw new Error("expected the compacted pack");
      expect(await collectPackObjects([target.packKey])).toMatchObject([
        { exists: true, idxExists: true, refsExists: true },
      ]);

      const cleanupId = await runDOWithRetry(getStub, async (_instance, state) => {
        const pending = await state.storage.list<PendingCompactionDelete>({
          prefix: COMPACTION_DELETE_PREFIX,
        });
        expect(pending.size).toBe(1);
        const [key, record] = [...pending][0];
        expect(record.result.targetPackKey).toBe(target.packKey);
        expect(record.retryAt).toBeGreaterThan(Date.now());
        await state.storage.put(key, { ...record, retryAt: Date.now() - 1 });
        return key.slice(COMPACTION_DELETE_PREFIX.length);
      });
      const deletion = {
        kind: "compaction-delete",
        doId,
        cleanupId,
        packKeys: packKeys.slice(1).reverse(),
      };
      expect(await runAlarmWithRetry(getStub)).toBe(true);
      expect(send).toHaveBeenCalledWith(deletion);
      expect((await runQueueMessage(deletion)).acked).toBe(true);
      expect((await runQueueMessage(deletion)).acked).toBe(true);
      await runDOWithRetry(getStub, async (_instance, state) => {
        expect((await state.storage.list({ prefix: COMPACTION_DELETE_PREFIX })).size).toBe(0);
      });
      expect(await env.REPO_BUCKET.head(target.packKey)).not.toBeNull();
    } finally {
      rpc.mockRestore();
      send.mockRestore();
    }
  });

  it("rejects an expired compaction token before alarm cleanup", async () => {
    const { getStub } = await seedCompactionWindow();
    const begin = await getStub().beginCompaction();
    if (!begin.ok) throw new Error("expected compaction to begin");
    const token = begin.lease.token;
    const packKey = compactionPackKey(getStub().id.toString(), token);
    await runDOWithRetry(getStub, async (_instance, state) => {
      await state.storage.put("compactLease", { ...begin.lease, expiresAt: Date.now() - 1 });
    });
    const result = await getStub().commitCompaction({
      token,
      sourcePacks: begin.sourcePacks,
      targetTier: begin.targetTier,
      packsetVersion: begin.packsetVersion,
      stagedPack: { packKey, packBytes: 100, idxBytes: 100, objectCount: 4 },
    });
    expect(result).toMatchObject({
      status: "retry",
      reason: "lease-mismatch",
      cleanupAllowed: true,
    });
    expect(await getStub().getActivePackCatalog()).toEqual(begin.activeCatalog);
  });

  it("does not open a non-source index when the chosen packs have no external bases", async () => {
    const { repoId, getStub, packKeys } = await seedCompactionWindow();
    // The first seeded pack is newest, outside the four-pack source window.
    await env.REPO_BUCKET.delete(packIndexKey(packKeys[0]));
    expect(await compactOnce(repoId)).toEqual({ acked: true, retried: false });
    expect(await getStub().getActivePackCatalog()).toHaveLength(2);
  });

  it("loads a skipped base pack on demand for a thin compaction source", async () => {
    const repoId = uniqueRepoId("compaction-external-base");
    const getStub = () => getRepoStub(env, repoId);
    const base = new TextEncoder().encode("base");
    const baseOid = await computeOid("blob", base);
    const delta = buildAppendOnlyDelta(base, new TextEncoder().encode("-updated"));
    const packs = [];
    for (let i = 0; i < 3; i++) {
      const packBytes = await buildPack([
        { type: "blob", payload: new TextEncoder().encode(`value ${i}`) },
      ]);
      packs.push({ name: `full-${i}.pack`, packBytes });
    }
    packs.push({
      name: "thin.pack",
      packBytes: await buildPack([{ type: "ref-delta", baseOid, delta }]),
    });
    packs.push({
      name: "base.pack",
      packBytes: await buildPack([{ type: "blob", payload: base }]),
    });
    const { packKeys } = await seedPackedRepoState({ env, repoId, getStub, packs });
    await runDOWithRetry(getStub, async (_instance, state) => {
      const db = getDb(state.storage);
      const row = await getPackCatalogRow(db, packKeys[4]);
      if (!row) throw new Error("missing external base");
      await upsertPackCatalogRow(db, {
        ...row,
        objectCount: AUTO_COMPACTION_MAX_SOURCE_OBJECTS + 1,
      });
    });
    expect((await getStub().requestCompaction()).status).toBe("queued");
    expect(await compactOnce(repoId)).toEqual({ acked: true, retried: false });
    const target = (await getStub().getActivePackCatalog()).find((pack) => pack.kind === "compact");
    // The four source objects require one additional base in the rewritten pack.
    expect(target?.objectCount).toBe(5);
  });

  it("a blocked rewrite cannot clear a newer packset's compaction request", async () => {
    const { getStub } = await seedCompactionWindow();
    const begin = await getStub().beginCompaction();
    if (!begin.ok) throw new Error("expected compaction to begin");
    await runDOWithRetry(getStub, async (_instance, state) => {
      await state.storage.put("packsetVersion", begin.packsetVersion + 1);
    });
    expect(await getStub().abortCompaction(begin.lease.token, begin.packsetVersion)).toBe(true);
    expect((await getStub().previewCompaction()).queued).toBe(true);
  });

  it("preserves the superseded row when manual deletion fails partway through", async () => {
    const { repoId, getStub, packKeys } = await seedCompactionWindow();
    expect((await compactOnce(repoId)).acked).toBe(true);
    const key = packKeys[1];
    await runDOWithRetry(getStub, async (instance, state) => {
      const failure = vi
        .spyOn(instance.env.REPO_BUCKET, "delete")
        .mockRejectedValueOnce(new Error("unavailable"));
      try {
        expect(await instance.removePack(key)).toMatchObject({
          removed: false,
          deletedMetadata: false,
          deletedPack: false,
          deletedIndex: true,
        });
        expect((await getPackCatalogRow(getDb(state.storage), key))?.state).toBe("superseded");
      } finally {
        failure.mockRestore();
      }
    });
    expect((await getStub().removePack(key)).removed).toBe(true);
  });

  it("previews a compaction window without enqueueing and schedules an explicit request", async () => {
    const send = vi
      .spyOn(env.REPO_TASKS_QUEUE, "send")
      .mockResolvedValue(createQueueSendResponse());
    try {
      const { repoId, cookieHeader } = await pushOverflowingRepo("stream-compaction-admin");
      send.mockClear();
      const preview = await adminCompaction(repoId, cookieHeader, "preview");
      expect(preview.status).toBe(200);
      const body = await preview.json<PreviewCompactionResult>();
      expect(body).toMatchObject({
        action: "preview",
        status: "ok",
        plan: { sourceTier: 0, targetTier: 1 },
      });
      expect(body.plan?.sourcePacks).toHaveLength(4);
      expect(send).not.toHaveBeenCalled();

      const request = await adminCompaction(repoId, cookieHeader, "request");
      expect(request.status).toBe(202);
      expect(await request.json()).toMatchObject({
        action: "request",
        status: "queued",
        shouldEnqueue: true,
      });
      expect(send).toHaveBeenCalledWith({
        kind: "compaction",
        doId: env.REPO_DO.idFromName(repoId).toString(),
        repoId,
      });
    } finally {
      send.mockRestore();
    }
  });

  it("keeps the admin request queued when sending the queue message fails", async () => {
    const send = vi
      .spyOn(env.REPO_TASKS_QUEUE, "send")
      .mockResolvedValue(createQueueSendResponse());
    try {
      const { repoId, cookieHeader, seeded } = await pushOverflowingRepo(
        "stream-compaction-admin-enqueue-failure"
      );
      // Clear the request from the push so this test proves the admin POST recorded its own work.
      expect((await seeded.getStub().clearCompactionRequest()).cleared).toBe(true);
      send.mockClear().mockRejectedValue(new Error("queue unavailable"));
      const request = await adminCompaction(repoId, cookieHeader, "request");
      expect(request.status).toBe(202);
      expect(await request.json()).toMatchObject({
        action: "request",
        status: "queued",
        shouldEnqueue: true,
      });
      expect((await seeded.getStub().previewCompaction()).queued).toBe(true);
      expect(send).toHaveBeenCalledTimes(1);
    } finally {
      send.mockRestore();
    }
  });

  it("previews compaction plan even after clearing compactionWantedAt", async () => {
    const send = vi
      .spyOn(env.REPO_TASKS_QUEUE, "send")
      .mockResolvedValue(createQueueSendResponse());
    try {
      const { repoId, cookieHeader } = await pushOverflowingRepo(
        "stream-compaction-preview-cleared"
      );
      expect((await adminCompaction(repoId, cookieHeader, "request")).status).toBe(202);
      const clear = await adminCompaction(repoId, cookieHeader, "clear");
      expect(clear.status).toBe(200);
      expect(await clear.json()).toMatchObject({ cleared: true });
      send.mockClear();
      const preview = await adminCompaction(repoId, cookieHeader, "preview");
      expect(preview.status).toBe(200);
      const body = await preview.json<PreviewCompactionResult>();
      expect(body).toMatchObject({ action: "preview", status: "ok", queued: false });
      expect(body.plan?.sourcePacks).toHaveLength(4);
      expect(send).not.toHaveBeenCalled();
    } finally {
      send.mockRestore();
    }
  });

  it("compacts superseded packs and keeps fetch and raw reads correct without loose objects", async () => {
    const { repoId, cookieHeader, seeded, pushed } =
      await pushOverflowingRepo("stream-compaction-run");

    await deleteLooseObjectCopies(env, seeded.getStub, [
      ...seeded.objectOids,
      ...pushed.objectOids,
    ]);

    const compacted = await compactOnce(repoId);
    expect(compacted.acked).toBe(true);
    expect(compacted.retried).toBe(false);

    const stateAfterCompaction = await getDebugState(repoId, cookieHeader);
    expect(stateAfterCompaction.compaction.queued).toBe(false);
    expect(stateAfterCompaction.activePacks.some((pack) => pack.kind === "compact")).toBe(true);
    expect(stateAfterCompaction.supersededPacks.length).toBe(4);

    const supersededPackKeys = stateAfterCompaction.supersededPacks.map((pack) => pack.key);
    const beforeDelete = await collectPackObjects(supersededPackKeys);
    expect(beforeDelete.every((entry) => entry.exists && entry.idxExists && entry.refsExists)).toBe(
      true
    );

    const rawResponse = await workerExports.default.fetch(
      `https://example.com/${repoId}/raw?oid=${pushed.objectOids.at(-3)}&name=README.md`
    );
    expect(rawResponse.status).toBe(200);
    expect(await rawResponse.text()).toBe("streaming update 3\n");

    const fetchResponse = await postFetch(repoId, {
      wants: [pushed.currentCommitOid],
      haves: [seeded.nextCommit.oid],
      done: true,
    });
    const { pack } = await readFetchPack(fetchResponse);
    expect(await readFetchOids(pack)).toContain(pushed.currentCommitOid);

    const deleted = await deleteSupersededOnce(repoId, supersededPackKeys);
    expect(deleted.acked).toBe(true);
    expect(deleted.retried).toBe(false);

    const afterDelete = await collectPackObjects(supersededPackKeys);
    expect(
      afterDelete.every((entry) => !entry.exists && !entry.idxExists && !entry.refsExists)
    ).toBe(true);

    // The superseded catalog rows remain visible for admin/debug until explicit cleanup.
    const finalState = await getDebugState(repoId, cookieHeader);
    expect(finalState.supersededPacks).toHaveLength(4);
  });

  it("rejects an incomplete merge parent retained by compaction without losing valid history", async () => {
    const owner = "o";
    const repo = uniqueRepoId("compaction-connectivity");
    const { doName: repoId } = await setupRepoForTests(env, owner, repo);
    const getStub = () => getRepoStub(env, repoId);
    const url = `https://example.com/${owner}/${repo}/git-receive-pack`;
    const ref = "refs/heads/main";
    const tree = await makeTree();
    const root = await makeCommit(tree.oid, "root\n");
    const incomplete = await makeCommit("c".repeat(40), "unreferenced commit with missing tree\n");
    const initial = await buildPack([
      { type: "tree", payload: tree.payload },
      { type: "commit", payload: root.payload },
      { type: "commit", payload: incomplete.payload },
    ]);
    const body = buildReceiveBody([{ oldOid: zero40(), newOid: root.oid, ref }], initial);
    await expectReportStatus(await postReceivePack(url, body), ["unpack ok", `ok ${ref}`]);

    const { currentCommitOid: tip, objectOids } = await pushOverflowingStreamingHistory({
      owner,
      repo,
      repoId,
      startingCommitOid: root.oid,
      updates: 4,
    });
    expect(await compactOnce(repoId)).toEqual({ acked: true, retried: false });
    const before = await readRepoCatalogState(getStub);
    const compacted = before.activeCatalog.find((row) => row.kind === "compact");
    if (!compacted) throw new Error("expected a compacted pack");
    const supersededKeys = before.catalog
      .filter((row) => row.state === "superseded")
      .map((row) => row.packKey);
    expect(supersededKeys).toHaveLength(4);
    expect((await deleteSupersededOnce(repoId, supersededKeys)).acked).toBe(true);

    // A missing parent would also be rejected. Prove the incomplete commit
    // survived in the replacement pack while remaining outside main's history.
    expect(await readObject(env, repoId, incomplete.oid)).toMatchObject({
      packKey: compacted.packKey,
      type: "commit",
      payload: incomplete.payload,
    });
    const history = [root.oid, tree.oid, ...objectOids];
    const clone = await readFetchPack(await postFetch(repoId, { wants: [tip], done: true }));
    expect(await readFetchOids(clone.pack)).toEqual([...history].sort());

    async function pushMerge(secondParent: string) {
      const merge = await makeCommit(tree.oid, "merge\n", [tip, secondParent]);
      const pack = await buildPack([{ type: "commit", payload: merge.payload }]);
      const body = buildReceiveBody([{ oldOid: tip, newOid: merge.oid, ref }], pack);
      return { merge, response: await postReceivePack(url, body) };
    }

    const rejected = await pushMerge(incomplete.oid);
    await expectReportStatus(rejected.response, ["unpack ok", `ng ${ref} missing-objects`]);
    expect(await readRepoCatalogState(getStub)).toEqual(before);
    expect(await getStub().getHeadAndRefs()).toEqual({
      head: { target: ref, oid: tip },
      refs: [{ name: ref, oid: tip }],
    });

    // Change only the second parent to a complete commit in the same pack.
    const accepted = await pushMerge(root.oid);
    await expectReportStatus(accepted.response, ["unpack ok", `ok ${ref}`]);
    const updated = await readFetchPack(
      await postFetch(repoId, { wants: [accepted.merge.oid], done: true })
    );
    expect(await readFetchOids(updated.pack)).toEqual([...history, accepted.merge.oid].sort());
  });

  it("skips an oversized base pack when compacting receive-pack overflow", async () => {
    const { repoId, cookieHeader, seeded, pushed } = await pushOverflowingRepo(
      "stream-compaction-large-base"
    );
    const basePackKey = seeded.packKeys[0];
    if (!basePackKey) throw new Error("missing seeded base pack");
    await runDOWithRetry(seeded.getStub, async (_instance, state) => {
      const db = getDb(state.storage);
      const baseRow = await getPackCatalogRow(db, basePackKey);
      if (!baseRow) throw new Error("missing seeded base catalog row");
      await upsertPackCatalogRow(db, {
        ...baseRow,
        objectCount: AUTO_COMPACTION_MAX_SOURCE_OBJECTS + 1,
      });
    });

    const stub = getRepoStub(env, repoId);
    const preview = await stub.previewCompaction();
    expect(preview.status).toBe("ok");
    expect(preview.plan?.sourcePacks.map((pack) => pack.seqLo)).toEqual([2, 3, 4, 5]);

    const compacted = await compactOnce(repoId);
    expect(compacted.acked).toBe(true);
    expect(compacted.retried).toBe(false);

    const stateAfterCompaction = await getDebugState(repoId, cookieHeader);
    expect(stateAfterCompaction.compaction.queued).toBe(false);
    expect(stateAfterCompaction.activePacks.some((pack) => pack.key === basePackKey)).toBe(true);
    expect(stateAfterCompaction.supersededPacks.some((pack) => pack.key === basePackKey)).toBe(
      false
    );
    expect(stateAfterCompaction.supersededPacks.length).toBe(4);

    const rawResponse = await workerExports.default.fetch(
      `https://example.com/${repoId}/raw?oid=${pushed.objectOids.at(-3)}&name=README.md`
    );
    expect(rawResponse.status).toBe(200);
    expect(await rawResponse.text()).toBe("streaming update 3\n");
  });

  it("acks and clears queued compaction when every safe window is over budget", async () => {
    const { repoId, cookieHeader, seeded } = await pushOverflowingRepo(
      "stream-compaction-blocked-budget"
    );
    await runDOWithRetry(seeded.getStub, async (_instance, state) => {
      const db = getDb(state.storage);
      const activeRows = await listActivePackCatalog(db);
      const overBudgetPerPack = Math.floor(AUTO_COMPACTION_MAX_SOURCE_OBJECTS / 4) + 1;
      for (const row of activeRows) {
        await upsertPackCatalogRow(db, {
          ...row,
          objectCount: overBudgetPerPack,
        });
      }
    });

    const compacted = await compactOnce(repoId);
    expect(compacted.acked).toBe(true);
    expect(compacted.retried).toBe(false);

    const stateAfterCompaction = await getDebugState(repoId, cookieHeader);
    expect(stateAfterCompaction.compaction.queued).toBe(false);
    expect(stateAfterCompaction.activePacks.length).toBe(5);
    expect(stateAfterCompaction.supersededPacks).toHaveLength(0);
  });

  it("admin remove deletes pack, idx, and ref sidecar for a superseded pack", async () => {
    const { repoId, cookieHeader } = await pushOverflowingRepo("stream-compaction-admin-remove");
    const compacted = await compactOnce(repoId);
    expect(compacted.acked).toBe(true);
    expect(compacted.retried).toBe(false);

    const stateAfterCompaction = await getDebugState(repoId, cookieHeader);
    const supersededPackKey = stateAfterCompaction.supersededPacks[0]?.key;
    if (!supersededPackKey) throw new Error("missing superseded pack");

    await expect(env.REPO_BUCKET.head(supersededPackKey)).resolves.toBeTruthy();
    await expect(env.REPO_BUCKET.head(packIndexKey(supersededPackKey))).resolves.toBeTruthy();
    await expect(env.REPO_BUCKET.head(packRefsKey(supersededPackKey))).resolves.toBeTruthy();

    const packName = supersededPackKey.split("/").pop();
    if (!packName) throw new Error("missing pack name");

    const deleteResponse = await workerExports.default.fetch(
      `https://example.com/${repoId}/admin/pack/${encodeURIComponent(packName)}`,
      {
        method: "DELETE",
        headers: { Cookie: cookieHeader, Origin: "https://example.com" },
      }
    );
    expect(deleteResponse.status).toBe(200);
    expect(await deleteResponse.json()).toMatchObject({
      ok: true,
      packState: "superseded",
      deletedPack: true,
      deletedIndex: true,
      deletedRefs: true,
      deletedMetadata: true,
    });
    await expect(env.REPO_BUCKET.head(supersededPackKey)).resolves.toBeNull();
    await expect(env.REPO_BUCKET.head(packIndexKey(supersededPackKey))).resolves.toBeNull();
    await expect(env.REPO_BUCKET.head(packRefsKey(supersededPackKey))).resolves.toBeNull();
  });

  it.each(["receive-active", "packset-changed"])(
    "returns retry for %s before compaction commit without changing the catalog",
    async (reason) => {
      const { getStub } = await seedCompactionWindow();
      const begin = await getStub().beginCompaction();
      if (!begin.ok) throw new Error("expected compaction to begin");
      if (reason === "receive-active") {
        expect((await getStub().beginReceive()).ok).toBe(true);
      } else {
        await runDOWithRetry(getStub, async (_instance, state) => {
          await state.storage.put("packsetVersion", begin.packsetVersion + 1);
        });
      }
      const before = await readRepoCatalogState(getStub);
      const token = begin.lease.token;
      const packKey = compactionPackKey(getStub().id.toString(), token);
      const result = await getStub().commitCompaction({
        token,
        sourcePacks: begin.sourcePacks,
        targetTier: begin.targetTier,
        packsetVersion: begin.packsetVersion,
        stagedPack: { packKey, packBytes: 100, idxBytes: 100, objectCount: 4 },
      });
      expect(result).toMatchObject({ status: "retry", reason, cleanupAllowed: true });
      expect(await readRepoCatalogState(getStub)).toEqual(before);
    }
  );

  it("compacts successfully when a non-source pack contains a duplicate identity REF_DELTA", async () => {
    const { cookieHeader, doName: repoId } = await setupRepoForTests(
      env,
      "o",
      uniqueRepoId("stream-compaction-self-ref")
    );
    const getStub = () => getRepoStub(env, repoId);
    const { sourcePacks, tip, sharedOid, identityDelta } = await buildSharedBlobHistory();
    // An identity delta resolves to its own base OID. Selecting this duplicate
    // before the full base would create a cycle during compaction.
    const packBytes = await buildPack([
      { type: "ref-delta", baseOid: sharedOid, delta: identityDelta },
    ]);
    await seedPackedRepoState({
      env,
      repoId,
      getStub,
      packs: [{ name: "pack-newest-dup.pack", packBytes }, ...sourcePacks],
      refs: [{ name: "refs/heads/main", oid: tip }],
      head: { target: "refs/heads/main", oid: tip },
    });

    // Verify compaction plan selects the 4 source packs (oldest tier-0).
    const preState = await getDebugState(repoId, cookieHeader);
    expect(preState.activePacks.length).toBe(5);
    expect(preState.activePacks.filter((p) => p.tier === 0).length).toBe(5);

    // Request and run compaction.
    const stub = getStub();
    const request = await stub.requestCompaction();
    expect(request.status).toBe("queued");

    const result = await compactOnce(repoId);
    expect(result.acked).toBe(true);
    expect(result.retried).toBe(false);

    // Verify post-compaction state: one compacted pack, 4 source packs superseded.
    const postState = await getDebugState(repoId, cookieHeader);
    expect(postState.activePacks.some((p) => p.kind === "compact")).toBe(true);
    expect(postState.supersededPacks.length).toBe(4);
    expect(postState.compaction.queued).toBe(false);
  });

  it("fetch after compaction does not produce duplicate REF_DELTA entries", async () => {
    const { cookieHeader, doName: repoId } = await setupRepoForTests(
      env,
      "o",
      uniqueRepoId("stream-compaction-fetch-dup")
    );
    const getStub = () => getRepoStub(env, repoId);
    const { sourcePacks, sourceOids, tip, sharedPayload, sharedOid, identityDelta } =
      await buildSharedBlobHistory();

    // The child's OFS_DELTA points to an identity REF_DELTA in this pack.
    // Following that local offset must not emit the shared base a second time.
    const suffix = new TextEncoder().encode("extra\n");
    const childOid = await computeOid("blob", new Uint8Array([...sharedPayload, ...suffix]));
    const childDelta = buildAppendOnlyDelta(sharedPayload, suffix);
    const tree = await makeTree(
      buildTreePayload([
        { mode: "100644", name: "child.txt", oid: childOid },
        { mode: "100644", name: "shared.txt", oid: sharedOid },
      ])
    );
    const newestCommit = await makeCommit(tree.oid, "newest with child blob\n", [tip]);
    const newestPackBytes = await buildPack([
      { type: "ref-delta", baseOid: sharedOid, delta: identityDelta },
      { type: "ofs-delta", baseIndex: 0, delta: childDelta },
      { type: "tree", payload: tree.payload },
      { type: "commit", payload: newestCommit.payload },
    ]);
    const newestPack = { name: "pack-newest-fetch-dup.pack", packBytes: newestPackBytes };

    // HEAD = newest commit so the fetch graph reaches objects in every pack.
    await seedPackedRepoState({
      env,
      repoId,
      getStub,
      packs: [newestPack, ...sourcePacks],
      refs: [{ name: "refs/heads/main", oid: newestCommit.oid }],
      head: { target: "refs/heads/main", oid: newestCommit.oid },
    });

    // Run compaction — merges the 4 source packs into one compacted pack.
    // The non-source pack (newest) stays active.
    const stub = getStub();
    await stub.requestCompaction();
    const compactResult = await compactOnce(repoId);
    expect(compactResult.acked).toBe(true);
    expect(compactResult.retried).toBe(false);

    const postState = await getDebugState(repoId, cookieHeader);
    expect(postState.activePacks.some((p) => p.kind === "compact")).toBe(true);

    // Re-index the actual clone on both sides of deletion. Every logical
    // object, including the shared base, must appear exactly once.
    async function cloneOids() {
      const response = await postFetch(repoId, { wants: [newestCommit.oid], done: true });
      const { pack, objectCount } = await readFetchPack(response);
      const oids = await readFetchOids(pack);
      expect(oids).toHaveLength(objectCount);
      expect(new Set(oids).size).toBe(objectCount);
      expect(oids).toEqual([...sourceOids, newestCommit.oid, tree.oid, childOid].sort());
      return oids;
    }

    const before = await cloneOids();
    const supersededKeys = postState.supersededPacks.map((p) => p.key);
    expect(supersededKeys).toHaveLength(4);
    expect((await deleteSupersededOnce(repoId, supersededKeys)).acked).toBe(true);
    expect(await cloneOids()).toEqual(before);
  });

  it("keeps active pack counts bounded after repeated pushes and compaction drains", async () => {
    const { repoId, cookieHeader } = await pushOverflowingRepo("stream-compaction-bounded", 8);
    for (let attempt = 0; attempt < 6; attempt++) {
      const queuedState = await getDebugState(repoId, cookieHeader);
      if (!queuedState.compaction.queued) break;
      const result = await compactOnce(repoId);
      expect(result.acked || result.retried).toBe(true);
    }

    const finalState = await getDebugState(repoId, cookieHeader);
    const counts = new Map<number, number>();
    expect(finalState.compaction.queued).toBe(false);
    expect(finalState.activePacks.length).toBeGreaterThan(0);
    for (const pack of finalState.activePacks) {
      counts.set(pack.tier, (counts.get(pack.tier) || 0) + 1);
    }
    for (const count of counts.values()) {
      expect(count).toBeLessThanOrEqual(4);
    }
  });
});
