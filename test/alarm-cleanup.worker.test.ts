import { it, expect, vi } from "vitest";
import { env } from "cloudflare:workers";
import { zeroOid } from "@/worker/common/hex";
import { DEFAULT_HEAD } from "@/worker/do/repo/catalog/shared";
import { asTypedStorage, type RepoStateSchema } from "@/worker/do/repo/repoState";
import { doPrefix, packIndexKey, r2PackKey, receivePackKey } from "@/worker/keys";
import { createQueueSendResponse } from "./util/queue";
import {
  type RepoDOStubFactory,
  readRepoCatalogState,
  runAlarmWithRetry,
  runDOWithRetry,
  uniqueRepoId,
  withEnvOverrides,
} from "./util/test-helpers";

function alarmRepo(suffix: string): RepoDOStubFactory {
  const id = env.REPO_DO.idFromName(uniqueRepoId(`alarm/${suffix}`));
  return () => env.REPO_DO.get(id);
}

const hour = 60 * 60 * 1000;

async function scheduleIdleAlarm(getStub: RepoDOStubFactory, lastAccess = Date.now() - hour) {
  await runDOWithRetry(getStub, async (_instance, state) => {
    await state.storage.put("lastAccessMs", lastAccess);
    // Manual alarm dispatch ignores the timestamp. Leave enough time that
    // Miniflare cannot fire this alarm before the test does.
    await state.storage.setAlarm(Date.now() + hour);
  });
  return lastAccess;
}

async function beginFirstReceive(suffix: string) {
  const getStub = alarmRepo(suffix);
  const begin = await getStub().beginReceive();
  if (!begin.ok) throw new Error("expected a receive lease");
  const token = begin.lease.token;
  const packKey = receivePackKey(getStub().id.toString(), token);
  const publication = {
    token,
    commands: [{ ref: DEFAULT_HEAD.target, oldOid: zeroOid(), newOid: "1".repeat(40) }],
    stagedPack: { packKey, packBytes: 100, idxBytes: 100, objectCount: 1 },
  };
  return { getStub, lease: begin.lease, packKey, publication };
}

it("alarm: deletes empty repo storage and R2 objects when idle", async () => {
  const getStub = alarmRepo("empty");
  const prefix = doPrefix(getStub().id.toString());
  const key = r2PackKey(prefix, "tmp.pack");
  await runDOWithRetry(getStub, async (_instance, state) => {
    await state.storage.put({ refs: [], head: DEFAULT_HEAD });
  });
  await scheduleIdleAlarm(getStub);
  await env.REPO_BUCKET.put(key, "pack");
  await env.REPO_BUCKET.put(packIndexKey(key), "index");
  await env.REPO_BUCKET.put(`${prefix}/note.txt`, "hello");

  expect(await runAlarmWithRetry(getStub)).toBe(true);
  expect((await env.REPO_BUCKET.list({ prefix: `${prefix}/` })).objects).toHaveLength(0);
  await runDOWithRetry(getStub, async (_instance, state) => {
    const metadata = await state.storage.get(["refs", "head", "lastAccessMs"]);
    expect(metadata.size).toBe(0);
    expect(await state.storage.getAlarm()).toBeNull();
  });
});

it("alarm: preserves an in-flight first push and wakes at the receive deadline", async () => {
  const { getStub, lease, packKey } = await beginFirstReceive("receiving");
  await env.REPO_BUCKET.put(packKey, "staged");
  await scheduleIdleAlarm(getStub);

  expect(await runAlarmWithRetry(getStub)).toBe(true);
  await runDOWithRetry(getStub, async (_instance, state) => {
    expect(await state.storage.get("receiveLease")).toEqual(lease);
    expect(await state.storage.getAlarm()).toBe(lease.expiresAt);
  });
  expect(await env.REPO_BUCKET.head(packKey)).not.toBeNull();
});

it("alarm: a first push that starts during R2 listing interrupts idle cleanup", async () => {
  const getStub = alarmRepo("receiving-during-purge");
  await runDOWithRetry(getStub, async (instance, state) => {
    await state.storage.put("lastAccessMs", Date.now() - hour);
    const bucket = instance.env.REPO_BUCKET;
    const list = bucket.list.bind(bucket);
    const listing = vi.spyOn(bucket, "list").mockImplementationOnce(async (options) => {
      const begin = await instance.beginReceive();
      if (!begin.ok) throw new Error("expected a receive lease");
      await bucket.put(receivePackKey(state.id.toString(), begin.lease.token), "staged");
      return await list(options);
    });
    try {
      await instance.alarm();
      expect(listing).toHaveBeenCalledOnce();
      const lease = await asTypedStorage<RepoStateSchema>(state.storage).get("receiveLease");
      if (!lease) throw new Error("idle cleanup erased a new lease");
      const key = receivePackKey(state.id.toString(), lease.token);
      expect(await bucket.head(key)).not.toBeNull();
      expect(await state.storage.getAlarm()).not.toBeNull();
    } finally {
      listing.mockRestore();
    }
  });
});

it("receive: an expired token cannot publish before its alarm runs", async () => {
  const { getStub, lease, publication } = await beginFirstReceive("expired-receive");
  await runDOWithRetry(getStub, async (_instance, state) => {
    await state.storage.put("receiveLease", { ...lease, expiresAt: Date.now() - 1 });
  });
  const result = await getStub().finalizeReceive(publication);
  expect(result).toMatchObject({ status: "lease_mismatch", cleanupAllowed: true });
  expect(await getStub().listRefs()).toEqual([]);
  expect(await getStub().getActivePackCatalog()).toEqual([]);
});

it("receive: a failed lease release rolls back the catalog, refs and receipt together", async () => {
  const { getStub, lease, packKey, publication } = await beginFirstReceive("rollback");
  const before = await readRepoCatalogState(getStub);
  await runDOWithRetry(getStub, async (instance, state) => {
    // The lease is the last write in a successful first receive.
    const release = vi
      .spyOn(state.storage, "delete")
      .mockRejectedValueOnce(new Error("release failed"));
    try {
      await expect(instance.finalizeReceive(publication)).rejects.toThrow("release failed");
      expect(release).toHaveBeenCalledWith("receiveLease");
    } finally {
      release.mockRestore();
    }
    expect(await state.storage.get("receiveLease")).toEqual(lease);
    expect(await state.storage.get("lastReceivePublication")).toBeUndefined();
  });
  expect(await getStub().listRefs()).toEqual([]);
  expect(await readRepoCatalogState(getStub)).toEqual(before);
  expect(await getStub().resolveReceivePublication({ token: lease.token, packKey })).toEqual({
    status: "aborted",
  });
});

it("alarm: does not delete a non-empty repo", async () => {
  const getStub = alarmRepo("nonempty");
  const { commitOid } = await getStub().seedMinimalRepo();
  const marker = r2PackKey(doPrefix(getStub().id.toString()), "keep.pack");
  await env.REPO_BUCKET.put(marker, "keep");
  const staleAccess = await scheduleIdleAlarm(getStub);

  expect(await runAlarmWithRetry(getStub)).toBe(true);
  expect(await env.REPO_BUCKET.head(marker)).not.toBeNull();
  await runDOWithRetry(getStub, async (_instance, state) => {
    expect(await state.storage.get("refs")).toEqual([
      { name: DEFAULT_HEAD.target, oid: commitOid },
    ]);
    expect(await state.storage.get("lastAccessMs")).toBe(staleAccess);
    expect(await state.storage.getAlarm()).toBeNull();
  });
});

it("alarm: does not delete repo with no refs but active pack catalog rows", async () => {
  const getStub = alarmRepo("packs-no-refs");
  await getStub().seedMinimalRepo();
  const before = await readRepoCatalogState(getStub);
  expect(before.activeCatalog).toHaveLength(1);
  await runDOWithRetry(getStub, async (_instance, state) => {
    await state.storage.put({ refs: [], head: DEFAULT_HEAD });
  });
  await scheduleIdleAlarm(getStub);

  expect(await runAlarmWithRetry(getStub)).toBe(true);
  expect(await readRepoCatalogState(getStub)).toEqual(before);
  expect(await env.REPO_BUCKET.head(before.activeCatalog[0].packKey)).not.toBeNull();
  await runDOWithRetry(getStub, async (_instance, state) => {
    expect(await state.storage.getAlarm()).toBeNull();
  });
});

it("alarm: re-arms recently active repo for its idle deadline", async () => {
  await withEnvOverrides(env, { REPO_DO_IDLE_MINUTES: "1" }, async () => {
    const getStub = alarmRepo("recent");
    const lastAccess = await scheduleIdleAlarm(getStub, Date.now());
    expect(await runAlarmWithRetry(getStub)).toBe(true);
    await runDOWithRetry(getStub, async (_instance, state) => {
      expect(await state.storage.getAlarm()).toBe(lastAccess + 60_000);
    });
  });
});

it("alarm: re-arms compaction via queue when compactionWantedAt is set", async () => {
  const getStub = alarmRepo("compact-rearm");
  await getStub().seedMinimalRepo();
  const wantedAt = Date.now();
  await runDOWithRetry(getStub, async (_instance, state) => {
    await state.storage.put("compactionWantedAt", wantedAt);
    await state.storage.setAlarm(Date.now() + hour);
  });
  const send = vi.spyOn(env.REPO_TASKS_QUEUE, "send").mockResolvedValue(createQueueSendResponse());
  try {
    expect(await runAlarmWithRetry(getStub)).toBe(true);
    expect(send).toHaveBeenCalledWith({ kind: "compaction", doId: getStub().id.toString() });
    // Delivery does not consume the request. The queue worker still owns that decision.
    await runDOWithRetry(getStub, async (_instance, state) => {
      expect(await state.storage.get("compactionWantedAt")).toBe(wantedAt);
      expect(await state.storage.getAlarm()).not.toBeNull();
    });
  } finally {
    send.mockRestore();
  }
});
