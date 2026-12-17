import { describe, expect, it } from "vitest";
import { env, exports as workerExports } from "cloudflare:workers";
import { objKey } from "@/worker/do/repo/repoState";
import { buildObjectCacheKey, cachePutObject, markRequestPrivate } from "@/worker/cache";
import { readBlob, readObjectRaw } from "@/worker/git/operations/read/objects";
import { readObject } from "@/worker/git/object-store";
import { runDOWithRetry, seedPackedRepo, uniqueRepoId } from "./util/test-helpers";
import { createTestCacheContext } from "./util/pack-first";
import { setupRepoForTests } from "./util/repoSeed";

describe("packed object store reads", () => {
  it("matches the UI reader and still works after loose objects are deleted", async () => {
    const repoId = `o/${uniqueRepoId("pack-object-store")}`;
    const id = env.REPO_DO.idFromName(repoId);
    const getStub = () => env.REPO_DO.get(id);
    const {
      getStub: seededStub,
      blob,
      tree,
      commit,
      tag,
      objectOids,
    } = await seedPackedRepo({
      env,
      repoId,
      getStub,
    });

    for (const obj of [blob, tree, commit, tag]) {
      const raw = await readObjectRaw(env, repoId, obj.oid);
      const packed = await readObject(env, repoId, obj.oid);
      expect(raw?.type).toBe(packed?.type);
      expect(raw?.payload).toEqual(packed?.payload);
    }

    await runDOWithRetry(seededStub, async (_instance, state) => {
      for (const oid of objectOids) await state.storage.delete(objKey(oid));
    });

    for (const obj of [blob, tree, commit, tag]) {
      const packed = await readObject(env, repoId, obj.oid);
      expect(packed?.type).toBe(
        obj === blob ? "blob" : obj === tree ? "tree" : obj === commit ? "commit" : "tag"
      );
      expect(packed?.payload).toEqual(obj.raw.subarray(obj.raw.indexOf(0) + 1));
    }
  });

  it("keeps preview limits local to the caller on packed, cached and memoized reads", async () => {
    const repoId = `o/${uniqueRepoId("pack-preview")}`;
    const getStub = () => env.REPO_DO.get(env.REPO_DO.idFromName(repoId));
    const { blob } = await seedPackedRepo({ env, repoId, getStub });
    const url = `https://example.com/${repoId}/blob?ref=${blob.oid}`;
    const payload = blob.raw.subarray(blob.raw.indexOf(0) + 1);
    const privateCtx = createTestCacheContext(url);
    markRequestPrivate(privateCtx);
    const limit = payload.byteLength - 1;
    const tooLarge = { type: "blob", tooLarge: true, size: payload.byteLength, content: null };
    expect(await readBlob(env, repoId, blob.oid, privateCtx, limit)).toEqual(tooLarge);
    expect(privateCtx.memo?.packedObjects?.has(blob.oid)).not.toBe(true);
    expect((await readBlob(env, repoId, blob.oid, privateCtx, payload.byteLength)).content).toEqual(
      payload
    );
    expect(await readBlob(env, repoId, blob.oid, privateCtx, limit)).toEqual(tooLarge);

    const publicCtx = createTestCacheContext(url);
    await cachePutObject(buildObjectCacheKey(publicCtx.req, repoId, blob.oid), "blob", payload);
    expect(await readBlob(env, repoId, blob.oid, publicCtx, limit)).toEqual(tooLarge);
    expect(publicCtx.memo?.packCatalog).toBeUndefined();
  });

  it("preserves raw responses in streaming mode", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-streaming-raw");
    await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    const id = env.REPO_DO.idFromName(repoId);
    const getStub = () => env.REPO_DO.get(id);
    const { blob } = await seedPackedRepo({ env, repoId, getStub });

    const res = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/raw?oid=${encodeURIComponent(blob.oid)}&name=hello.txt`
    );
    expect(res.status).toBe(200);
    expect(res.headers.get("content-type")).toContain("text/plain");
    expect(await res.text()).toBe("hello from packed storage\n");

    const packed = await readObject(env, repoId, blob.oid);
    expect(packed?.type).toBe("blob");
    expect(packed?.payload).toEqual(blob.raw.subarray(blob.raw.indexOf(0) + 1));
  });
});
