import { env } from "cloudflare:workers";
import { expect, test } from "vitest";

import { type CachedObject } from "@/worker/cache";
import { createGitObject, encodeGitObject } from "@/worker/git/core";
import { handleFetchV2Streaming } from "@/worker/git/operations/uploadStream";
import {
  buildServeUploadPackPlan,
  loadUploadPackSnapshot,
} from "@/worker/git/operations/fetch/plan";
import { selectUniquePackEntries } from "@/worker/git/pack/snapshot";
import { packRefsKey } from "@/worker/keys";
import { postFetch, readFetchOids, readFetchPack } from "./util/fetch-protocol";
import { createTestCacheContext, seedPackFirstRepo } from "./util/pack-first";
import { makeTracingLimiter } from "./util/pack-indexer.helpers";
import {
  buildPackRefSnapshotEntry,
  oidFromNumber,
  selectedOids,
  type PackRefTestObject,
} from "./util/pack-ref-index";
import { setupRepoForTests } from "./util/repoSeed";
import {
  buildPack,
  buildTreePayload,
  seedPackedRepoState,
  makeCommit,
  makeTree,
  uniqueRepoId,
} from "./util/test-helpers";

test.each([
  { legacy: false, expected: "only the requested history" },
  { legacy: true, expected: "the index union while a missing legacy sidecar is rebuilt" },
])("a no-have fetch serves $expected", async ({ legacy }) => {
  const repo = uniqueRepoId("selective-clone");
  const repoId = `o/${repo}`;
  await setupRepoForTests(env, "o", repo);
  const seeded = await seedPackFirstRepo(repoId);
  if (legacy) await env.REPO_BUCKET.delete(packRefsKey(seeded.packKeys[0]));

  // Ask for the older commit in a pack that also contains a newer one.
  const response = await postFetch(repoId, { wants: [seeded.baseCommit.oid], done: true });
  const { pack } = await readFetchPack(response);
  const oids = await readFetchOids(pack);
  const expected = legacy
    ? seeded.objectOids
    : [seeded.baseCommit.oid, seeded.baseTree.oid, seeded.baseBlob.oid];
  expect(oids).toEqual([...expected].sort());
});

test("complete walks let a later fetch subtract a cached parent without opening any graphs", async () => {
  const repoId = uniqueRepoId("bitmap-fetch");
  const { baseCommit, nextCommit, nextTree, nextBlob } = await seedPackFirstRepo(repoId);
  const loaded = await loadUploadPackSnapshot(env, repoId);
  if (loaded.type !== "Ready") throw new Error(loaded.reason);
  const { snapshot } = loaded;
  for (const tip of [baseCommit, nextCommit]) {
    await buildServeUploadPackPlan(env, repoId, snapshot, [tip.oid], []);
  }

  // A graph hit in either the isolate or R2 populates the request memo.
  // An exact bitmap difference needs neither.
  const ctx = createTestCacheContext("https://example.com/");
  const plan = await buildServeUploadPackPlan(
    env,
    repoId,
    snapshot,
    [nextCommit.oid],
    [baseCommit.oid],
    undefined,
    ctx
  );
  expect(ctx.memo?.packRefViews).toBeUndefined();
  expect(selectedOids(snapshot.packs, plan.neededEntries).sort()).toEqual(
    [nextCommit.oid, nextTree.oid, nextBlob.oid].sort()
  );
});

test("an incomplete reachable tree fails before the packfile response", async () => {
  const repo = uniqueRepoId("incomplete-tree");
  const repoId = `o/${repo}`;
  await setupRepoForTests(env, "o", repo);
  const payload = buildTreePayload([{ mode: "100644", name: "missing", oid: oidFromNumber(1) }]);
  const tree = await encodeGitObject("tree", payload);
  const packBytes = await buildPack([{ type: "tree", payload }]);
  await seedPackedRepoState({
    env,
    repoId,
    getStub: () => env.REPO_DO.get(env.REPO_DO.idFromName(repoId)),
    packs: [{ name: "missing-child.pack", packBytes }],
  });

  const response = await postFetch(repoId, { wants: [tree.oid], done: true });
  expect(response.status).toBe(503);
  expect(response.headers.get("X-Git-Error")).toBe("missing-referenced-object");
  expect(await response.text()).not.toContain("packfile");
});

test("the index union keeps the first source slot across duplicate runs and packs", () => {
  const objects: PackRefTestObject[] = [1, 2, 3].map((value) => ({
    oid: oidFromNumber(value),
    type: "blob",
    payload: Uint8Array.of(value),
  }));
  const packs = [
    buildPackRefSnapshotEntry({ packKey: "source.pack", objects: [objects[1], objects[1]] }),
    buildPackRefSnapshotEntry({ packKey: "other.pack", objects }),
  ];
  const result = selectUniquePackEntries(packs);
  expect(selectedOids(packs, result)).toEqual(objects.map((object) => object.oid));
  expect([...result.packSlots.subarray(0, result.count)]).toEqual([1, 0, 1]);
});

// Identical Git history, different pack boundaries. Count cold storage calls
// for the entire fetch, including planning before the response is returned.
test.each([1, 8, 24])(
  "fetches a one-file change from %i packs without scanning old history",
  async (count) => {
    const repoId = uniqueRepoId("pack-density");
    const revisions: CachedObject[][] = [];
    const tips: string[] = [];
    const revisionOids: string[][] = [];
    for (let i = 0; i < 24; i++) {
      const payload = new TextEncoder().encode("file revision " + i);
      const blob = await createGitObject("blob", payload);
      const tree = await makeTree(
        buildTreePayload([{ mode: "100644", name: "file", oid: blob.oid }])
      );
      const commit = await makeCommit(tree.oid, "version " + i, tips.slice(-1));
      revisions.push([
        { type: "blob", payload },
        { type: "tree", payload: tree.payload },
        { type: "commit", payload: commit.payload },
      ]);
      tips.push(commit.oid);
      revisionOids.push([commit.oid, tree.oid, blob.oid]);
    }
    const packs = [];
    const width = revisions.length / count;
    for (let i = 0; i < count; i++) {
      const entries = revisions.slice(i * width, (i + 1) * width).flat();
      packs.unshift({ name: "versions-" + i + ".pack", packBytes: await buildPack(entries) });
    }
    await seedPackedRepoState({
      env,
      repoId,
      getStub: () => env.REPO_DO.get(env.REPO_DO.idFromName(repoId)),
      packs,
    });

    async function fetchRange(last: number, common: number) {
      const ctx = createTestCacheContext("https://example.com/");
      const labels: string[] = [];
      ctx.memo = { limiter: makeTracingLimiter(labels) };
      const response = await handleFetchV2Streaming(
        env,
        repoId,
        ["want " + tips[last], "have " + tips[common], "done", "ofs-delta"],
        undefined,
        ctx
      );
      const { pack } = await readFetchPack(response);
      const oids = await readFetchOids(pack);
      expect(oids).toEqual(
        revisionOids
          .slice(common + 1, last + 1)
          .flat()
          .sort()
      );
      return labels.filter((label) => label.startsWith("r2:"));
    }

    const cold = await fetchRange(23, 22);
    // One index and one graph per opened pack, plus one payload read.
    expect(cold.length).toBeLessThanOrEqual(2 * Math.min(count, 2) + 1);
    expect(await fetchRange(23, 22)).toHaveLength(1);
    // A required edge and an explicit want can both lie outside the prefix.
    // They must never be mistaken for missing objects.
    await fetchRange(23, 5);
    await fetchRange(4, 2);
  }
);
