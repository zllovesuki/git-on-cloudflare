import { expect, test } from "vitest";

import {
  readReachabilityBitmap,
  rememberReachabilityBitmap,
} from "@/worker/git/operations/fetch/bitmaps";
import { computeNeededFromPackRefs } from "@/worker/git/operations/fetch/refClosure";
import type { PackRefSnapshotEntry } from "@/worker/git/pack/refIndex";
import { makeActiveCatalogRow } from "./util/pack-indexer.helpers";
import {
  buildPackRefSnapshotEntry,
  oidFromNumber,
  selectedOids,
  treePayload,
  type PackRefTestObject,
} from "./util/pack-ref-index";

function blob(id: number): PackRefTestObject {
  return { oid: oidFromNumber(id), type: "blob", payload: Uint8Array.of(id) };
}

function rememberWalk(packs: PackRefSnapshotEntry[], tip: string) {
  const wants = [tip];
  const walk = computeNeededFromPackRefs({ repoId: "test/bitmaps", packs, wants, haves: [] });
  if (walk.type !== "Ready") throw new Error(walk.type);
  rememberReachabilityBitmap({ packs }, wants, [], walk.neededEntries);
  return walk.neededEntries;
}

test("a cached walk preserves duplicate ownership and crosses word and pack boundaries", () => {
  const blobs = Array.from({ length: 64 }, (_, i) => blob(i + 1));
  const files = [2, 33, 1, 62, 63].map(oidFromNumber);
  const tree: PackRefTestObject = {
    oid: oidFromNumber(100),
    type: "tree",
    payload: treePayload(files.map((oid) => ({ mode: "100644", name: oid, oid }))),
  };
  // The newer pack owns blob 33 at bit 31. Two older copies must stay out.
  const packs = [
    buildPackRefSnapshotEntry({ packKey: "newer.pack", objects: blobs.slice(1, 33) }),
    buildPackRefSnapshotEntry({ packKey: "empty.pack", objects: [] }),
    buildPackRefSnapshotEntry({
      packKey: "older.pack",
      objects: [blobs[0], blobs[32], blobs[32], ...blobs.slice(33), tree],
    }),
  ];
  const original = rememberWalk(packs, tree.oid);
  original.entryIndices.fill(0);
  original.packSlots.fill(0);

  const hit = readReachabilityBitmap({ packs }, [tree.oid], []);
  if (!hit) throw new Error("Expected cached tree");
  expect(selectedOids(packs, hit)).toEqual([...files, tree.oid]);
  expect([...hit.packSlots]).toEqual([0, 0, 2, 2, 2, 2]);
  hit.entryIndices.fill(0);
  hit.packSlots.fill(0);
  const again = readReachabilityBitmap({ packs }, [tree.oid], []);
  if (!again) throw new Error("Expected cached tree");
  expect(selectedOids(packs, again)).toEqual([...files, tree.oid]);
});

test("subtracts only fully cached haves, including overlapping and empty differences", () => {
  const [tree, left, right, merge] = [1, 2, 3, 4].map(oidFromNumber);
  function commit(oid: string, ...parents: string[]): PackRefTestObject {
    const headers = parents.map((parent) => `parent ${parent}\n`).join("");
    return { oid, type: "commit", payload: new TextEncoder().encode(`tree ${tree}\n${headers}\n`) };
  }
  const packs = [
    buildPackRefSnapshotEntry({
      packKey: "merge.pack",
      objects: [
        { oid: tree, type: "tree", payload: treePayload([]) },
        commit(left),
        commit(right),
        commit(merge, left, right),
      ],
    }),
  ];
  const snapshot = { packs };
  rememberWalk(packs, merge);
  rememberWalk(packs, left);
  expect(readReachabilityBitmap(snapshot, [merge], [left, right])).toBeUndefined();
  rememberWalk(packs, right);

  const result = readReachabilityBitmap(snapshot, [merge], [left, right]);
  if (!result) throw new Error("Expected cached difference");
  expect(selectedOids(packs, result)).toEqual([merge]);
  expect(readReachabilityBitmap(snapshot, [left], [merge])).toEqual({
    count: 0,
    packSlots: new Uint32Array(0),
    entryIndices: new Uint32Array(0),
  });
  expect(readReachabilityBitmap(snapshot, [merge], [])?.count).toBe(4);
});

test("ties a tip to the entire immutable snapshot and never learns an incremental result", () => {
  const tip = blob(1);
  const first = buildPackRefSnapshotEntry({ packKey: "first.pack", objects: [tip] });
  const last = buildPackRefSnapshotEntry({ packKey: "last.pack", objects: [blob(2)] });
  const packs = [first, last];
  const wants = [tip.oid];
  const other = oidFromNumber(2);
  const one = { count: 1, packSlots: Uint32Array.of(0), entryIndices: Uint32Array.of(0) };
  const remaining = [
    makeActiveCatalogRow({
      packKey: "deferred.pack",
      packBytes: 100,
      objectCount: 1,
      idxBytes: 20,
    }),
  ];
  rememberReachabilityBitmap({ packs }, wants, [other], one);
  rememberReachabilityBitmap({ packs }, [...wants, other], [], one);
  rememberReachabilityBitmap({ packs, remaining }, wants, [], one);
  expect(readReachabilityBitmap({ packs }, wants, [])).toBeUndefined();
  rememberWalk(packs, tip.oid);
  expect(readReachabilityBitmap({ packs: structuredClone(packs) }, wants, [])).toEqual(one);
  expect(readReachabilityBitmap({ packs }, [other], [])).toBeUndefined();
  expect(readReachabilityBitmap({ packs }, [...wants, other], [])).toBeUndefined();
  expect(readReachabilityBitmap({ packs, remaining }, wants, [])).toBeUndefined();
  expect(readReachabilityBitmap({ packs: [last, first] }, wants, [])).toBeUndefined();
  expect(readReachabilityBitmap({ packs: [first] }, wants, [])).toBeUndefined();
  const replaced = { ...last, packKey: "compacted.pack" };
  expect(readReachabilityBitmap({ packs: [first, replaced] }, wants, [])).toBeUndefined();
  last.idx.count++;
  expect(readReachabilityBitmap({ packs }, wants, [])).toBeUndefined();
  last.idx.count--;
  last.idx.idxChecksum[0] ^= 1;
  expect(readReachabilityBitmap({ packs }, wants, [])).toBeUndefined();
});

test("the byte budget evicts the least recently used tip and skips oversized snapshots", () => {
  // Model just the catalog dimensions. Twelve 250k-row packs cost 375k bytes
  // per tip, so two fit in the isolate budget and the third forces eviction.
  const pack = buildPackRefSnapshotEntry({ packKey: "source.pack", objects: [blob(1)] });
  const packs = Array.from({ length: 12 }, (_, i) => ({
    packKey: `large-${i}.pack`,
    packBytes: pack.packBytes,
    idx: { ...pack.idx, count: 250_000 },
  }));
  const [a, b, c] = [1, 2, 3].map(oidFromNumber);
  const one = { count: 1, packSlots: Uint32Array.of(0), entryIndices: Uint32Array.of(0) };
  rememberReachabilityBitmap({ packs }, [a], [], one);
  rememberReachabilityBitmap({ packs }, [b], [], one);
  expect(readReachabilityBitmap({ packs }, [a], [])).toEqual(one);
  rememberReachabilityBitmap({ packs }, [c], [], one);
  expect(readReachabilityBitmap({ packs }, [b], [])).toBeUndefined();
  const oversized = { packs: [...packs, ...packs, ...packs] };
  rememberReachabilityBitmap(oversized, [a], [], one);
  expect(readReachabilityBitmap(oversized, [a], [])).toBeUndefined();
  expect(readReachabilityBitmap({ packs }, [a], [])).toEqual(one);
  expect(readReachabilityBitmap({ packs }, [c], [])).toEqual(one);
});
