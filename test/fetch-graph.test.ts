import { expect, test } from "vitest";

import { computeNeededFromPackRefs } from "@/worker/git/operations/fetch/refClosure";
import {
  buildPackRefSnapshotEntry,
  oidFromNumber,
  selectedOids,
  treePayload,
  type PackRefTestObject,
} from "./util/pack-ref-index";

const encoder = new TextEncoder();

function commit(oid: string, tree: string, ...parents: string[]): PackRefTestObject {
  const headers = [`tree ${tree}`, ...parents.map((parent) => `parent ${parent}`)];
  return { oid, type: "commit", payload: encoder.encode(headers.join("\n") + "\n\nmessage\n") };
}

function select(objects: PackRefTestObject[], wants: string[], haves: string[]) {
  const pack = buildPackRefSnapshotEntry({ packKey: "fetch-graph.pack", objects });
  const closure = computeNeededFromPackRefs({ repoId: "test/graph", packs: [pack], wants, haves });
  if (closure.type !== "Ready") throw new Error(`Expected a complete graph, got ${closure.type}`);
  return {
    oids: selectedOids([pack], closure.neededEntries),
    stats: closure.stats,
    common: closure.ackOids,
  };
}

test("an unchanged commit tree stops at the matching have beyond the first 128", () => {
  const [wanted, parent, tree, blob] = [1, 2, 3, 4].map(oidFromNumber);
  const unknown = Array.from({ length: 128 }, (_, index) => oidFromNumber(index + 10));
  const result = select(
    [
      commit(wanted, tree, parent),
      commit(parent, tree),
      { oid: tree, type: "tree", payload: treePayload([{ mode: "100644", name: "a", oid: blob }]) },
      { oid: blob, type: "blob", payload: encoder.encode("unchanged") },
    ],
    [wanted],
    [...unknown, parent]
  );
  expect(result.common).toEqual([parent]);
  expect(result.oids).toEqual([wanted]);
  expect(result.stats.edgeVisits).toBe(2);
  expect(result.stats.commonEdgeVisits).toBe(1);
});

test.each([
  { deleted: 0, nested: false },
  { deleted: 32, nested: false },
  { deleted: 32, nested: true },
  { deleted: 8192, nested: false },
])(
  "the reached parent wins over an unrelated have after $deleted deletions (nested: $nested)",
  ({ deleted, nested }) => {
    // Give the unrelated tip a lower ID, so simply sorting haves cannot fix
    // the comparison when the first four probes all belong to the wrong root.
    const [other, parent, wanted, otherTree, oldTree, newTree, oldDir, newDir, shared, added] = [
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
    ].map(oidFromNumber);
    const objects: PackRefTestObject[] = [
      commit(other, otherTree),
      commit(parent, oldTree),
      commit(wanted, newTree, parent),
      { oid: added, type: "blob", payload: encoder.encode("new") },
    ];
    function files(count: number) {
      return Array.from({ length: count }, (_, index) => {
        const oid = oidFromNumber(100 + objects.length);
        objects.push({ oid, type: "blob", payload: encoder.encode(oid) });
        return { mode: "100644", name: `file-${index}`, oid };
      });
    }
    const unchanged = { mode: "40000", name: "shared", oid: shared };
    const oldEntries = [...files(deleted), unchanged];
    const newEntries = [{ mode: "100644", name: "addition", oid: added }, unchanged];
    const unrelatedFiles = files(4);
    const sharedFiles = files(128);
    objects.push(
      { oid: otherTree, type: "tree", payload: treePayload(unrelatedFiles) },
      { oid: shared, type: "tree", payload: treePayload(sharedFiles) },
      { oid: nested ? oldDir : oldTree, type: "tree", payload: treePayload(oldEntries) },
      { oid: nested ? newDir : newTree, type: "tree", payload: treePayload(newEntries) }
    );
    if (nested) {
      objects.push(
        {
          oid: oldTree,
          type: "tree",
          payload: treePayload([{ mode: "40000", name: "dir", oid: oldDir }]),
        },
        {
          oid: newTree,
          type: "tree",
          payload: treePayload([{ mode: "40000", name: "dir", oid: newDir }]),
        }
      );
    }
    const expected = nested ? [wanted, newTree, newDir, added] : [wanted, newTree, added];
    for (const haves of [
      [parent, other],
      [other, parent],
    ]) {
      const result = select(objects, [wanted], haves);
      expect(result.common).toEqual(haves);
      expect(result.oids).toHaveLength(expected.length);
      expect(result.oids).toEqual(expected);
      expect(result.stats.edgeVisits).toBe(nested ? 5 : 4);
      if (deleted === 8192) expect(result.stats.commonEdgeVisits).toBeLessThan(deleted);
    }
  }
);

test("a wide unrelated merge does not make the common ancestor depend on have order", () => {
  const [have, merge, wanted, parent, tree] = [1, 2, 3, 4, 5].map(oidFromNumber);
  const unrelated = Array.from({ length: 32 }, (_, index) => oidFromNumber(index + 10));
  const objects: PackRefTestObject[] = [
    commit(have, tree, parent),
    commit(wanted, tree, parent),
    commit(parent, tree),
    commit(merge, tree, ...unrelated),
    ...unrelated.map((oid) => commit(oid, tree)),
    { oid: tree, type: "tree", payload: treePayload([]) },
  ];
  for (const haves of [
    [merge, have],
    [have, merge],
  ]) {
    const result = select(objects, [wanted], haves);
    expect(result.common).toEqual(haves);
    expect(result.oids).toEqual([wanted]);
  }
});

test("explicit and tree-edge lookups share the first physical row of a duplicate OID run", () => {
  const [blob, tree] = [1, 2].map(oidFromNumber);
  const duplicate: PackRefTestObject = {
    oid: blob,
    type: "blob",
    payload: encoder.encode("shared"),
  };
  const pack = buildPackRefSnapshotEntry({
    packKey: "duplicates.pack",
    objects: [
      duplicate,
      duplicate,
      duplicate,
      { oid: tree, type: "tree", payload: treePayload([{ mode: "100644", name: "a", oid: blob }]) },
    ],
  });
  const result = computeNeededFromPackRefs({
    repoId: "test/duplicate",
    packs: [pack],
    wants: [blob, tree],
    haves: [],
  });
  if (result.type !== "Ready") throw new Error(result.type);
  expect(selectedOids([pack], result.neededEntries)).toEqual([blob, tree]);
  expect(result.neededEntries.entryIndices[0]).toBe(0);

  // A local v2 edge is still subordinate to an earlier pack in the snapshot.
  const earlier = buildPackRefSnapshotEntry({ packKey: "first.pack", objects: [duplicate] });
  const acrossPacks = computeNeededFromPackRefs({
    repoId: "test/duplicate",
    packs: [earlier, pack],
    wants: [tree],
    haves: [],
  });
  if (acrossPacks.type !== "Ready") throw new Error(acrossPacks.type);
  expect(selectedOids([earlier, pack], acrossPacks.neededEntries)).toEqual([tree, blob]);
  expect(acrossPacks.neededEntries.packSlots[1]).toBe(0);
});

test("a renamed subtree stays common while the incoming side of a merge stays complete", () => {
  const [wanted, parent, side, oldTree, newTree, nested, unchanged, added] = [
    1, 2, 3, 4, 5, 6, 7, 8,
  ].map(oidFromNumber);
  const result = select(
    [
      commit(wanted, oldTree, parent, side),
      commit(parent, oldTree),
      commit(side, newTree, parent),
      {
        oid: oldTree,
        type: "tree",
        payload: treePayload([{ mode: "40000", name: "old", oid: nested }]),
      },
      {
        oid: newTree,
        type: "tree",
        payload: treePayload([
          { mode: "100644", name: "addition", oid: added },
          { mode: "40000", name: "new", oid: nested },
        ]),
      },
      {
        oid: nested,
        type: "tree",
        payload: treePayload([{ mode: "100644", name: "stable", oid: unchanged }]),
      },
      { oid: unchanged, type: "blob", payload: encoder.encode("unchanged") },
      { oid: added, type: "blob", payload: encoder.encode("new") },
    ],
    [wanted],
    [parent]
  );
  expect(new Set(result.oids)).toEqual(new Set([wanted, side, newTree, added]));
});

test("a rewind discovered after expanding the want drops its queued ancestors and trees", () => {
  const [wanted, have, older, tree] = [1, 2, 3, 4].map(oidFromNumber);
  const result = select(
    [
      commit(have, tree, wanted),
      commit(wanted, tree, older),
      commit(older, tree),
      { oid: tree, type: "tree", payload: treePayload([]) },
    ],
    [wanted],
    [have]
  );
  expect(result.oids).toEqual([]);
});

test("a disconnected force push cannot omit unproven work or chase the full old history", () => {
  const [wanted, incoming, newTree, oldTree] = [1, 2, 3, 4].map(oidFromNumber);
  const oldHistory = Array.from({ length: 256 }, (_, index) => oidFromNumber(index + 10));
  const result = select(
    [
      ...oldHistory.map((oid, index) =>
        index ? commit(oid, oldTree, oldHistory[index - 1]) : commit(oid, oldTree)
      ),
      { oid: oldTree, type: "tree", payload: treePayload([]) },
      commit(wanted, newTree, incoming),
      commit(incoming, newTree),
      { oid: newTree, type: "tree", payload: treePayload([]) },
    ],
    [wanted],
    [oldHistory[oldHistory.length - 1]]
  );
  expect(new Set(result.oids)).toEqual(new Set([wanted, incoming, newTree]));
  expect(result.stats.commonEdgeVisits).toBeLessThan(oldHistory.length);
});

test("explicit nested tags, trees and blobs are selected once without unrelated history", () => {
  const [outer, inner, tree, blob, unrelated] = [1, 2, 3, 4, 5].map(oidFromNumber);
  const result = select(
    [
      {
        oid: outer,
        type: "tag",
        payload: encoder.encode(`object ${inner}\ntype tag\ntag outer\n\n`),
      },
      {
        oid: inner,
        type: "tag",
        payload: encoder.encode(`object ${tree}\ntype tree\ntag inner\n\n`),
      },
      {
        oid: tree,
        type: "tree",
        payload: treePayload([
          { mode: "100644", name: "file", oid: blob },
          { mode: "160000", name: "gitlink", oid: unrelated },
        ]),
      },
      { oid: blob, type: "blob", payload: encoder.encode("content") },
      commit(unrelated, tree),
    ],
    [outer, tree, blob],
    []
  );
  expect(result.oids).toHaveLength(4);
  expect(new Set(result.oids)).toEqual(new Set([outer, inner, tree, blob]));
});

test("a missing required child cannot produce a partial selection", () => {
  const [tree, missing] = [1, 2].map(oidFromNumber);
  const pack = buildPackRefSnapshotEntry({
    packKey: "incomplete.pack",
    objects: [
      {
        oid: tree,
        type: "tree",
        payload: treePayload([{ mode: "100644", name: "file", oid: missing }]),
      },
    ],
  });
  const closure = computeNeededFromPackRefs({
    repoId: "test/missing",
    packs: [pack],
    wants: [tree],
    haves: [],
  });
  expect(closure).toMatchObject({ type: "Missing", oid: missing, stats: { missing: 1 } });
  expect(closure).not.toHaveProperty("neededEntries");
});
