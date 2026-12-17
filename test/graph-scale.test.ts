import { assert, test } from "vitest";

import { createLogger } from "@/worker/common/logger";
import type { GitObjectType } from "@/worker/git/core/objects";
import { computeNeededFromPackRefs } from "@/worker/git/operations/fetch/refClosure";
import {
  buildPackRefSnapshotEntry,
  oidFromNumber,
  selectedOids,
  treePayload,
  type PackRefTestObject,
} from "./util/pack-ref-index";

// Use deterministic object names and real Git edges. Each edit replaces one
// file while keeping the same directory, even across pack boundaries.
function createGraph() {
  const encoder = new TextEncoder();
  let objects: PackRefTestObject[] = [];
  let sequence = 0;

  function add(type: GitObjectType, payload: Uint8Array): string {
    const oid = oidFromNumber(++sequence);
    objects.push({ oid, type, payload });
    return oid;
  }

  const sharedBlob = add("blob", encoder.encode("unchanged"));
  const sharedTree = add("tree", treePayload([{ mode: "100644", name: "file", oid: sharedBlob }]));

  function edit() {
    const blob = add("blob", encoder.encode(`revision ${sequence}`));
    const tree = add(
      "tree",
      treePayload([
        { mode: "100644", name: "changed", oid: blob },
        { mode: "40000", name: "shared", oid: sharedTree },
      ])
    );
    return { blob, tree };
  }

  function commit(tree: string, ...parents: string[]): string {
    const headers = parents.map((parent) => `parent ${parent}\n`).join("");
    return add("commit", encoder.encode(`tree ${tree}\n${headers}\ncommit ${sequence}\n`));
  }

  function finishPack(name: string) {
    const pack = buildPackRefSnapshotEntry({ packKey: `test/graph/${name}.pack`, objects });
    objects = [];
    return pack;
  }

  return { edit, commit, finishPack };
}

test("criss-cross merges exclude both known branches but keep edits from a new second parent", () => {
  const graph = createGraph();
  const base = graph.commit(graph.edit().tree);
  const left = graph.edit();
  const right = graph.edit();
  const leftTip = graph.commit(left.tree, base);
  const rightTip = graph.commit(right.tree, base);
  const have = graph.commit(left.tree, leftTip, rightTip);
  const older = graph.finishPack("older");

  // The client knows right.tree only through the second parent of its merge.
  // The incoming history includes the opposite merge and a distinct side edit.
  const opposite = graph.commit(right.tree, rightTip, leftTip);
  const side = graph.edit();
  const sideTip = graph.commit(side.tree, leftTip);
  const merged = graph.edit();
  const want = graph.commit(merged.tree, opposite, sideTip);
  const packs = [graph.finishPack("newer"), older];
  const closure = computeNeededFromPackRefs({
    repoId: "test/criss-cross",
    packs,
    wants: [want],
    haves: [have],
  });
  assert.strictEqual(closure.type, "Ready");
  if (closure.type !== "Ready") return;
  assert.deepEqual(closure.ackOids, [have]);
  const expected = new Set([
    opposite,
    sideTip,
    side.tree,
    side.blob,
    want,
    merged.tree,
    merged.blob,
  ]);
  assert.strictEqual(closure.neededEntries.count, expected.size);
  assert.deepEqual(new Set(selectedOids(packs, closure.neededEntries)), expected);
});

// GRAPH_SCALE=1 opts into both large histories. Keep generation inside the
// test so ordinary runs on shared machines only build the small graph above.
for (const { name, width, depth } of [
  { name: "linear", width: 1, depth: 20_480 },
  { name: "branched", width: 64, depth: 320 },
]) {
  test.runIf(process.env.GRAPH_SCALE === "1")(
    `selects all new objects across ${width * depth} ${name} commits`,
    { timeout: 60_000 },
    () => {
      const repoId = `test/${name}`;
      const log = createLogger("info", { service: "GraphScale", repoId });
      const start = performance.now();
      const graph = createGraph();
      const initial = graph.edit();
      const have = graph.commit(initial.tree);
      const older = graph.finishPack("base");
      const expected = new Set<string>();
      const trees = Array<string>(width).fill(initial.tree);
      let heads = Array<string>(width).fill(have);

      for (let row = 0; row < depth; row++) {
        // Every branch advances from the same previous row. Periodic merges
        // share ancestors across branches without making the graph cyclic.
        const previous = heads;
        heads = previous.map((parent, branch) => {
          if (row % 8 === 0) {
            const edit = graph.edit();
            trees[branch] = edit.tree;
            expected.add(edit.tree);
            expected.add(edit.blob);
          }
          const parents = [parent];
          if (width > 1 && row % 4 === 3) parents.push(previous[(branch + 1) % width]);
          const tip = graph.commit(trees[branch], ...parents);
          expected.add(tip);
          return tip;
        });
      }

      // Join all tips into a single want. Every generated commit and edit
      // must be selected once, independently of how the planner walks them.
      let want = heads[0];
      for (const tip of heads.slice(1)) {
        want = graph.commit(trees[0], want, tip);
        expected.add(want);
      }
      const packs = [graph.finishPack(name), older];
      const walkStart = performance.now();
      const closure = computeNeededFromPackRefs({
        repoId,
        packs,
        wants: [want],
        haves: [have],
      });
      const elapsed = performance.now() - walkStart;
      assert.strictEqual(closure.type, "Ready");
      if (closure.type !== "Ready") return;
      assert.deepEqual(closure.ackOids, [have]);
      assert.strictEqual(closure.neededEntries.count, expected.size);
      assert.strictEqual(closure.stats.missing, 0);
      assert.isAtMost(closure.stats.queued, closure.stats.indexedObjects);
      // Keep comparisons linear and avoid printing tens of thousands of OIDs
      // on a mismatch. Deletion catches duplicate entries as well as extras.
      for (const oid of selectedOids(packs, closure.neededEntries)) {
        if (!expected.delete(oid)) assert.fail(`Unexpected or duplicate object ${oid}`);
      }
      assert.strictEqual(expected.size, 0);
      log.info("graph:stats", {
        name,
        width,
        depth,
        setupMs: walkStart - start,
        walkMs: elapsed,
        ...closure.stats,
      });

      // A single-file follow-up needs the new commit, root tree and blob.
      // Its work should stop at the known tip and unchanged directory.
      const edit = graph.edit();
      const update = graph.commit(edit.tree, want);
      const updatedPacks = [graph.finishPack("update"), ...packs];
      const updateStart = performance.now();
      const incremental = computeNeededFromPackRefs({
        repoId,
        packs: updatedPacks,
        wants: [update],
        haves: [want],
      });
      const updateMs = performance.now() - updateStart;
      assert.strictEqual(incremental.type, "Ready");
      if (incremental.type !== "Ready") return;
      assert.deepEqual(incremental.ackOids, [want]);
      assert.sameMembers(selectedOids(updatedPacks, incremental.neededEntries), [
        update,
        edit.tree,
        edit.blob,
      ]);
      assert.strictEqual(incremental.stats.edgeVisits, 4);
      assert.isAtMost(incremental.stats.commonEdgeVisits, 4);
      log.info("graph:update-stats", { walkMs: updateMs, ...incremental.stats });
    }
  );
}
