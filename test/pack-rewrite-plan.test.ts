import { assert, test } from "vitest";

import { createLogger } from "@/worker/common";
import { selectPassthroughPacks } from "@/worker/git/pack/rewrite/layout";
import { buildOutputOrder, compactDeadSlots } from "@/worker/git/pack/rewrite/plan";
import { allocateSelectionTable, growSelectionTable } from "@/worker/git/pack/rewrite/shared";
import { selectUniquePackEntries } from "@/worker/git/pack/snapshot";
import { makeIdxView, oidFromNumber } from "./util/pack-ref-index";

test("complete pack reuse requires one distinct selection for every physical row", () => {
  function source(packKey: string, oids: string[]) {
    const packBytes = 32 + oids.length * 64;
    const idx = makeIdxView({
      packKey,
      count: oids.length,
      oids,
      packSize: packBytes,
      packChecksum: new Uint8Array(20),
      idxChecksum: new Uint8Array(20),
    });
    return { packKey, packBytes, idx };
  }

  const first = oidFromNumber(1);
  const second = oidFromNumber(2);
  const older = source("older", [first]);
  const newer = source("newer", [second]);
  const empty = source("empty", []);
  const packs = [newer, empty, older];
  const selected = selectUniquePackEntries(packs);
  const reused = selectPassthroughPacks({ packs }, selected.count);
  assert.deepEqual(
    reused?.map((pack) => pack.packKey),
    ["older", "newer"]
  );
  assert.deepEqual(
    packs.map((pack) => pack.packKey),
    ["newer", "empty", "older"]
  );
  assert.isUndefined(selectPassthroughPacks({ packs }, 1));

  for (const duplicates of [
    [source("overlap", [first, second]), older],
    [source("repeated", [first, first]), newer],
  ]) {
    const distinct = selectUniquePackEntries(duplicates);
    assert.isUndefined(selectPassthroughPacks({ packs: duplicates }, distinct.count));
  }
  // Preserve the rewrite's 32-bit offset bound even when each source fits.
  const large = { ...newer, packBytes: 0xffff_ffff };
  assert.isUndefined(selectPassthroughPacks({ packs: [large, older] }, selected.count));
});

test("backwards cross-pack dependencies take one additional forward sweep", () => {
  const table = allocateSelectionTable(7);
  table.count = 7;
  // Each successive base in the older pack unlocks an earlier delta in
  // the newer one. The last row is a forward child of the first delta.
  table.packSlots.set([0, 0, 0, 1, 1, 1, 0]);
  table.offsets.set([12, 112, 212, 12, 112, 212, 312]);
  table.baseSlots.set([5, 4, 3, -1, -1, -1, 0]);
  const log = createLogger("error", { service: "test" });
  assert.isTrue(buildOutputOrder(table, log));
  assert.deepEqual(Array.from(table.outputOrder), [3, 4, 5, 0, 1, 2, 6]);

  table.baseSlots[5] = 6;
  assert.isFalse(buildOutputOrder(table, log));
});

test("selection growth and compaction preserve pack slots beyond 255", () => {
  const table = allocateSelectionTable(2);
  table.packSlots.set([255, 256]);
  growSelectionTable(table);
  table.packSlots[2] = 257;
  table.count = 3;
  assert.deepEqual(Array.from(table.packSlots.subarray(0, 3)), [255, 256, 257]);

  compactDeadSlots(table, new Map([[0, 1]]), createLogger("error", { service: "test" }));
  assert.deepEqual(Array.from(table.packSlots.subarray(0, table.count)), [256, 257]);
});

test("compactDeadSlots preserves base slots for live rows that move", () => {
  const table = allocateSelectionTable(4);
  table.count = 4;

  // Row 1 is dead and redirects to row 0. Rows 2 and 3 are live and will move
  // down one slot, so their dependency metadata must move with them.
  table.packSlots[0] = 0;
  table.entryIndices[0] = 0;
  table.offsets[0] = 10;
  table.typeCodes[0] = 3;
  table.baseSlots[0] = -1;

  table.packSlots[1] = 0;
  table.entryIndices[1] = 1;
  table.offsets[1] = 20;
  table.typeCodes[1] = 7;
  table.baseSlots[1] = 0;

  table.packSlots[2] = 1;
  table.entryIndices[2] = 2;
  table.offsets[2] = 30;
  table.typeCodes[2] = 3;
  table.baseSlots[2] = -1;

  table.packSlots[3] = 1;
  table.entryIndices[3] = 3;
  table.offsets[3] = 40;
  table.typeCodes[3] = 6;
  table.baseSlots[3] = 2;

  compactDeadSlots(table, new Map([[1, 0]]), createLogger("error", { service: "test" }));

  assert.strictEqual(table.count, 3);
  assert.deepEqual(Array.from(table.packSlots.subarray(0, 3)), [0, 1, 1]);
  assert.deepEqual(Array.from(table.entryIndices.subarray(0, 3)), [0, 2, 3]);
  assert.deepEqual(Array.from(table.offsets.subarray(0, 3)), [10, 30, 40]);
  assert.deepEqual(Array.from(table.baseSlots.subarray(0, 3)), [-1, -1, 1]);

  assert.isTrue(buildOutputOrder(table, createLogger("error", { service: "test" })));
  assert.deepEqual(Array.from(table.outputOrder.subarray(0, 3)), [0, 1, 2]);
});
