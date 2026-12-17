import { it, expect } from "vitest";
import { createLogger } from "@/worker/common";
import { buildOutputOrder, computeOutputOffsets } from "@/worker/git/pack/rewrite/plan";
import { allocateSelectionTable } from "@/worker/git/pack/rewrite/shared";

const log = createLogger("error", { service: "test" });

it("lays out long OFS_DELTA chains across the 127/128 distance boundary", () => {
  const count = 34;
  const table = allocateSelectionTable(count);
  table.count = count;
  // Put the base last in selection order. Source positions are 127 bytes
  // apart, but the chosen full base takes 128 bytes in the output. Every
  // following delta therefore needs two distance bytes, making its own
  // span 1 + 2 + 125 = 128. Guessing from source positions would propagate
  // this change by just one entry per pass.
  table.sizeVarLens.fill(1);
  table.typeCodes.fill(6);
  table.payloadLens.fill(125);
  for (let sel = 0; sel < count; sel++) {
    table.offsets[sel] = 12 + (count - 1 - sel) * 127;
    if (sel < count - 1) table.baseSlots[sel] = sel + 1;
  }
  table.typeCodes[count - 1] = 3;
  table.payloadLens[count - 1] = 127;

  expect(buildOutputOrder(table, log)).toBe(true);
  expect(computeOutputOffsets(table, log)).toBe(true);
  for (let i = 0; i < count; i++) {
    const sel = count - 1 - i;
    expect(table.outputOrder[i]).toBe(sel);
    expect(table.outputOffsets[sel]).toBe(12 + i * 128);
  }
});

it("includes REF_DELTA base OIDs and sizes OFS distances from output positions", () => {
  const table = allocateSelectionTable(4);
  table.count = 4;
  table.typeCodes.set([3, 7, 6, 6]);
  table.sizeVarLens.fill(1);
  table.payloadLens.set([99, 6, 10, 3]);
  table.baseSlots.set([-1, 0, 0, 2]);
  table.offsets.set([12, 112, 1000, 1300]);

  expect(buildOutputOrder(table, log)).toBe(true);
  expect(computeOutputOffsets(table, log)).toBe(true);
  // Entry 2 is 127 bytes from its base. Its one-byte distance makes its
  // total span 12 bytes, despite the gap in the original pack.
  expect(Array.from(table.outputOffsets)).toEqual([12, 112, 139, 151]);
});

it("rejects a missing OFS base and output beyond the indexer's 32-bit range", () => {
  const table = allocateSelectionTable(1);
  table.count = 1;
  table.typeCodes[0] = 6;
  table.sizeVarLens[0] = 1;
  expect(computeOutputOffsets(table, log)).toBe(false);
  table.typeCodes[0] = 3;
  table.payloadLens[0] = 0xffff_ffff;
  expect(computeOutputOffsets(table, log)).toBe(false);
});
