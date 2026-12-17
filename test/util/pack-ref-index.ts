import { hexToBytes } from "@/worker/common";
import { objTypeCode, type GitObjectType } from "@/worker/git/core";
import { getOidHexAt } from "@/worker/git/object-store/idxView";
import type { IdxView } from "@/worker/git/object-store/types";
import type {
  OrderedPackSnapshotEntry,
  SelectedPackEntries,
} from "@/worker/git/operations/fetch/types";
import { allocateEntryTable, type PackEntryTable } from "@/worker/git/pack/indexer/types";
import {
  PackRefsBuilder,
  parsePackRefView,
  type PackRefSnapshotEntry,
} from "@/worker/git/pack/refIndex";

export function oid(prefix: string): string {
  return prefix.padEnd(40, "0");
}

export function oidFromNumber(value: number): string {
  return value.toString(16).padStart(40, "0");
}

export function makeIdxView(args: {
  packKey: string;
  count: number;
  packSize: number;
  packChecksum: Uint8Array;
  idxChecksum: Uint8Array;
  oids?: string[];
}): IdxView {
  const rawNames = new Uint8Array(args.count * 20);
  const fanout = new Uint32Array(256);
  const sortedOids = args.oids || Array.from({ length: args.count }, () => oid("00"));
  if (sortedOids.length !== args.count) {
    throw new Error("test idx view oid count mismatch");
  }

  const firstByteCounts = new Uint32Array(256);
  for (let index = 0; index < sortedOids.length; index++) {
    const oidBytes = hexToBytes(sortedOids[index]!);
    rawNames.set(oidBytes, index * 20);
    firstByteCounts[oidBytes[0] || 0]++;
  }

  let cumulative = 0;
  for (let index = 0; index < fanout.length; index++) {
    cumulative += firstByteCounts[index] || 0;
    fanout[index] = cumulative;
  }

  return {
    packKey: args.packKey,
    count: args.count,
    fanout,
    rawNames,
    offsets: new Float64Array(args.count),
    nextOffsetByIndex: new Float64Array(args.count),
    sortedOffsets: new Float64Array(args.count),
    sortedOffsetIndices: new Uint32Array(args.count),
    packSize: args.packSize,
    packChecksum: args.packChecksum,
    idxChecksum: args.idxChecksum,
  };
}

export type PackRefTestObject = {
  oid: string;
  type: GitObjectType;
  payload: Uint8Array;
};

export function recordObject(
  args: PackRefTestObject & {
    table: PackEntryTable;
    builder: PackRefsBuilder;
    index: number;
  }
): void {
  args.table.oids.set(hexToBytes(args.oid), args.index * 20);
  args.table.objectTypes[args.index] = objTypeCode(args.type);
  args.builder.recordObject(args.index, args.type, args.payload);
}

export function buildPackRefSnapshotEntry(args: {
  packKey: string;
  objects: PackRefTestObject[];
}): PackRefSnapshotEntry {
  const packChecksum = hexToBytes(oid("aa"));
  const idxChecksum = hexToBytes(oid("bb"));
  const packSize = Math.max(256, args.objects.length * 64);
  const table = allocateEntryTable(args.objects.length);
  const builder = new PackRefsBuilder(args.objects.length);

  for (let index = 0; index < args.objects.length; index++) {
    const object = args.objects[index]!;
    recordObject({
      table,
      builder,
      index,
      oid: object.oid,
      type: object.type,
      payload: object.payload,
    });
  }

  const sortedOids = args.objects.map((object) => object.oid).sort();
  const idx = makeIdxView({
    packKey: args.packKey,
    count: args.objects.length,
    packSize,
    packChecksum,
    idxChecksum,
    oids: sortedOids,
  });
  const built = builder.build({
    table,
    objectCount: args.objects.length,
    packBytes: packSize,
    packChecksum,
    idxChecksum,
  });
  const parsed = parsePackRefView(args.packKey, built.bytes, idx);
  if (parsed.type !== "Ready") {
    throw new Error(`test sidecar failed to parse: ${parsed.type}`);
  }

  return {
    packKey: args.packKey,
    packBytes: packSize,
    idx,
    refs: parsed.view,
  };
}

export function treePayload(
  entries: Array<{ mode: string; name: string; oid: string }>
): Uint8Array {
  const encoder = new TextEncoder();
  const parts: Uint8Array[] = [];
  let total = 0;
  for (const entry of entries) {
    const header = encoder.encode(`${entry.mode} ${entry.name}`);
    const oidBytes = hexToBytes(entry.oid);
    parts.push(header, Uint8Array.from([0]), oidBytes);
    total += header.byteLength + 1 + oidBytes.byteLength;
  }
  const out = new Uint8Array(total);
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.byteLength;
  }
  return out;
}

export function selectedOids(
  packs: OrderedPackSnapshotEntry[],
  entries: SelectedPackEntries
): string[] {
  const oids: string[] = [];
  for (let i = 0; i < entries.count; i++) {
    const pack = packs[entries.packSlots[i]];
    oids.push(getOidHexAt(pack.idx, entries.entryIndices[i]));
  }
  return oids;
}
