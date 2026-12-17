import { assert, expect, test } from "vitest";

import { hexToBytes } from "@/worker/common";
import { concatChunks } from "@/worker/git/core";
import {
  getPackRefCount,
  getPackRefObjectType,
  getPackRefRawRefAt,
  getPackRefRefsAt,
  getPackRefTypeCode,
  isPackRefVerified,
  PackRefsBuilder,
  parsePackRefStream,
  parsePackRefView,
  parseTreeClosureRefs,
  visitPackRefRawRefsAt,
} from "@/worker/git/pack/refIndex";
import { allocateEntryTable } from "@/worker/git/pack/indexer/types";
import { buildOidSortedEntryIndices } from "@/worker/git/pack/indexer/writeIdx";
import { computeNeededFromPackRefs } from "@/worker/git/operations/fetch/refClosure";
import {
  buildPackRefSnapshotEntry,
  makeIdxView,
  oid,
  oidFromNumber,
  recordObject,
  selectedOids,
  treePayload,
} from "./util/pack-ref-index";

const HEADER_BYTES = 60;

function sidecarChunks(bytes: Uint8Array, chunkSize: number): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (let offset = 0; offset < bytes.length; offset += chunkSize) {
        controller.enqueue(bytes.subarray(offset, offset + chunkSize));
      }
      controller.close();
    },
  });
}

function buildSampleRefIndex() {
  const packKey = "do/test/objects/pack/sample.pack";
  const packChecksum = hexToBytes(oid("aa"));
  const idxChecksum = hexToBytes(oid("bb"));
  const packSize = 1234;
  const table = allocateEntryTable(4);
  const builder = new PackRefsBuilder(4);
  const encoder = new TextEncoder();

  const blobOid = oid("40");
  const treeOid = oid("20");
  const parentOid = oid("50");
  const tagTargetOid = oid("60");
  const fileOid = oid("70");
  const gitlinkOid = oid("80");

  recordObject({
    table,
    builder,
    index: 0,
    oid: oid("10"),
    type: "commit",
    payload: encoder.encode(`tree ${treeOid}\nparent ${parentOid}\n\nmessage\n`),
  });
  recordObject({
    table,
    builder,
    index: 1,
    oid: treeOid,
    type: "tree",
    payload: treePayload([
      { mode: "100644", name: "file.txt", oid: fileOid },
      { mode: "160000", name: "submodule", oid: gitlinkOid },
    ]),
  });
  recordObject({
    table,
    builder,
    index: 2,
    oid: oid("30"),
    type: "tag",
    payload: encoder.encode(`object ${tagTargetOid}\ntype commit\ntag v1\n\nmessage\n`),
  });
  recordObject({
    table,
    builder,
    index: 3,
    oid: blobOid,
    type: "blob",
    payload: encoder.encode("blob\n"),
  });

  const idx = makeIdxView({
    packKey,
    count: 4,
    packSize,
    packChecksum,
    idxChecksum,
    oids: [oid("10"), treeOid, oid("30"), blobOid],
  });
  const built = builder.build({
    table,
    objectCount: 4,
    packBytes: packSize,
    packChecksum,
    idxChecksum,
  });

  return { built, idx, refs: { treeOid, parentOid, fileOid, tagTargetOid } };
}

test("pack ref sidecar encodes and parses logical object refs", () => {
  const { built, idx, refs } = buildSampleRefIndex();
  const parsed = parsePackRefView(idx.packKey, built.bytes, idx);

  assert.strictEqual(parsed.type, "Ready");
  if (parsed.type !== "Ready") return;

  assert.strictEqual(parsed.view.objectCount, 4);
  assert.strictEqual(parsed.view.refStartsView.byteLength, 5 * 4);
  assert.strictEqual(new DataView(built.bytes.buffer).getUint32(4), 2);
  // Four idx rows, four int32 edges, three external OIDs and a CRC.
  assert.strictEqual(built.refIndexBytes, HEADER_BYTES + 4 + 5 * 4 + 4 * 4 + 3 * 20 + 4);
  assert.isFalse(isPackRefVerified(parsed.view, 0));
  assert.isFalse(isPackRefVerified(parsed.view, 3));
  assert.strictEqual(getPackRefObjectType(parsed.view, 0), "commit");
  assert.deepEqual(getPackRefRefsAt(parsed.view, 0), [refs.treeOid, refs.parentOid]);
  assert.strictEqual(getPackRefObjectType(parsed.view, 1), "tree");
  assert.deepEqual(getPackRefRefsAt(parsed.view, 1), [refs.fileOid]);
  assert.strictEqual(getPackRefObjectType(parsed.view, 2), "tag");
  assert.deepEqual(getPackRefRefsAt(parsed.view, 2), [refs.tagTargetOid]);
  assert.strictEqual(getPackRefObjectType(parsed.view, 3), "blob");
  assert.deepEqual(getPackRefRefsAt(parsed.view, 3), []);
  const localRows: number[] = [];
  visitPackRefRawRefsAt(parsed.view, 0, (bytes, offset) => {
    if (bytes === idx.rawNames) localRows.push(offset / 20);
  });
  assert.deepEqual(localRows, [1]);
});

test("a truncated tree cannot be certified as a complete leaf", () => {
  const tree = treePayload([{ mode: "100644", name: "lost", oid: oid("11") }]);
  for (const bytes of [tree.subarray(0, 3), tree.subarray(0, -1)]) {
    assert.throws(() => new PackRefsBuilder(1).recordObject(0, "tree", bytes), /malformed tree/);
    assert.throws(() => parseTreeClosureRefs(bytes), /malformed tree/);
  }
});

test("tree closure parser excludes gitlinks", () => {
  const fileOid = oid("11");
  const gitlinkOid = oid("22");
  const refs = parseTreeClosureRefs(
    treePayload([
      { mode: "100644", name: "file.txt", oid: fileOid },
      { mode: "160000", name: "submodule", oid: gitlinkOid },
      { mode: "40000", name: "dir", oid: oid("33") },
    ])
  );

  assert.deepEqual(refs, [fileOid, oid("33")]);
});

test("pack ref sidecar keeps duplicate OID ordering deterministic", () => {
  const packKey = "do/test/objects/pack/dupe.pack";
  const packChecksum = hexToBytes(oid("aa"));
  const idxChecksum = hexToBytes(oid("bb"));
  const table = allocateEntryTable(2);
  const builder = new PackRefsBuilder(2);
  const encoder = new TextEncoder();
  const duplicateOid = oid("10");
  const treeA = oid("20");
  const treeB = oid("30");

  recordObject({
    table,
    builder,
    index: 0,
    oid: duplicateOid,
    type: "commit",
    payload: encoder.encode(`tree ${treeA}\n\nfirst\n`),
  });
  recordObject({
    table,
    builder,
    index: 1,
    oid: duplicateOid,
    type: "commit",
    payload: encoder.encode(`tree ${treeB}\n\nsecond\n`),
  });

  const idx = makeIdxView({
    packKey,
    count: 2,
    packSize: 200,
    packChecksum,
    idxChecksum,
    oids: [duplicateOid, duplicateOid],
  });
  const built = builder.build({
    table,
    objectCount: 2,
    packBytes: 200,
    packChecksum,
    idxChecksum,
  });
  const parsed = parsePackRefView(packKey, built.bytes, idx);

  assert.strictEqual(parsed.type, "Ready");
  if (parsed.type !== "Ready") return;
  assert.deepEqual(getPackRefRefsAt(parsed.view, 0), [treeA]);
  assert.deepEqual(getPackRefRefsAt(parsed.view, 1), [treeB]);
});

test("sidecar closure walks a wide graph with a cursor queue", async () => {
  const packKey = "do/test/objects/pack/wide.pack";
  const packChecksum = hexToBytes(oid("aa"));
  const idxChecksum = hexToBytes(oid("bb"));
  const blobCount = 4096;
  const objectCount = blobCount + 2;
  const packSize = 200_000;
  const table = allocateEntryTable(objectCount);
  const builder = new PackRefsBuilder(objectCount);
  const encoder = new TextEncoder();

  const commitOid = oidFromNumber(1);
  const treeOid = oidFromNumber(2);
  const blobOids = Array.from({ length: blobCount }, (_value, index) => oidFromNumber(index + 3));

  recordObject({
    table,
    builder,
    index: 0,
    oid: commitOid,
    type: "commit",
    payload: encoder.encode(`tree ${treeOid}\n\nwide\n`),
  });
  recordObject({
    table,
    builder,
    index: 1,
    oid: treeOid,
    type: "tree",
    payload: treePayload(
      blobOids.map((entryOid, index) => ({
        mode: "100644",
        name: `file-${index}.txt`,
        oid: entryOid,
      }))
    ),
  });

  const emptyBlob = new Uint8Array(0);
  for (let index = 0; index < blobOids.length; index++) {
    recordObject({
      table,
      builder,
      index: index + 2,
      oid: blobOids[index]!,
      type: "blob",
      payload: emptyBlob,
    });
  }

  const sortedOids = [commitOid, treeOid, ...blobOids].sort();
  const idx = makeIdxView({
    packKey,
    count: objectCount,
    packSize,
    packChecksum,
    idxChecksum,
    oids: sortedOids,
  });
  const built = builder.build({
    table,
    objectCount,
    packBytes: packSize,
    packChecksum,
    idxChecksum,
  });
  assert.strictEqual(built.refIndexBytes, 68 + 5 * objectCount + 4 * (blobCount + 1));
  const parsed = parsePackRefView(packKey, built.bytes, idx);
  assert.strictEqual(parsed.type, "Ready");
  if (parsed.type !== "Ready") return;

  const closure = await computeNeededFromPackRefs({
    repoId: "test/wide",
    packs: [{ packKey, packBytes: packSize, idx, refs: parsed.view }],
    wants: [commitOid, commitOid],
    haves: [],
  });

  assert.strictEqual(closure.type, "Ready");
  if (closure.type !== "Ready") return;
  const needed = selectedOids([{ packKey, packBytes: packSize, idx }], closure.neededEntries);
  assert.strictEqual(needed.length, objectCount);
  assert.strictEqual(new Set(needed).size, objectCount);
  assert.isTrue(needed.includes(commitOid));
  assert.isTrue(needed.includes(treeOid));
  assert.isTrue(needed.includes(blobOids[blobOids.length - 1]!));
});

test("sidecar closure queues duplicate wants once", async () => {
  const blobOid = oid("11");
  const pack = buildPackRefSnapshotEntry({
    packKey: "do/test/objects/pack/duplicate-wants.pack",
    objects: [
      {
        oid: blobOid,
        type: "blob",
        payload: new TextEncoder().encode("content\n"),
      },
    ],
  });

  const closure = await computeNeededFromPackRefs({
    repoId: "test/duplicate-wants",
    packs: [pack],
    wants: [blobOid, blobOid],
    haves: [],
  });

  assert.strictEqual(closure.type, "Ready");
  if (closure.type !== "Ready") return;
  assert.deepEqual(selectedOids([pack], closure.neededEntries), [blobOid]);
  assert.strictEqual(closure.stats.indexedObjects, 1);
  assert.strictEqual(closure.stats.queued, 1);
  assert.strictEqual(closure.stats.seen, 1);
  assert.strictEqual(closure.stats.needed, 1);
  assert.strictEqual(closure.stats.duplicateQueueSkips, 1);
});

test("sidecar closure does not grow the queue for duplicate tree edges", async () => {
  const encoder = new TextEncoder();
  const commitOid = oid("10");
  const treeOid = oid("20");
  const blobOid = oid("30");
  const duplicateEntries = 4096;
  const pack = buildPackRefSnapshotEntry({
    packKey: "do/test/objects/pack/duplicate-tree-edges.pack",
    objects: [
      {
        oid: commitOid,
        type: "commit",
        payload: encoder.encode(`tree ${treeOid}\n\nmessage\n`),
      },
      {
        oid: treeOid,
        type: "tree",
        payload: treePayload(
          Array.from({ length: duplicateEntries }, (_value, index) => ({
            mode: "100644",
            name: `file-${index}.txt`,
            oid: blobOid,
          }))
        ),
      },
      {
        oid: blobOid,
        type: "blob",
        payload: encoder.encode("same blob\n"),
      },
    ],
  });

  const closure = await computeNeededFromPackRefs({
    repoId: "test/duplicate-tree-edges",
    packs: [pack],
    wants: [commitOid],
    haves: [],
  });

  assert.strictEqual(closure.type, "Ready");
  if (closure.type !== "Ready") return;
  assert.strictEqual(closure.neededEntries.count, 3);
  assert.strictEqual(closure.stats.queued, 3);
  assert.strictEqual(closure.stats.seen, 3);
  assert.strictEqual(closure.stats.edgeVisits, duplicateEntries + 1);
  assert.strictEqual(closure.stats.duplicateQueueSkips, duplicateEntries - 1);
});

test("sidecar closure canonicalizes cross-pack duplicate OIDs by snapshot order", async () => {
  const encoder = new TextEncoder();
  const duplicateCommitOid = oid("10");
  const newerTreeOid = oid("20");
  const olderTreeOid = oid("30");
  const newerPack = buildPackRefSnapshotEntry({
    packKey: "do/test/objects/pack/newer.pack",
    objects: [
      {
        oid: duplicateCommitOid,
        type: "commit",
        payload: encoder.encode(`tree ${newerTreeOid}\n\nnew\n`),
      },
      {
        oid: newerTreeOid,
        type: "tree",
        payload: treePayload([]),
      },
    ],
  });
  const olderPack = buildPackRefSnapshotEntry({
    packKey: "do/test/objects/pack/older.pack",
    objects: [
      {
        oid: duplicateCommitOid,
        type: "commit",
        payload: encoder.encode(`tree ${olderTreeOid}\n\nold\n`),
      },
      {
        oid: olderTreeOid,
        type: "tree",
        payload: treePayload([]),
      },
    ],
  });

  const closure = await computeNeededFromPackRefs({
    repoId: "test/cross-pack-duplicate",
    packs: [newerPack, olderPack],
    wants: [duplicateCommitOid],
    haves: [],
  });

  assert.strictEqual(closure.type, "Ready");
  if (closure.type !== "Ready") return;
  const needed = selectedOids([newerPack, olderPack], closure.neededEntries);
  assert.isTrue(needed.includes(duplicateCommitOid));
  assert.isTrue(needed.includes(newerTreeOid));
  assert.isFalse(needed.includes(olderTreeOid));
  assert.strictEqual(closure.stats.queued, 2);
  assert.strictEqual(closure.stats.needed, 2);
});

test("sidecar closure keeps force-push overlap bounded by canonical active objects", async () => {
  const encoder = new TextEncoder();
  const commitOid = oid("10");
  const treeOid = oid("20");
  const blobOid = oid("30");
  const newerPack = buildPackRefSnapshotEntry({
    packKey: "do/test/objects/pack/force-newer.pack",
    objects: [
      {
        oid: commitOid,
        type: "commit",
        payload: encoder.encode(`tree ${treeOid}\n\nforce push\n`),
      },
      {
        oid: treeOid,
        type: "tree",
        payload: treePayload([{ mode: "100644", name: "file.txt", oid: blobOid }]),
      },
      {
        oid: blobOid,
        type: "blob",
        payload: encoder.encode("overlap\n"),
      },
    ],
  });
  const olderPack = buildPackRefSnapshotEntry({
    packKey: "do/test/objects/pack/force-older.pack",
    objects: [
      {
        oid: blobOid,
        type: "blob",
        payload: encoder.encode("overlap\n"),
      },
    ],
  });

  const closure = await computeNeededFromPackRefs({
    repoId: "test/force-overlap",
    packs: [newerPack, olderPack],
    wants: [commitOid],
    haves: [oid("99")],
  });

  assert.strictEqual(closure.type, "Ready");
  if (closure.type !== "Ready") return;
  const needed = selectedOids([newerPack, olderPack], closure.neededEntries);
  assert.deepEqual(new Set(needed), new Set([commitOid, treeOid, blobOid]));
  assert.strictEqual(closure.stats.indexedObjects, 4);
  assert.strictEqual(closure.stats.queued, 3);
  assert.strictEqual(closure.stats.seen, 3);
  assert.strictEqual(closure.stats.needed, 3);
});

test("sidecar closure returns a retryable budget result at the missing ref cap", async () => {
  const treeOid = oid("20");
  const missingEntries = 1025;
  const pack = buildPackRefSnapshotEntry({
    packKey: "do/test/objects/pack/missing-ref-budget.pack",
    objects: [
      {
        oid: treeOid,
        type: "tree",
        payload: treePayload(
          Array.from({ length: missingEntries }, (_value, index) => ({
            mode: "100644",
            name: `missing-${index}.txt`,
            oid: oidFromNumber(index + 1),
          }))
        ),
      },
    ],
  });

  const closure = await computeNeededFromPackRefs({
    repoId: "test/missing-ref-budget",
    packs: [pack],
    wants: [treeOid],
    haves: [],
  });

  assert.strictEqual(closure.type, "BudgetExceeded");
  if (closure.type !== "BudgetExceeded") return;
  assert.strictEqual(closure.reason, "missing-ref-budget");
  assert.strictEqual(closure.stats.queued, 1);
  assert.strictEqual(closure.stats.seen, 1);
  assert.strictEqual(closure.stats.missing, 1024);
});

test("flat and streamed sidecars reject the same invalid artifacts", async () => {
  const { built, idx } = buildSampleRefIndex();
  const edgeStart = HEADER_BYTES + idx.count + (idx.count + 1) * 4;
  const cases: Array<{ name: string; mutate: (bytes: Uint8Array) => Uint8Array; reason: string }> =
    [
      {
        name: "truncated header",
        mutate(bytes) {
          return bytes.slice(0, HEADER_BYTES - 1);
        },
        reason: "truncated-header",
      },
      {
        name: "bad magic",
        mutate(bytes) {
          bytes[0] = 0;
          return bytes;
        },
        reason: "bad-magic",
      },
      {
        name: "bad version",
        mutate(bytes) {
          new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).setUint32(4, 3, false);
          return bytes;
        },
        reason: "bad-version",
      },
      {
        name: "count mismatch",
        mutate(bytes) {
          new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).setUint32(8, 99, false);
          return bytes;
        },
        reason: "object-count-mismatch",
      },
      {
        name: "pack bytes mismatch",
        mutate(bytes) {
          new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).setUint32(16, 999, false);
          return bytes;
        },
        reason: "pack-bytes-mismatch",
      },
      {
        name: "pack checksum mismatch",
        mutate(bytes) {
          bytes[20] ^= 0xff;
          return bytes;
        },
        reason: "pack-checksum-mismatch",
      },
      {
        name: "idx checksum mismatch",
        mutate(bytes) {
          bytes[40] ^= 0xff;
          return bytes;
        },
        reason: "idx-checksum-mismatch",
      },
      {
        name: "invalid type code",
        mutate(bytes) {
          bytes[HEADER_BYTES] = 9;
          return bytes;
        },
        reason: "invalid-type-code",
      },
      {
        name: "unknown type flag",
        mutate(bytes) {
          bytes[HEADER_BYTES] |= 0x40;
          return bytes;
        },
        reason: "invalid-type-code",
      },
      {
        name: "unverified row marked verified",
        mutate(bytes) {
          bytes[HEADER_BYTES] |= 0x80;
          return bytes;
        },
        reason: "ref-checksum-mismatch",
      },
      {
        name: "truncated type codes",
        mutate(bytes) {
          return bytes.slice(0, HEADER_BYTES + 1);
        },
        reason: "truncated-type-codes",
      },
      {
        name: "truncated ref table",
        mutate(bytes) {
          return bytes.slice(0, HEADER_BYTES + idx.count + 1);
        },
        reason: "truncated-ref-starts",
      },
      {
        name: "nonzero first offset with monotonic starts",
        mutate(bytes) {
          const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
          dv.setUint32(HEADER_BYTES + idx.count, 1, false);
          return bytes;
        },
        reason: "invalid-first-ref-offset",
      },
      {
        name: "non-monotonic starts",
        mutate(bytes) {
          const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
          const startsOffset = HEADER_BYTES + idx.count;
          dv.setUint32(startsOffset + 8, 1, false);
          return bytes;
        },
        reason: "non-monotonic-ref-starts",
      },
      {
        name: "bad final offset",
        mutate(bytes) {
          const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
          const finalStartOffset = HEADER_BYTES + idx.count + idx.count * 4;
          dv.setUint32(finalStartOffset, 999, false);
          return bytes;
        },
        reason: "invalid-final-ref-offset",
      },
      {
        name: "local target past the last idx row",
        mutate(bytes) {
          new DataView(bytes.buffer).setInt32(edgeStart, idx.count);
          return bytes;
        },
        reason: "invalid-ref-target",
      },
      {
        name: "external target past the last dictionary row",
        mutate(bytes) {
          new DataView(bytes.buffer).setInt32(edgeStart, -4);
          return bytes;
        },
        reason: "invalid-ref-target",
      },
      {
        name: "valid row substituted for another target",
        mutate(bytes) {
          new DataView(bytes.buffer).setInt32(edgeStart, 0);
          return bytes;
        },
        reason: "ref-checksum-mismatch",
      },
      {
        name: "external OID changed",
        mutate(bytes) {
          bytes[edgeStart + 4 * built.refCount] ^= 1;
          return bytes;
        },
        reason: "ref-checksum-mismatch",
      },
      {
        name: "truncated dictionary",
        mutate: (bytes) => bytes.slice(0, -1),
        reason: "invalid-final-ref-offset",
      },
      {
        name: "changed CRC",
        mutate(bytes) {
          bytes[bytes.length - 1] ^= 1;
          return bytes;
        },
        reason: "ref-checksum-mismatch",
      },
    ];

  for (const entry of cases) {
    const mutated = entry.mutate(new Uint8Array(built.bytes));
    const parsed = parsePackRefView(idx.packKey, mutated, idx);
    assert.strictEqual(parsed.type, "Invalid", entry.name);
    if (parsed.type === "Invalid") {
      assert.strictEqual(parsed.reason, entry.reason, entry.name);
    }
    const streamed = await parsePackRefStream(
      idx.packKey,
      sidecarChunks(mutated, 7),
      idx,
      mutated.length
    );
    assert.deepEqual(streamed, parsed, entry.name);
  }
});

test("streamed sidecars preserve OIDs split at arbitrary boundaries and check the body length", async () => {
  const { built, idx, refs } = buildSampleRefIndex();
  for (const chunkSize of [1, 7, 20, 83, built.bytes.length]) {
    const parsed = await parsePackRefStream(
      idx.packKey,
      sidecarChunks(built.bytes, chunkSize),
      idx,
      built.bytes.length
    );
    assert.strictEqual(parsed.type, "Ready");
    if (parsed.type !== "Ready") return;
    assert.strictEqual(getPackRefObjectType(parsed.view, 0), "commit");
    assert.deepEqual(getPackRefRefsAt(parsed.view, 0), [refs.treeOid, refs.parentOid]);
    assert.deepEqual(getPackRefRawRefAt(parsed.view, 0, 1), hexToBytes(refs.parentOid));
    assert.deepEqual(getPackRefRefsAt(parsed.view, 1), [refs.fileOid]);
    assert.deepEqual(getPackRefRefsAt(parsed.view, 2), [refs.tagTargetOid]);
    assert.deepEqual(getPackRefRefsAt(parsed.view, 3), []);
  }
  for (const body of [built.bytes.slice(0, -1), new Uint8Array([...built.bytes, 0])]) {
    const result = await parsePackRefStream(
      idx.packKey,
      sidecarChunks(body, 7),
      idx,
      built.bytes.length
    );
    assert.deepEqual(result, {
      type: "Invalid",
      kind: "corrupt",
      reason: "invalid-final-ref-offset",
    });
  }
});

test("aborting a pending sidecar read cancels the reader even after the last edge", async () => {
  const { built, idx } = buildSampleRefIndex();
  const abort = new AbortController();
  const reason = new Error("fetch cancelled");
  let cancelled: unknown;
  const body = new ReadableStream<Uint8Array>(
    {
      start(controller) {
        controller.enqueue(built.bytes);
      },
      pull() {
        // The bytes are complete, but EOF is still pending.
        abort.abort(reason);
      },
      cancel(error) {
        cancelled = error;
      },
    },
    { highWaterMark: 0 }
  );
  await expect(
    parsePackRefStream(idx.packKey, body, idx, built.bytes.length, abort.signal)
  ).rejects.toBe(reason);
  assert.strictEqual(cancelled, reason);
  assert.isFalse(body.locked);
});

test("staged, legacy and compact edges preserve idx order across delayed and duplicate entries", async () => {
  const table = allocateEntryTable(4);
  const builder = new PackRefsBuilder(table.count);
  const blob = oid("10");
  const commit = oid("20");
  const tree = oid("30");
  const parent = oid("40");
  const secondParent = oid("50");
  const external = oid("60");
  const packChecksum = oid("aa");
  const idxChecksum = oid("bb");
  const encoder = new TextEncoder();

  // Resolution order, pack order and OID order all differ.
  recordObject({
    table,
    builder,
    index: 2,
    oid: commit,
    type: "commit",
    payload: encoder.encode(`tree ${tree}\nparent ${parent}\nparent ${secondParent}\n\nmerge\n`),
  });
  const entries = treePayload([
    { mode: "100644", name: "a", oid: blob },
    { mode: "100644", name: "b", oid: external },
    { mode: "160000", name: "c", oid: oid("70") },
    { mode: "100644", name: "d", oid: blob },
    { mode: "100644", name: "e", oid: external },
  ]);
  recordObject({ table, builder, index: 0, oid: tree, type: "tree", payload: entries });
  entries.fill(0); // The inflator may immediately reuse its payload buffer.
  for (const index of [3, 1]) {
    recordObject({ table, builder, index, oid: blob, type: "blob", payload: new Uint8Array(0) });
  }

  const sortedIndices = buildOidSortedEntryIndices(table, table.count);
  assert.deepEqual(Array.from(sortedIndices), [1, 3, 2, 0]);
  const prepared = builder.prepare({
    table,
    objectCount: table.count,
    sortedIndices,
    packBytes: 1024,
    packChecksum: hexToBytes(packChecksum),
    idxChecksum: hexToBytes(idxChecksum),
  });
  const { newRefs } = prepared;
  assert.strictEqual(newRefs.externalCount, 3);
  assert.strictEqual(newRefs.getObjectType(2), "commit");
  assert.strictEqual(newRefs.getRefIndexAt(2, 0), 3);
  assert.strictEqual(newRefs.getRefIndexAt(3, 0), 0);
  assert.strictEqual(newRefs.getRefIndexAt(3, 2), 0);
  const outside = newRefs.getRefIndexAt(3, 1);
  assert.isDefined(outside);
  assert.isBelow(outside, 0);
  assert.strictEqual(newRefs.getRefIndexAt(3, 3), outside);
  assert.notStrictEqual(newRefs.getRefIndexAt(2, 1), outside);
  assert.deepEqual(newRefs.getRawRefAt(3, 1), hexToBytes(external));
  assert.isUndefined(newRefs.getRefIndexAt(3, 4));
  assert.isUndefined(newRefs.getRawRefAt(0, 0));

  // A real v1 byte layout with repeated external OIDs and no proof bits.
  const legacy = hexToBytes(
    "5052454600000001000000040000000000000400" +
      packChecksum +
      idxChecksum +
      "03030102" +
      "0000000000000000000000000000000300000007" +
      tree +
      parent +
      secondParent +
      blob +
      external +
      blob +
      external
  );
  const idx = makeIdxView({
    packKey: "test/streamed.pack",
    count: table.count,
    packSize: 1024,
    packChecksum: hexToBytes(packChecksum),
    idxChecksum: hexToBytes(idxChecksum),
    oids: [blob, blob, commit, tree],
  });
  // Proof follows idx order and can differ between two rows of the same OID.
  const proof = Uint8Array.of(1, 0, 1, 1);
  const compact = concatChunks([...prepared.chunks(proof)]);
  const unknown = concatChunks([...prepared.chunks()]);
  assert.strictEqual(compact.length, prepared.refIndexBytes);
  assert.strictEqual(compact.length, 68 + 5 * table.count + 4 * 7 + 20 * 3);
  assert.deepEqual(
    compact.slice(HEADER_BYTES, HEADER_BYTES + 4),
    Uint8Array.of(0x83, 3, 0x81, 0x82)
  );
  assert.deepEqual(unknown, concatChunks([...prepared.chunks(new Uint8Array(4))]));
  assert.strictEqual(newRefs.getObjectType(2), "commit");
  assert.throws(() => prepared.chunks(Uint8Array.of(1)).next(), /proof count/);
  assert.throws(() => prepared.chunks(Uint8Array.of(0, 0, 2, 0)).next(), /proof byte/);

  for (const bytes of [legacy, compact, unknown]) {
    const results = [
      parsePackRefView(idx.packKey, bytes, idx),
      await parsePackRefStream(idx.packKey, sidecarChunks(bytes, 23), idx, bytes.length),
    ];
    for (const parsed of results) {
      assert.strictEqual(parsed.type, "Ready");
      if (parsed.type !== "Ready") return;
      const { view } = parsed;
      assert.strictEqual(getPackRefCount(view, 0), 0);
      assert.strictEqual(getPackRefCount(view, 2), 3);
      assert.strictEqual(getPackRefCount(view, 3), 4);
      assert.strictEqual(getPackRefCount(view, table.count), 0);
      assert.deepEqual(getPackRefRefsAt(view, 2), [tree, parent, secondParent]);
      assert.deepEqual(getPackRefRefsAt(view, 3), [blob, external, blob, external]);
      assert.strictEqual(getPackRefTypeCode(view, 2), 1);
      assert.strictEqual(getPackRefObjectType(view, 3), "tree");
      assert.isUndefined(getPackRefRawRefAt(view, 3, 4));
      for (let row = 0; row < table.count; row++) {
        assert.strictEqual(isPackRefVerified(view, row), bytes === compact && proof[row] === 1);
      }
      assert.isFalse(isPackRefVerified(view, -1));
      assert.isFalse(isPackRefVerified(view, table.count));
    }
  }
  legacy[HEADER_BYTES] |= 0x80;
  assert.deepEqual(parsePackRefView(idx.packKey, legacy, idx), {
    type: "Invalid",
    kind: "corrupt",
    reason: "invalid-type-code",
  });
});

test("sidecar streaming retains distinct target IDs across the 16-bit boundary", async () => {
  const childrenPerTree = 256;
  const table = allocateEntryTable(257);
  const builder = new PackRefsBuilder(table.count);
  for (let index = 0; index < table.count; index++) {
    const payload = treePayload(
      Array.from({ length: childrenPerTree }, (_, child) => ({
        mode: "100644",
        name: String(child).padStart(3, "0"),
        oid: oidFromNumber(index * childrenPerTree + child + 1),
      }))
    );
    recordObject({
      table,
      builder,
      index,
      oid: oidFromNumber(100_000 + index),
      type: "tree",
      payload,
    });
  }
  const prepared = builder.prepare({
    table,
    objectCount: table.count,
    packBytes: 500_000,
    packChecksum: hexToBytes(oid("aa")),
    idxChecksum: hexToBytes(oid("bb")),
  });
  assert.strictEqual(prepared.newRefs.externalCount, 65_792);
  const firstAfterBoundary = hexToBytes(oidFromNumber(65_537));
  assert.deepEqual(prepared.newRefs.getRawRefAt(256, 0), firstAfterBoundary);
  assert.notStrictEqual(
    prepared.newRefs.getRefIndexAt(256, 0),
    prepared.newRefs.getRefIndexAt(0, 0)
  );

  const chunks = [...prepared.chunks()];
  for (const chunk of chunks) assert.isAtMost(chunk.byteLength, 512 * 1024);
  const bytes = concatChunks(chunks);
  assert.strictEqual(bytes.length, 68 + 5 * table.count + 65_792 * (4 + 20));
  assert.strictEqual(bytes.length, prepared.refIndexBytes);
  const idx = makeIdxView({
    packKey: "test/boundary.pack",
    count: table.count,
    packSize: 500_000,
    packChecksum: hexToBytes(oid("aa")),
    idxChecksum: hexToBytes(oid("bb")),
    oids: Array.from({ length: table.count }, (_, index) => oidFromNumber(100_000 + index)),
  });
  const parsed = await parsePackRefStream(
    idx.packKey,
    sidecarChunks(bytes, 4093),
    idx,
    bytes.length
  );
  assert.strictEqual(parsed.type, "Ready");
  if (parsed.type !== "Ready") return;
  assert.deepEqual(getPackRefRawRefAt(parsed.view, 256, 0), firstAfterBoundary);
  assert.deepEqual(getPackRefRawRefAt(parsed.view, 255, 255), hexToBytes(oidFromNumber(65_536)));
  assert.deepEqual(getPackRefRawRefAt(parsed.view, 256, 255), hexToBytes(oidFromNumber(65_792)));
});

test("staged malformed commits and tags cannot borrow a target from a parent or message", () => {
  const table = allocateEntryTable(2);
  const builder = new PackRefsBuilder(table.count);
  const encoder = new TextEncoder();
  recordObject({
    table,
    builder,
    index: 0,
    oid: oid("10"),
    type: "commit",
    payload: encoder.encode(`parent ${oid("20")}\n\ntree ${oid("30")}\n`),
  });
  recordObject({
    table,
    builder,
    index: 1,
    oid: oid("20"),
    type: "tag",
    payload: encoder.encode(`object ${oid("30")}\n\ntype commit\n`),
  });
  const prepared = builder.prepare({
    table,
    objectCount: table.count,
    packBytes: 256,
    packChecksum: hexToBytes(oid("aa")),
    idxChecksum: hexToBytes(oid("bb")),
  });
  assert.strictEqual(prepared.refCount, 0);
  assert.isUndefined(prepared.newRefs.getRefIndexAt(0, 0));
  assert.isUndefined(prepared.newRefs.getRawRefAt(1, 0));
});
