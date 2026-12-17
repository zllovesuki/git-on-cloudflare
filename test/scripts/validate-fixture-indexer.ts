#!/usr/bin/env -S npx tsx
/**
 * Compare the generated index with Git's .idx in Node. PACK_INDEXER_FIXTURE
 * selects a local .pack file. Running directly defaults to the 42 MiB pair.
 * Operation counts and times describe this run against a file-backed mock.
 */

import { openAsBlob, statSync } from "node:fs";
import * as nodeCrypto from "node:crypto";
import { bytesToHex } from "../../src/worker/common/hex";
import { packIndexKey, packRefsKey } from "../../src/worker/keys";
import { makeCountSubrequest, makeLimiter } from "../util/pack-indexer.helpers";
import { packFixturePaths } from "../util/pack-fixture";

// Polyfill crypto.DigestStream for Node.js (Cloudflare Workers-specific API).
// This creates a WritableStream that computes a hash digest of all written data.
if (!("DigestStream" in globalThis.crypto)) {
  class DigestStreamPolyfill extends WritableStream<Uint8Array> {
    digest: Promise<ArrayBuffer>;
    constructor(algorithm: string) {
      const alg = algorithm.replace("-", "").toLowerCase(); // "SHA-1" -> "sha1"
      const hash = nodeCrypto.createHash(alg);
      let resolveDigest: (value: ArrayBuffer) => void;
      const digestPromise = new Promise<ArrayBuffer>((resolve) => {
        resolveDigest = resolve;
      });
      super({
        write(chunk) {
          hash.update(chunk);
        },
        close() {
          const buf = hash.digest();
          resolveDigest!(buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength));
        },
      });
      this.digest = digestPromise;
    }
  }
  Object.assign(globalThis.crypto, { DigestStream: DigestStreamPolyfill });
}

// The refs writer streams to R2. Keep the size check when running it in Node.
if (typeof FixedLengthStream === "undefined") {
  class MockFixedLengthStream extends TransformStream<Uint8Array, Uint8Array> {
    constructor(expectedLength: number) {
      let written = 0;
      super({
        transform(chunk, controller) {
          written += chunk.byteLength;
          controller.enqueue(chunk);
        },
        flush() {
          if (written !== expectedLength) {
            throw new Error(`Expected ${expectedLength} bytes, wrote ${written}`);
          }
        },
      });
    }
  }
  Object.assign(globalThis, { FixedLengthStream: MockFixedLengthStream });
}

// Load the Worker modules after installing the stream implementations.
const { scanPack, resolveDeltasAndWriteIdx } = await import("../../src/worker/git/pack/indexer");
const { estimateIdxViewBytes } = await import("../../src/worker/git/object-store/idxView");
const { createLogger } = await import("../../src/worker/common/logger");

// File-backed Blob slices support the same range and arrayBuffer reads used
// by the indexer. Only the generated Git index needs to remain in memory.
function createMockBucket(packKey: string, pack: Blob) {
  let index: Uint8Array | undefined;
  let refsBytes = 0;
  return {
    get index() {
      return index;
    },
    get refsBytes() {
      return refsBytes;
    },
    async get(key: string, opts?: { range?: { offset: number; length: number } }) {
      if (key !== packKey) return null;
      const range = opts?.range;
      return range ? pack.slice(range.offset, range.offset + range.length) : pack;
    },
    async put(key: string, data: BodyInit): Promise<void> {
      if (key === packIndexKey(packKey) && data instanceof Uint8Array) {
        index = data;
        return;
      }
      if (key === packRefsKey(packKey) && data instanceof ReadableStream) {
        for await (const chunk of data) refsBytes += chunk.byteLength;
        return;
      }
      throw new Error(`Unexpected indexer write to ${key}`);
    },
  };
}

async function main() {
  const fixture = packFixturePaths(process.env.PACK_INDEXER_FIXTURE || "1");
  for (const file of [fixture.pack, fixture.idx]) {
    if (!statSync(file, { throwIfNoEntry: false })?.isFile()) {
      throw new Error(`Missing fixture file ${file}`);
    }
  }
  const pack = await openAsBlob(fixture.pack);
  const reference = await openAsBlob(fixture.idx);
  const packKey = `test/fixture/${fixture.name}`;
  const bucket = createMockBucket(packKey, pack);
  const env = { REPO_BUCKET: bucket } as unknown as Env;
  const log = createLogger("info", { service: "FixtureValidator" });
  log.info("fixture:loaded", {
    fixtureName: fixture.name,
    packBytes: pack.size,
    expectedIdxBytes: reference.size,
  });
  const counter = { count: 0 };
  const options = {
    env,
    packKey,
    packSize: pack.size,
    limiter: makeLimiter(),
    countSubrequest: makeCountSubrequest(counter),
    log,
  };

  global.gc?.();
  const before = process.memoryUsage();
  const scanStart = performance.now();
  const scanResult = await scanPack(options);
  const scanMs = performance.now() - scanStart;
  const scanSubrequests = counter.count;
  const resolveStart = performance.now();
  const resolveResult = await resolveDeltasAndWriteIdx({
    ...options,
    scanResult,
    repoId: "fixture/test",
    activeCatalog: [],
  });
  const resolveMs = performance.now() - resolveStart;
  global.gc?.();
  const after = process.memoryUsage();

  // Report retained Node memory separately from individual data structures.
  // Neither snapshot measures peak usage in a deployed Worker.
  const entryTableBytes =
    scanResult.table.offsets.byteLength +
    scanResult.table.types.byteLength +
    scanResult.table.objectTypes.byteLength +
    scanResult.table.headerLens.byteLength +
    scanResult.table.spanEnds.byteLength +
    scanResult.table.crc32s.byteLength +
    scanResult.table.oids.byteLength +
    scanResult.table.decompressedSizes.byteLength +
    scanResult.table.ofsBaseOffsets.byteLength +
    scanResult.table.resolved.byteLength;

  const idxViewBytes = estimateIdxViewBytes(resolveResult.idxView);

  log.info("fixture:stats", {
    fixtureName: fixture.name,
    packBytes: pack.size,
    objectCount: scanResult.objectCount,
    refDeltas: scanResult.refDeltaCount,
    ofsDeltas: scanResult.objectCount - scanResult.resolvedCount - scanResult.refDeltaCount,
    scanMs,
    resolveMs,
    totalMs: scanMs + resolveMs,
    scanSubrequests,
    resolveSubrequests: counter.count - scanSubrequests,
    subrequests: counter.count,
    idxBytes: resolveResult.idxBytes,
    refIndexBytes: resolveResult.refIndexBytes,
    entryTableBytes,
    refBaseOidBytes: scanResult.refBaseOids.byteLength,
    idxViewBytes,
    nodeHeapUsedBytes: after.heapUsed,
    nodeHeapDeltaBytes: after.heapUsed - before.heapUsed,
    nodeArrayBufferBytes: after.arrayBuffers,
    nodeRssBytes: after.rss,
    nodeRssDeltaBytes: after.rss - before.rss,
  });

  if (bucket.refsBytes !== resolveResult.refIndexBytes) {
    throw new Error(
      `Wrote ${bucket.refsBytes} refs bytes, expected ${resolveResult.refIndexBytes}`
    );
  }
  const generatedIdx = bucket.index;
  if (!generatedIdx) throw new Error("Missing generated index");
  if (generatedIdx.byteLength !== reference.size) {
    throw new Error(
      `Generated index has ${generatedIdx.byteLength} bytes, expected ${reference.size}`
    );
  }
  const expectedIdx = new Uint8Array(await reference.arrayBuffer());
  const mismatch = expectedIdx.findIndex((byte, index) => byte !== generatedIdx[index]);
  if (mismatch !== -1) {
    const start = Math.max(0, mismatch - 16);
    const end = Math.min(expectedIdx.byteLength, mismatch + 16);
    throw new Error(
      `Index mismatch at byte ${mismatch}. Expected ${bytesToHex(expectedIdx.subarray(start, end))}, got ${bytesToHex(generatedIdx.subarray(start, end))}`
    );
  }
  log.info("fixture:idx-match", { fixtureName: fixture.name });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
