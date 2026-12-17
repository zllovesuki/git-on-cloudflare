import { bytesToHex, isValidOid } from "@/worker/common/hex";
import type { OrderedPackSnapshot, SelectedPackEntries } from "./types";

// Shared by all repositories in this isolate. Charge the snapshot keys too,
// and cap the number of tiny entries to bound Map and typed-array overhead.
const MAX_BYTES = 1024 * 1024;
const MAX_TIPS = 128;
const bitmaps = new Map<string, Uint32Array>();
let cachedBytes = 0;

// Consecutive packs share a single bit space. Keep only their identity in the
// cache key so evicting an index or a graph can release its backing buffers.
function bitmapLayout(snapshot: OrderedPackSnapshot) {
  if (snapshot.remaining?.length) return;
  const starts = [0];
  let rows = 0;
  let key = "";
  for (const { packKey, packBytes, idx } of snapshot.packs) {
    rows += idx.count;
    starts.push(rows);
    // Stop before serializing an oversized catalog or allocating its bitmap.
    if (idx.idxChecksum.length !== 20 || rows / 8 + (key.length + packKey.length) * 2 > MAX_BYTES)
      return;
    // Length-prefix the key so separators in an R2 name remain unambiguous.
    key += `${packKey.length}:${packKey}:${packBytes}:${idx.count}:${bytesToHex(idx.idxChecksum)};`;
  }
  const words = Math.ceil(rows / 32);
  const bytes = words * Uint32Array.BYTES_PER_ELEMENT + (key.length + 40) * 2;
  if (bytes > MAX_BYTES) return;
  return { key, starts, words, bytes };
}

function lookup(key: string): Uint32Array | undefined {
  const bitmap = bitmaps.get(key);
  if (bitmap) {
    bitmaps.delete(key);
    bitmaps.set(key, bitmap);
  }
  return bitmap;
}

/** Cache only an exact, complete graph walk, before physical delta bases are added. */
export function rememberReachabilityBitmap(
  snapshot: OrderedPackSnapshot,
  wants: string[],
  haves: string[],
  needed: SelectedPackEntries
): void {
  if (wants.length !== 1 || haves.length || !isValidOid(wants[0])) return;
  const layout = bitmapLayout(snapshot);
  if (!layout) return;
  const key = layout.key + wants[0];
  if (lookup(key)) return;

  const bitmap = new Uint32Array(layout.words);
  for (let index = 0; index < needed.count; index++) {
    const slot = needed.packSlots[index];
    const entry = needed.entryIndices[index];
    const pack = snapshot.packs[slot];
    if (!pack || entry === undefined || entry >= pack.idx.count) return;
    // Preserve the exact owner selected by the walk, even for duplicate OIDs.
    const row = layout.starts[slot] + entry;
    bitmap[row >>> 5] |= 1 << (row & 31);
  }

  bitmaps.set(key, bitmap);
  cachedBytes += layout.bytes;
  while (cachedBytes > MAX_BYTES || bitmaps.size > MAX_TIPS) {
    const oldest = bitmaps.entries().next().value;
    if (!oldest) break;
    bitmaps.delete(oldest[0]);
    cachedBytes -= oldest[0].length * 2 + oldest[1].byteLength;
  }
}

export function readReachabilityBitmap(
  snapshot: OrderedPackSnapshot,
  wants: string[],
  haves: string[]
): SelectedPackEntries | undefined {
  if (wants.length !== 1 || !bitmaps.size || haves.length > bitmaps.size || !isValidOid(wants[0]))
    return;
  const layout = bitmapLayout(snapshot);
  if (!layout) return;
  const wanted = lookup(layout.key + wants[0]);
  if (!wanted) return;

  // If even one have lacks a full walk on this snapshot, let the normal
  // planner find common history. Subtract only from a request-local copy.
  const common: Uint32Array[] = [];
  for (const have of haves) {
    if (!isValidOid(have)) return;
    const known = lookup(layout.key + have);
    if (!known) return;
    common.push(known);
  }
  const selected = common.length ? wanted.slice() : wanted;
  for (const known of common) {
    for (let i = 0; i < selected.length; i++) selected[i] &= ~known[i];
  }

  // Count remaining set bits first so an incremental hit allocates space
  // only for its result, even if the cached history has millions of rows.
  let count = 0;
  for (let word of selected) {
    while (word) {
      word &= word - 1;
      count++;
    }
  }
  const packSlots = new Uint32Array(count);
  const entryIndices = new Uint32Array(count);
  let slot = 0;
  let index = 0;
  for (let i = 0; i < selected.length; i++) {
    let word = selected[i];
    while (word) {
      // Visit the lowest set bit first, advancing through packs in order.
      const row = i * 32 + 31 - Math.clz32(word & -word);
      while (row >= layout.starts[slot + 1]) slot++;
      packSlots[index] = slot;
      entryIndices[index] = row - layout.starts[slot];
      index++;
      word &= word - 1;
    }
  }
  return { packSlots, entryIndices, count };
}
