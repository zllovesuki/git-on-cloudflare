import { expect } from "vitest";
import { asBufferSource } from "@/worker/common/webtypes";
import {
  concatChunks,
  decodePktLines,
  delimPkt,
  flushPkt,
  pktLine,
  type PktItem,
} from "@/worker/git/core/pktline";

type FetchRequest = {
  wants: string[];
  haves?: string[];
  done?: boolean;
  agent?: string | false;
  noProgress?: boolean;
  ofsDelta?: boolean;
};

export function buildFetchBody(args: FetchRequest): Uint8Array {
  const chunks: Uint8Array[] = [];
  chunks.push(pktLine("command=fetch\n"));
  if (args.agent !== false) {
    chunks.push(pktLine(`agent=${args.agent || "test"}\n`));
  }
  chunks.push(delimPkt());
  if (args.noProgress) chunks.push(pktLine("no-progress\n"));
  if (args.ofsDelta) chunks.push(pktLine("ofs-delta\n"));
  for (const want of args.wants) chunks.push(pktLine(`want ${want}\n`));
  for (const have of args.haves || []) chunks.push(pktLine(`have ${have}\n`));
  if (args.done) chunks.push(pktLine("done\n"));
  chunks.push(flushPkt());
  return concatChunks(chunks);
}

export function buildLsRefsBody(args: string[] = []): Uint8Array {
  return concatChunks([
    pktLine("command=ls-refs\n"),
    delimPkt(),
    ...args.map((arg) => pktLine(`${arg}\n`)),
    flushPkt(),
  ]);
}

export async function postUploadPack(
  repoId: string,
  body: Uint8Array,
  contentEncoding?: string
): Promise<Response> {
  // Keep the packet builders usable in Node without loading the Worker runtime.
  const { exports: workerExports } = await import("cloudflare:workers");
  const { toRequestBody } = await import("./test-helpers");
  const headers = new Headers({
    "Content-Type": "application/x-git-upload-pack-request",
    "Git-Protocol": "version=2",
  });
  if (contentEncoding) headers.set("Content-Encoding", contentEncoding);
  return workerExports.default.fetch(`https://example.com/${repoId}/git-upload-pack`, {
    method: "POST",
    headers,
    body: toRequestBody(body),
  });
}

export function postFetch(repoId: string, args: FetchRequest): Promise<Response> {
  return postUploadPack(repoId, buildFetchBody(args));
}

function isPktLine(item: PktItem): item is Extract<PktItem, { type: "line" }> {
  return item.type === "line";
}

// A v2 ACK-only, ls-refs, or final packfile response contains one section.
// Account for every wire byte, including the final flush.
async function readUploadPackPackets(response: Response) {
  expect(response.status).toBe(200);
  expect(response.headers.get("Content-Type")).toBe("application/x-git-upload-pack-result");
  const bytes = new Uint8Array(await response.arrayBuffer());
  const packets = decodePktLines(bytes);
  expect(packets.at(-1)).toEqual({ type: "flush" });
  const lines = packets.filter(isPktLine);
  expect(lines).toHaveLength(packets.length - 1);
  const framedLength = lines.reduce((size, line) => size + 4 + line.raw.length, 4);
  expect(framedLength).toBe(bytes.length);
  return lines;
}

export async function readUploadPackLines(response: Response): Promise<string[]> {
  const lines = await readUploadPackPackets(response);
  return lines.map((line) => line.text);
}

export async function readFetchPack(response: Response) {
  const lines = await readUploadPackPackets(response);
  expect(lines[0]?.text).toBe("packfile\n");
  const chunks: Uint8Array[] = [];
  const progress: string[] = [];
  for (const line of lines.slice(1)) {
    // The 65,520-byte limit includes the four-byte pkt-line length.
    expect(line.raw.length + 4).toBeLessThanOrEqual(65_520);
    if (line.raw[0] === 1) chunks.push(line.raw.subarray(1));
    else if (line.raw[0] === 2) progress.push(line.text.slice(1));
    else throw new Error(`Unexpected upload-pack sideband: ${line.text}`);
  }

  const pack = concatChunks(chunks);
  expect(pack.length).toBeGreaterThanOrEqual(32);
  expect(new TextDecoder().decode(pack.subarray(0, 4))).toBe("PACK");
  const header = new DataView(pack.buffer, pack.byteOffset, 12);
  expect(header.getUint32(4)).toBe(2);
  const digest = await crypto.subtle.digest("SHA-1", asBufferSource(pack.subarray(0, -20)));
  expect(pack.subarray(-20)).toEqual(new Uint8Array(digest));
  return {
    pack,
    progress,
    firstBand: lines[1]?.raw[0],
    dataPackets: chunks.length,
    objectCount: header.getUint32(8),
  };
}

/** Re-index the actual response, resolving deltas and preserving duplicate OIDs. */
export async function readFetchOids(pack: Uint8Array): Promise<string[]> {
  const { env } = await import("cloudflare:workers");
  const { indexTestPack } = await import("./test-indexer");
  const { getOidHexAt } = await import("@/worker/git/object-store/idxView");
  const key = `verify/fetch-${crypto.randomUUID()}.pack`;
  await env.REPO_BUCKET.put(key, asBufferSource(pack));
  const { idxView } = await indexTestPack(env, key, pack.length);
  return Array.from({ length: idxView.count }, (_, i) => getOidHexAt(idxView, i));
}

export function decodePktTextLines(bytes: Uint8Array): string[] {
  return decodePktLines(bytes)
    .filter(isPktLine)
    .map((item) => item.text.trim());
}

// Exact pkt-line payloads, including trailing LF. Use `decodePktTextLines`
// when a test wants trimmed human-readable lines instead.
export function decodePktLinePayloads(bytes: Uint8Array): string[] {
  return decodePktLines(bytes)
    .filter(isPktLine)
    .map((item) => item.text);
}

export function findBytes(haystack: Uint8Array, needle: Uint8Array): number {
  outer: for (let i = 0; i <= haystack.length - needle.length; i++) {
    for (let j = 0; j < needle.length; j++) {
      if (haystack[i + j] !== needle[j]) continue outer;
    }
    return i;
  }
  return -1;
}
