/**
 * Shared Git object parsing helpers
 */

import { parseGitObject, type GitObjectType } from "./objects";
import { parseCommitLinks } from "./commitParse";
import { createInflateStream, createBlobFromBytes } from "@/worker/common";

const td = new TextDecoder();

/**
 * Inflate a zlib-compressed Git object (with header) and return its type and payload.
 * Returns null on error.
 */
export async function inflateAndParseHeader(
  zdata: Uint8Array
): Promise<{ type: GitObjectType; payload: Uint8Array } | null> {
  try {
    const stream = createBlobFromBytes(zdata).stream().pipeThrough(createInflateStream());
    const raw = new Uint8Array(await new Response(stream).arrayBuffer());
    const { type, payload } = parseGitObject(raw);
    return { type, payload };
  } catch {
    return null;
  }
}

// A commit message or tag signature may be much larger than its headers,
// and may itself quote another object. Stop at the first empty line.
function decodeHeaders(payload: Uint8Array): string {
  let start = 0;
  while (start < payload.length) {
    const end = payload.indexOf(0x0a, start);
    if (end < 0) break;
    if (end === start || (end === start + 1 && payload[start] === 0x0d)) {
      return td.decode(payload.subarray(0, start));
    }
    start = end + 1;
  }
  return td.decode(payload);
}

export function parseCommitRefs(payload: Uint8Array) {
  return parseCommitLinks(decodeHeaders(payload));
}

/**
 * Parse annotated tag payload to extract its target OID and type.
 */
export function parseTagTarget(
  payload: Uint8Array
): { targetOid: string; targetType: GitObjectType } | null {
  const headers = decodeHeaders(payload);
  const targetOid = headers.match(/^object ([0-9a-fA-F]{40})$/m)?.[1].toLowerCase();
  const targetType = headers.match(/^type (.+)$/m)?.[1];
  if (!targetOid) return null;
  switch (targetType) {
    case "commit":
    case "tree":
    case "blob":
    case "tag":
      return { targetOid, targetType };
    default:
      return null;
  }
}
