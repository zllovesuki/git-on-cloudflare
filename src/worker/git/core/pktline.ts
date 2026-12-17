// Minimal pkt-line encoder/decoder utilities for Git protocol v2
// See https://git-scm.com/docs/pack-protocol and protocol-v2 docs

export const FLUSH = "0000"; // flush-pkt
export const DELIM = "0001"; // delim-pkt
export const RESPONSE_END = "0002"; // response-end-pkt
export const MAX_PKT_LINE_BYTES = 65_520; // includes the four length bytes

function toHex4(n: number): string {
  // 4 hex digits, lowercase
  return n.toString(16).padStart(4, "0");
}

/**
 * Creates a pkt-line formatted packet from a string or byte array.
 * Prepends a 4-byte hex length prefix to the data.
 * @param s - Input string or byte array
 * @returns Pkt-line formatted byte array
 */
export function pktLine(s: string | Uint8Array): Uint8Array {
  const payload = typeof s === "string" ? new TextEncoder().encode(s) : s;
  const len = payload.byteLength + 4; // length includes the 4-byte header
  if (len > MAX_PKT_LINE_BYTES) throw new RangeError("Git pkt-line exceeds maximum length");
  const header = new TextEncoder().encode(toHex4(len));
  const out = new Uint8Array(header.byteLength + payload.byteLength);
  out.set(header, 0);
  out.set(payload, header.byteLength);
  return out;
}

/**
 * Creates a flush packet (0000) to signal end of a pkt-line stream.
 * @returns Flush packet byte array
 */
export function flushPkt(): Uint8Array {
  return new TextEncoder().encode(FLUSH);
}

/**
 * Creates a delimiter packet (0001) for protocol v2.
 * @returns Delimiter packet byte array
 */
export function delimPkt(): Uint8Array {
  return new TextEncoder().encode(DELIM);
}

export function responseEndPkt(): Uint8Array {
  return new TextEncoder().encode(RESPONSE_END);
}

/**
 * Concatenates multiple byte arrays into a single array.
 * @param chunks - Array of byte arrays to concatenate
 * @returns Single concatenated byte array
 */
export function concatChunks(chunks: Uint8Array[]): Uint8Array {
  const total = chunks.reduce((acc, c) => acc + c.byteLength, 0);
  const out = new Uint8Array(total);
  let offset = 0;
  for (const c of chunks) {
    out.set(c, offset);
    offset += c.byteLength;
  }
  return out;
}

export type PktItem =
  | { type: "line"; text: string; raw: Uint8Array }
  | { type: "flush" }
  | { type: "delim" }
  | { type: "response-end" };

/**
 * Decode a complete buffer. A malformed tail invalidates the whole request
 * so a prefix of the client's wants never becomes a valid fetch on its own.
 * Parses the stream into individual lines, flush, and delimiter packets.
 * @param buf - Buffer containing pkt-line data
 * @returns Array of decoded packets with type and content
 */
export function decodePktLines(buf: Uint8Array): PktItem[] {
  const td = new TextDecoder();
  let off = 0;
  const out: PktItem[] = [];
  while (off + 4 <= buf.byteLength) {
    const hdr = td.decode(buf.subarray(off, off + 4));
    off += 4;
    if (hdr === FLUSH) {
      out.push({ type: "flush" });
      continue;
    }
    if (hdr === DELIM) {
      out.push({ type: "delim" });
      continue;
    }
    if (hdr === RESPONSE_END) {
      out.push({ type: "response-end" });
      continue;
    }
    const len = parseInt(hdr, 16);
    if (
      !/^[0-9a-f]{4}$/i.test(hdr) ||
      len < 4 ||
      len > MAX_PKT_LINE_BYTES ||
      off + (len - 4) > buf.byteLength
    ) {
      return [];
    }
    const payLen = len - 4;
    const payload = buf.subarray(off, off + payLen);
    off += payLen;
    const text = td.decode(payload);
    out.push({ type: "line", text, raw: payload });
  }
  return off === buf.byteLength ? out : [];
}
