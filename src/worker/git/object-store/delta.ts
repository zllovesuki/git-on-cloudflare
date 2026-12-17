/** The pack header sizes the delta program. Its first two varints size the objects. */
export function readDeltaHeader(delta: Uint8Array) {
  let pos = 0;

  const readSize = (fieldName: string) => {
    let value = 0;
    let factor = 1;
    while (pos < delta.length) {
      const byte = delta[pos++];
      value += (byte & 0x7f) * factor;
      // The scanner records sizes in Uint32Array. Bitwise shifts here would
      // turn a large declared result into a negative or wrapped allocation.
      if (value > 0xffffffff) {
        throw new Error(`delta: ${fieldName} exceeds supported 32-bit size range`);
      }
      if (!(byte & 0x80)) return value;
      if (factor > Number.MAX_SAFE_INTEGER / 128) {
        throw new Error(`delta: ${fieldName} is too large to decode safely`);
      }
      factor *= 128;
    }
    throw new Error("delta:truncated-varint");
  };

  const baseSize = readSize("base-size");
  const resultSize = readSize("result-size");
  return { baseSize, resultSize, headerLen: pos };
}

export function applyGitDelta(base: Uint8Array, delta: Uint8Array): Uint8Array {
  const { baseSize, resultSize, headerLen } = readDeltaHeader(delta);
  if (baseSize !== base.length) throw new Error("delta:base-size-mismatch");

  const out = new Uint8Array(resultSize);
  let outPos = 0;
  let pos = headerLen;

  while (pos < delta.length) {
    const opcode = delta[pos++];
    if (opcode & 0x80) {
      let copyOffset = 0;
      let copySize = 0;
      if (opcode & 0x01) copyOffset |= delta[pos++];
      if (opcode & 0x02) copyOffset |= delta[pos++] << 8;
      if (opcode & 0x04) copyOffset |= delta[pos++] << 16;
      if (opcode & 0x08) copyOffset |= delta[pos++] << 24;
      if (opcode & 0x10) copySize |= delta[pos++];
      if (opcode & 0x20) copySize |= delta[pos++] << 8;
      if (opcode & 0x40) copySize |= delta[pos++] << 16;
      if (copySize === 0) copySize = 0x10000;
      if (copyOffset < 0 || copyOffset + copySize > base.length) {
        throw new Error("delta:copy-out-of-bounds");
      }
      out.set(base.subarray(copyOffset, copyOffset + copySize), outPos);
      outPos += copySize;
      continue;
    }

    if (opcode === 0) throw new Error("delta:invalid-opcode");
    if (pos + opcode > delta.length) throw new Error("delta:insert-out-of-bounds");
    out.set(delta.subarray(pos, pos + opcode), outPos);
    outPos += opcode;
    pos += opcode;
  }

  if (outPos !== out.length) throw new Error("delta:result-size-mismatch");
  return out;
}
