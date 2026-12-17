import { expect, it } from "vitest";
import { OidLookup } from "@/worker/git/core/oidLookup";

it("keeps raw OID indices stable through collisions, growth and owner replacement", () => {
  const lookup = new OidLookup(1);
  const count = 128;
  const names = new Uint8Array(count * 20);
  for (let index = 0; index < count; index++) {
    // Vary only the high bits of these bytes to force collisions in the
    // initial 16-slot table. Every key still has a distinct 20-byte value.
    names[index * 20] = (index >>> 4) << 4;
    names[index * 20 + 19] = (index & 15) << 4;
    lookup.set(names, index, index * 20);
  }
  expect(lookup.count).toBe(count);
  expect(lookup.get(new Uint8Array(20).fill(255))).toBe(-1);
  for (let i = 0; i < count; i++) expect(lookup.get(names, i * 20)).toBe(i);

  expect(lookup.keys.subarray(0, names.length)).toEqual(names);
  expect(lookup.intern(names, 20)).toBe(1);
  lookup.set(names, 999, 20);
  expect(lookup.get(names, 20)).toBe(999);
  expect(lookup.count).toBe(count);
});
