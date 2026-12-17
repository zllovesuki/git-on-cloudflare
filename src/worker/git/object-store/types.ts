import type { GitObjectType } from "@/worker/git/core";
export type { PackCatalogRow } from "@/worker/do/repo/db/schema";

export type PackedObjectLocation = {
  packKey: string;
  objectIndex: number;
  offset: number;
  nextOffset: number;
};

export type PackedObjectResult = PackedObjectLocation & {
  oid: string;
  type: GitObjectType;
  payload: Uint8Array;
};

export type PackedObjectReadResult = PackedObjectResult | undefined;

/** A preview can report the size of a blob without allocating its contents. */
export type TooLargeBlob = {
  type: "blob";
  tooLarge: true;
  size: number;
};

export type BoundedPackedObjectReadResult = PackedObjectReadResult | TooLargeBlob;

export type IdxView = {
  packKey: string;
  count: number;
  fanout: Uint32Array;
  rawNames: Uint8Array;
  offsets: Float64Array;
  /** Start of the next pack entry for each object index; last entry points at the pack trailer. */
  nextOffsetByIndex: Float64Array;
  /** Pack offsets sorted ascending, paired with sortedOffsetIndices for binary search. */
  sortedOffsets: Float64Array;
  /** Entry indices corresponding to each element of sortedOffsets. */
  sortedOffsetIndices: Uint32Array;
  packSize: number;
  /** Pack checksum copied from the `.idx` trailer. */
  packChecksum: Uint8Array;
  /** Checksum of the `.idx` contents before its final checksum field. */
  idxChecksum: Uint8Array;
};
