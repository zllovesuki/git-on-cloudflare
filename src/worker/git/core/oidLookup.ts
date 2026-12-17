const OID_BYTES = 20;

/**
 * Intern SHA-1s in insertion order. The hash table stores only row numbers.
 * Rehashing keeps the rows stable, including the mutable owner of a duplicate
 * object during a pack rewrite.
 */
export class OidLookup {
  private rows: Int32Array;
  private names: Uint8Array;
  private values: Int32Array;
  private size = 0;

  constructor(minimumEntries: number) {
    let slots = 16;
    while (slots * 0.7 < minimumEntries) slots *= 2;
    this.rows = new Int32Array(slots).fill(-1);
    const capacity = Math.floor(slots * 0.7);
    this.names = new Uint8Array(capacity * OID_BYTES);
    this.values = new Int32Array(capacity);
  }

  get count(): number {
    return this.size;
  }

  /** Row i always starts at 20 * i. Growth can replace the backing buffer. */
  get keys(): Uint8Array {
    return this.names;
  }

  get(bytes: Uint8Array, start = 0): number {
    const row = this.rows[this.findSlot(bytes, start)];
    return row < 0 ? -1 : this.values[row];
  }

  set(bytes: Uint8Array, value: number, start = 0): void {
    // intern() can grow and replace this.values.
    const row = this.intern(bytes, start);
    this.values[row] = value;
  }

  /** The default value of a new key is its dense dictionary index. */
  intern(bytes: Uint8Array, start = 0): number {
    let slot = this.findSlot(bytes, start);
    const existing = this.rows[slot];
    if (existing >= 0) return existing;
    if (this.size === this.values.length) {
      this.grow();
      slot = this.findSlot(bytes, start);
    }
    const row = this.size++;
    this.names.set(bytes.subarray(start, start + OID_BYTES), row * OID_BYTES);
    this.rows[slot] = row;
    this.values[row] = row;
    return row;
  }

  private grow(): void {
    this.rows = new Int32Array(this.rows.length * 2).fill(-1);
    const capacity = Math.floor(this.rows.length * 0.7);
    const names = new Uint8Array(capacity * OID_BYTES);
    const values = new Int32Array(capacity);
    names.set(this.names);
    values.set(this.values);
    this.names = names;
    this.values = values;
    for (let row = 0; row < this.size; row++) {
      this.rows[this.findSlot(names, row * OID_BYTES)] = row;
    }
  }

  private findSlot(bytes: Uint8Array, start: number): number {
    // The FNV-1a hash picks only a starting slot. Compare all 20 bytes on
    // every occupied slot so distinct IDs colliding here remain independent.
    let hash = 2166136261;
    for (let i = 0; i < OID_BYTES; i++) {
      hash = Math.imul(hash ^ bytes[start + i], 16777619);
    }
    const mask = this.rows.length - 1;
    let slot = hash & mask;
    while (this.rows[slot] >= 0) {
      const keyStart = this.rows[slot] * OID_BYTES;
      let i = 0;
      while (i < OID_BYTES && this.names[keyStart + i] === bytes[start + i]) i++;
      if (i === OID_BYTES) return slot;
      slot = (slot + 1) & mask;
    }
    return slot;
  }
}
