import { isValidOid } from "@/worker/common/hex";

// The route has already decoded the command section. Only arguments after
// the delimiter participate in negotiation. Keep the first occurrence order.
export function parseFetchArgs(args: readonly string[]) {
  const wants = new Set<string>();
  const haves = new Set<string>();
  let done = false;
  let noProgress = false;
  let ofsDelta = false;

  for (const arg of args) {
    if (arg.startsWith("want ") || arg.startsWith("have ")) {
      const oid = arg.slice(5);
      if (!isValidOid(oid)) return null;
      const selected = arg.startsWith("want ") ? wants : haves;
      selected.add(oid.toLowerCase());
    } else if (arg === "done") {
      done = true;
    } else if (arg === "no-progress") {
      noProgress = true;
    } else if (arg === "ofs-delta") {
      ofsDelta = true;
    } else if (/^(?:shallow|deepen(?:-since|-not|-relative)?|filter)(?: |$)/.test(arg)) {
      // The common-history walk relies on complete, unfiltered client graphs.
      // Do not silently assume a shallow boundary has all of its parents.
      return null;
    }
  }

  return { wants: [...wants], haves: [...haves], done, noProgress, ofsDelta };
}
