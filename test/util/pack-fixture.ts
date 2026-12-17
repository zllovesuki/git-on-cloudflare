import path from "node:path";

// Only the Node host resolves paths. The Worker gets the basename and two
// fixed service endpoints, even when the selected pack is outside this repo.
export function packFixturePaths(selection: string) {
  const pack =
    selection === "1"
      ? path.resolve(
          import.meta.dirname,
          "../../uncommitted-fixture/pack-395a180893e59dad8ef9d7fa135ecd8b1b399bb1.pack"
        )
      : path.resolve(selection);
  const { dir, name, ext, base } = path.parse(pack);
  if (ext !== ".pack") {
    throw new Error("Set PACK_INDEXER_FIXTURE to 1 or the path to a Git .pack file");
  }
  return { pack, idx: path.join(dir, `${name}.idx`), name: base };
}
