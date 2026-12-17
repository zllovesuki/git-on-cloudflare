# Caching

[Repository access checks](../src/worker/repositories/route.ts) run before repository data is served. The `ROUTES` KV binding holds candidates for public paths. D1 supplies current visibility and verifies that the path still belongs to the same repository. Route sync and purge jobs look up the current occupant so a delayed job can repair a reused path.

## Shared Worker caches

[Cache helpers](../src/worker/cache/cache.ts) use synthetic same-origin GET keys scoped by the repository's `doName`. Private requests bypass reads and writes in both named caches. Public cache writes run in the background and can fail without failing the request.

The `git-on-cf:json` cache holds data used to build pages. Every key includes the repository identity.

| Key path               | Additional inputs                        | Lifetime                               |
| ---------------------- | ---------------------------------------- | -------------------------------------- |
| `/_cache/refs`         | None                                     | 1 minute                               |
| `/_cache/tree`         | Ref, path and format version             | 1 minute for directories only          |
| `/_cache/readme`       | Tip object ID                            | 5 minutes                              |
| `/_cache/commits`      | Starting object ID, page size and offset | 1 hour                                 |
| `/_cache/commit-diff`  | Commit ID and format version             | 1 day for complete results             |
| `/_cache/commit-patch` | Commit ID, path and format version       | 1 day unless the result is `not_found` |

Git discovery and `ls-refs` bypass the UI ref cache. A failed ref RPC returns an error without writing a cache entry. A successful read can describe an empty repository with an unborn HEAD.

The `git-on-cf:objects` cache stores Git payload bytes under `/_cache/obj/<doName>/<oid>` for one year. Entries carry the Git type and uncompressed size. Preview readers can decline an oversized blob without consuming the cached body. Raw downloads can stream a hit. On a miss, the download reads the pack directly and avoids buffering a second copy for a cache write.

## Request and isolate memory

A request shares its limiter, subrequest budget and repository-specific memo through `CacheContext`. The memo coalesces catalog and index loads. Independent reads of the same object with the same size limit can share a pending result. Recursive delta reads track physical pack positions and can try another copy when a base is missing or a cycle is detected. Failed candidates stay local to that walk.

The isolate keeps separate bounded caches of parsed `.idx` and `.refs` views. Index keys include the pack key and size. Reference views use the pack key, pack size and index checksum. Large reference files are read incrementally. Compact pages retain local indexes and a dictionary for external targets. Repeated target IDs in version 1 files are interned while reading. A view that exceeds its cache budget can still be used by the current request. The DO catalog determines which packs are active.

A [reachability bitmap](../src/worker/git/operations/fetch/bitmaps.ts) records one bit per physical row selected by a complete single-tip walk without haves. The isolate retains up to 1 MiB across 128 tips. A hit requires the identical ordered catalog with matching pack keys, sizes, counts and index checksums. An incremental hit also requires a matching bitmap for every have. A change to the packset causes a miss. The cache never stores partial walks, legacy index unions or extra physical delta bases.

## HTTP responses

Signed-in pages use `no-store`. Anonymous owner listings may be cached briefly and vary by cookie. Private repository data and receive-pack responses use `no-store`. Public raw URLs pinned to an object ID are immutable. A public raw path using a branch or tag requires revalidation because its target can change.
