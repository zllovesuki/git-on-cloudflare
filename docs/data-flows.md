# Data flows

Git clients discover each service with `GET /:owner/:repo/info/refs?service=...`. The [Git routes](../src/worker/routes/git.ts) resolve the repository and check access on both discovery and POST requests.

## Push

1. Receive-pack discovery advertises current refs and capabilities. On `POST /:owner/:repo/git-receive-pack`, the Worker calls `beginReceive()` for a lease, refs and the active pack catalog. A concurrent push receives HTTP 503 with a ten-second retry delay.
2. The Worker reads the command section and checks ref names and expected old object IDs. Delete-only pushes skip pack upload.
3. For other updates the [receive pipeline](../src/worker/git/receive/pipeline.ts) stages the pack in R2. A known body length allows a fixed-length stream. An unknown length uses multipart upload with a reusable part buffer. The indexer checks the pack, resolves deltas and prepares the index and logical graph. For an offset-only delta graph it computes how long each compressed base is needed. If those spans fit the replay budget, it keeps them through their last dependent and can reconstruct evicted objects without another storage read. Other packs use a bounded range cache.
4. The [connectivity check](../src/worker/git/pack/indexer/connectivity.ts) follows staged objects reachable from the updated tips, including tag targets, all commit parents and nested trees. Gitlinks point into other repositories and are excluded. Each edge checks its target kind. The walk can stop at an already verified row. Otherwise it follows older edges through the matching graph, reading actual objects for legacy packs without one. A push can supply missing descendants of a previously unreferenced object. Only a successful receive records the verified rows in the new `.refs` file.
5. For a valid zero-object pack the Worker removes the staged bytes and publishes only the ref updates. The DO rechecks the lease and ref expectations in `finalizeReceive()`. It publishes the pack and ref changes together or rejects the update. [Publication recovery](./storage.md#publication-and-recovery) handles lost replies.

The response honors `report-status`, `side-band-64k` and `quiet`. A sideband response can start before publication. Check the Git status report for the final outcome.

## Fetch

Upload-pack advertises protocol v2. On `POST /:owner/:repo/git-upload-pack`, `ls-refs` reads HEAD and refs directly from the DO. It supports prefix filtering and optional tag peeling.

A `fetch` round without `done` returns acknowledgments or `NAK`, then a flush. The server expects complete client history and rejects shallow, deepen and filter arguments.

For a final request with wants, the [fetch planner](../src/worker/git/operations/fetch/plan.ts) uses one newest-first catalog snapshot. A request with haves starts with at most two packs. If a wanted object or required edge is missing, the planner doubles the loaded prefix until it can decide or has exhausted the catalog. It uses [cached exact bitmaps](./caching.md#request-and-isolate-memory) when available. Otherwise it uses the matching `.refs` files to [walk the Git graph](../src/worker/git/operations/fetch/refClosure.ts). It follows tag targets and every merge parent, then compares trees by object ID. Evidence from client haves lets the planner skip shared history and unchanged subtrees. A limit on exploring common ancestry can cause extra objects to be sent.

The planner passes selected pack positions to the [rewriter](../src/worker/git/pack/rewrite.ts). The rewriter adds required delta bases and resolves duplicate encodings so the pack is self-contained. It orders bases before deltas and computes output offsets in one pass. Physical REF bases can require older indexes even after the logical walk finishes. Clients that omit `ofs-delta` receive reference deltas in place of offset deltas.

When the client accepts offset deltas and the selection covers every physical row of the complete catalog exactly once, the Worker can stream the original entry regions oldest first. Offsets relative to a base in the same pack stay valid. A single pack retains its trailer. Combining packs requires a new header and digest. Partial catalogs, duplicates and omitted objects use the general rewriter.

The response streams pack bytes on sideband channel 1 and optional progress on channel 2. Consumer demand controls reads. Cancellation stops the stream.

### Fetch failures

| Condition                                                                                       | Response                                                                                                    |
| ----------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| Failed ref RPC, empty active catalog on final fetch, or missing required index before streaming | HTTP 503 with a five-second retry delay                                                                     |
| Unknown want in a ready snapshot                                                                | Git `ERR` packet before pack output                                                                         |
| Missing or invalid `.refs`                                                                      | Schedule a rebuild and return HTTP 503 with a ten-second retry delay, subject to the clone exception below. |
| Missing required graph edge or exhausted traversal budget                                       | HTTP 503 with a ten-second retry delay                                                                      |
| Assembly failure after response headers                                                         | Fatal message on channel 3 without the success flush                                                        |

A client with no haves can still clone when the only problem is missing `.refs` files. While the rebuild is pending, the server can send the deduplicated union of all active indexes. This may include objects outside the requested history. A stale or corrupt sidecar prevents this fallback.

## Browsing

The overview resolves the README against the same tip as the branch list. Tree and blob routes share preview rendering. Oversized blobs get raw links. `/raw` serves a blob by object ID as plain text, with `download=1` for an attachment. `/rawpath` resolves a ref and path and checks the referring host. Full blobs can stream through decompression. Delta blobs may require reconstruction in memory.

The commits page follows first parents. Older links carry the original tip and a cursor for the next parent. Numbered links can skip commits using validated `.refs` data, falling back to reading commits when needed. Expanding a merge requests JSON from `/commits/fragments/:oid` under the repository URL. The bounded preview follows first parents from each side branch and stops at known mainline commits.
