# Storage model

D1 stores users, namespaces, memberships, repositories, personal access tokens and grants. Each repository row carries a stable `doName`. The Worker derives the Durable Object ID from that name, so a repository created at a reused URL can have its own storage. The [route cache](./caching.md) helps resolve public paths.

## Repository metadata

The [repository Durable Object](../src/worker/do/repo/repoDO.ts) stores refs, HEAD, receive and compaction leases, version counters and maintenance records. HEAD defaults to `refs/heads/main` and is unborn when its target has no commit.

The DO's SQLite table `pack_catalog` records each pack's key, kind, state, tier, sequence range, object count, byte sizes, creation time and replacement key. Reads use active rows ordered by descending upper sequence number and then descending tier. Superseded rows can remain for diagnostics after their R2 files are removed.

Use the [catalog data access layer](../src/worker/do/repo/db/dal/) for SQLite operations. Change the [schema](../src/worker/do/repo/db/schema.ts) first and run `npm run db:generate` to generate migrations. The DO applies its migrations during initialization.

## R2 artifacts

[Key helpers](../src/worker/keys.ts) put packs under `do/<do-id>/objects/pack/`. Receive and compaction use distinct names derived from their lease tokens. A newly published pack has three files with the same stem.

| File    | Contents                                                                                      |
| ------- | --------------------------------------------------------------------------------------------- |
| `.pack` | Git objects encoded in full or as deltas, followed by a SHA-1 trailer                         |
| `.idx`  | Sorted object IDs, fanout, checksums and offsets for locating packed entries                  |
| `.refs` | Object types and outgoing Git references in index order, tied to the pack and index checksums |

The [reference index](../src/worker/git/pack/refIndex.ts) records a commit's root tree followed by all parents in order, a tag's target and a tree's children excluding gitlinks. Blobs have no outgoing references. The [backfill job](../src/worker/tasks/refBackfill.ts) can rebuild this file for an active pack using its existing index. Ordinary reads use the active pack catalog and indexes. Legacy loose copies are relevant only to diagnostics.

New `.refs` files use PREF version 2. A local edge is a signed 32-bit row in the matching `.idx`. A negative edge encodes `-1 - row` in a dictionary of distinct external object IDs. External identities therefore survive compaction of other packs. Each type byte carries one verified-connectivity bit. A CRC32 covers the graph, verification bits and header, which includes the source pack and index checksums.

Version 1 files remain readable. Their rows have no verification proofs. Backfill and compaction also start with unverified rows, since an index can include unreachable objects. The next push that refers to such a row must establish connectivity. Workers predating version 2 cannot read the new sidecars. Retain a version 2 reader when rolling back.

## Publication and recovery

A staged pack becomes visible when the DO commits its catalog row. The Worker finishes R2 writes before asking the DO to publish. A local storage transaction covers the catalog and DO key-value updates. R2 writes and queue sends happen outside that transaction.

The DO stores the latest receive result, including for a refs-only update. For compaction, the pending deletion record also serves as a receipt for the catalog swap. If an RPC reply is lost, the Worker asks the DO to [resolve publication](../src/worker/do/repo/catalog/publication.ts) using the original lease token and pack key. The DO can confirm the commit or revoke a matching lease. An unknown outcome leaves the artifacts in place.

## Compaction and cleanup

The DO selects a bounded window of source packs from an overflowing tier. The [queue consumer](../src/worker/tasks/compaction.ts) merges their sorted indexes, keeps one position per object ID and opens additional indexes only when required for delta bases. The DO checks the lease, active receive state, catalog version and source rows before activating the replacement and superseding the sources.

A delayed deletion job gives readers time to finish using the old snapshot. It removes all three files for each superseded pack and acknowledges the pending record. The DO alarm retries missed cleanup. Manual pack removal accepts only superseded rows and preserves the row if any file deletion fails.

Idle cleanup requires an empty repository with no live lease or active packs. It rechecks activity after listing R2 objects and before clearing local storage. An explicit [repository purge](../src/worker/tasks/repositoryDelete.ts) also removes the D1 row and reconciles the public route. Retries continue cleanup under the original storage identity.
