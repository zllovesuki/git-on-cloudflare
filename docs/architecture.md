# Architecture overview

The Worker serves Git Smart HTTP and renders the repository browser. D1 owns identity and access. Each repository has a Durable Object (DO) that owns refs, HEAD and the active pack catalog. The Worker reads and writes Git pack data directly in R2.

## Request routing

[The Worker entry point](../src/worker/index.ts) registers Hono routes for Git, admin APIs and authentication before the general repository browser. Keep `/auth` ahead of the `/:owner` route. The Worker owns HTML routes. The `ASSETS` binding serves Vite output with HTML handling disabled.

[Request middleware](../src/worker/routes/hono.ts) creates one D1 session, request ID, logger factory, cache context and subrequest limiter. Pushes and the OIDC callback start on the primary. Fetches and other reads can use an incoming D1 bookmark. When the bookmark advances, the middleware returns it in a header and cookie.

[Repository resolution](../src/worker/repositories/route.ts) checks the requested slugs and storage identity against D1. Anonymous repository reads require a matching `ROUTES` KV candidate. A signed-in browser or a Git client supplying a Basic password can use D1 fallback. Git fallback requires a verified personal access token (PAT).

Tessera OIDC establishes a browser session. Private repository pages and admin operations require namespace membership. Mutating admin requests also require a same-origin check. Git uses HTTP Basic with the namespace slug as username and a PAT as password. Every push requires a push grant.

## Git and storage

| Component                                        | Responsibility                                                                                                         |
| ------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------- |
| [Git routes](../src/worker/routes/git.ts)        | Authenticate requests and dispatch discovery, upload-pack and receive-pack. Git URLs accept an optional `.git` suffix. |
| [Repository DO](../src/worker/do/repo/repoDO.ts) | Serve metadata snapshots and publish receive and compaction results through typed RPCs and local storage transactions. |
| [Object store](../src/worker/git/object-store/)  | Locate objects in active indexes, read packed entries and resolve delta bases.                                         |
| [Pack code](../src/worker/git/pack/)             | Scan incoming packs, build indexes and assemble outgoing packs for fetch and compaction.                               |
| [Queue consumers](../src/worker/tasks/)          | Compact packs, remove superseded artifacts, rebuild reference indexes, reconcile public routes and purge repositories. |

The DO alarm clears expired leases, retries pending compaction work and handles idle cleanup. [Storage](./storage.md) describes the publication and recovery rules.

## Repository browser

[UI routes](../src/worker/routes/ui/) prepare page data and pass it through `renderUiDocumentResponse()`. The [view registry](../src/client/server/registry.tsx) chooses the React page and client entrypoints. The Worker streams server-rendered HTML. Vite builds the [browser entrypoints](../src/client/entrypoints.ts) that hydrate interactive components such as the ref picker and merge expander.

See [data flows](./data-flows.md) for request behavior and [caching](./caching.md) for visibility and freshness rules.
