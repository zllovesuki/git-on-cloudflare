# git-on-cloudflare

[![Deploy to Cloudflare Workers](https://deploy.workers.cloudflare.com/button)](https://deploy.workers.cloudflare.com/?url=https://github.com/zllovesuki/git-on-cloudflare)

**A Git Smart HTTP server running on Cloudflare Workers.** Host public and private repositories, push and fetch with Git, and browse code and history in the web UI.

> **Upgrade Notice:** The streaming-push closure release removed all legacy receive paths and rollback machinery. If upgrading from a pre-streaming deployment, you **must** first deploy and validate the cutover release (commit `98ad7dd`) before deploying the current version. See `MIGRATION-STREAMING-PUSH.md` for the required deployment sequence.

> **tessera Ownership Upgrade Notice:** Legacy owner-token authentication has also been replaced by tessera browser sessions, D1-backed repository ownership, and personal access tokens. If upgrading an existing fork or self-hosted deployment from before the tessera migration, follow `MIGRATION-TESSERA-OIDC.md` before deploying latest `main`.

## Key Features

- **Git protocol v2** for `ls-refs` and `fetch`, with Smart HTTP receive-pack for pushes
- **Strong consistency** via Durable Objects for refs/HEAD (the hard part of distributed Git)
- **Two-tier caching** for public UI data and immutable Git objects
- **Streaming pack assembly** from R2 with range reads for efficient clones
- **Streaming push pipeline** with atomic pack ingress and queue-driven compaction
- **Modern web UI** with Tailwind CSS v4, React SSR, and focused client islands
- **Interactive merge commit exploration** - expand merge commits to see side branch history
- **Safer raw views**: `text/plain` for `/raw` by default and same‑origin Referer check for `/rawpath` to prevent hotlinking

## Local development

```bash
# Clone the project
git clone https://github.com/zllovesuki/git-on-cloudflare
cd git-on-cloudflare
npm ci --ignore-scripts
cp .dev.vars.example .dev.vars
npm run db:migrate:local

# Start locally with Vite + Workers SSR (no Docker required)
npm run dev
```

Configure your tessera OIDC client in `.dev.vars` and register the local
`/auth/callback` URL with the provider. Open the origin Vite prints, sign in,
and create a repository and a push token at `/auth/account`. From an existing
Git repository, use the namespace slug as the Basic username and the token
as the password. Replace the example origin and slugs with your own.

```bash
git push http://alice@localhost:5173/alice/example HEAD:refs/heads/main
```

TSX edits trigger Vite-powered Worker reloads and CSS changes hot-update through the client entry.

## Technical Architecture

Each repository has a Durable Object that publishes refs, HEAD and pack catalog
changes in a local transaction. Workers stream pack bytes to R2 and use the
catalog to discover active packs. D1 holds ownership, membership and grants.
The route cache in KV helps admit anonymous requests. D1 verifies each candidate.

Fetch planning walks commit, tag and tree edges from per-pack `.refs` indexes.
It passes selected `.idx` positions to the rewriter, which resolves physical
delta dependencies and streams a self-contained pack. Queue consumers use the
same rewriter for compaction. See [data flows](docs/data-flows.md) for retry
behavior and the compatibility path for older packs.

## Deploy to Production

```bash
# Configure Cloudflare account
wrangler login

# Set session and tessera OIDC secrets
wrangler secret put SESSION_SECRET
wrangler secret put TESSERA_OIDC_CLIENT_SECRET

# Deploy to Workers
npm run deploy
```

Your Git server will deploy to your configured route or to `*.workers.dev`, depending on your Wrangler configuration. Push repos, browse code, and manage account tokens from the edge.

> **Upgrading an existing deployment?** Read `MIGRATION-STREAMING-PUSH.md` first if you are pre-streaming, then `MIGRATION-TESSERA-OIDC.md` if you are crossing the tessera ownership migration.

## Authentication

Authentication uses tessera OIDC for browser sessions and goc personal access tokens for Git over HTTP Basic.

```bash
# Development
cp .dev.vars.example .dev.vars

# Production
wrangler secret put SESSION_SECRET
wrangler secret put TESSERA_OIDC_CLIENT_SECRET
```

- Public repos can be cloned and browsed anonymously when present in the route cache.
- Private repos require a signed-in namespace member for web UI access.
- Git pushes require a PAT with push access; HTTP Basic username must match the namespace slug.
- Manage repositories and PATs at `/auth/account`.

> [!TIP]
> For local `vite dev` testing, you may want to configure Git credentials up front instead of waiting for an interactive prompt. Miniflare currently has a bug where some backend `401 Unauthorized` responses can surface as a `500`, which prevents Git from prompting as it normally would against a deployed Worker.
>
> For example, if your namespace is `rachel` and your PAT is `goc_abcd1234_secret`, you can send the `Authorization` header explicitly:
>
> ```bash
> git -c http.extraHeader='Authorization: Basic <base64(rachel:goc_abcd1234_secret)>' \
>   push http://127.0.0.1:5173/rachel/my-repo HEAD:refs/heads/main
> ```

Admin endpoints for compaction and repository management require a signed-in tessera session with namespace membership. An admin dashboard is available at `/:owner/:repo/admin`.

## Configuration

Environment variables:

```bash
REPO_DO_IDLE_MINUTES=30      # Cleanup idle repos after 30 min
LOG_LEVEL=info               # debug|info|warn|error
SESSION_SECRET=...           # Browser session sealing secret
TESSERA_OIDC_ISSUER=...      # tessera issuer URL
TESSERA_OIDC_CLIENT_ID=...   # tessera client id
TESSERA_OIDC_CLIENT_SECRET=... # tessera client secret
```

See `.dev.vars.example` and `wrangler.jsonc` for the complete configuration.

## Documentation

- [API Endpoints](docs/api-endpoints.md) - Complete HTTP API reference
- [Architecture Overview](docs/architecture.md) - Module structure and components
- [Storage Model](docs/storage.md) - Hybrid DO + R2 storage design
- [Data Flows](docs/data-flows.md) - Push, fetch, and web UI flows
- [Caching Strategy](docs/caching.md) - Two-tier caching implementation
- [Streaming Push Migration Guide](MIGRATION-STREAMING-PUSH.md) - Required path for pre-streaming deployments
- [tessera Ownership Migration Guide](MIGRATION-TESSERA-OIDC.md) - Required path for deployments crossing the legacy auth cutover

## Limitations

- CPU, memory and subrequest limits depend on the deployment. See `wrangler.jsonc` for this Worker's configuration.
- The scanner accepts up to 300,000 objects in a pack without REF deltas and 250,000 in a pack containing REF deltas. Large individual objects, graph edges and concurrent requests also consume isolate memory. The [domain upload limit](https://developers.cloudflare.com/workers/platform/limits/#request-and-response-limits) can prevent a large push from reaching the Worker.
- HTTP(S) only, no SSH protocol support
- No server-side hooks yet
- Fetch sends self-contained packs and supports full histories. Shallow and filtered fetches are unsupported.

## Tests

```bash
npm run typecheck       # Generate binding types and check both application and tests
npm run test            # Node unit tests
npm run test:workers    # Local Worker integration tests
npm run test:auth       # Dedicated Git authentication suite
```

The default suite includes a small criss-cross merge. To exercise graph
planning over 20,480 linear commits and a 64-branch history, opt in explicitly.
These tests measure in-memory graph work and validate exact object sets.
They do not measure network latency or end-to-end pack throughput.

```bash
GRAPH_SCALE=1 npm run test -- --maxWorkers=1 test/graph-scale.test.ts
```

To compare the generated index byte-for-byte with Git's, set
`PACK_INDEXER_FIXTURE` to a self-contained `.pack` file with a matching `.idx`
beside it. Both commands report object counts, byte sizes, elapsed times and
indexer subrequests. The Worker test skips this check by default. Setting
`PACK_INDEXER_FIXTURE=1` selects the 42 MiB pair under `uncommitted-fixture/`,
which is also the default when running the Node script directly.

```bash
PACK_INDEXER_FIXTURE=/path/to/pack-example.pack npm run test:workers -- --maxWorkers=1 test/pack-indexer-fixture.worker.test.ts
PACK_INDEXER_FIXTURE=/path/to/pack-example.pack node_modules/.bin/tsx test/scripts/validate-fixture-indexer.ts
```

## License

MIT
