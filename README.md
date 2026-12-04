# omnihedron

A GraphQL server for PostgreSQL, written in Rust, that follows [PostGraphile](https://www.graphile.org/postgraphile/).

omnihedron reads a PostgreSQL schema when it starts and serves a GraphQL API for it: connections with cursors, filters, ordering, aggregates, relations, full-text search and subscriptions. The schema it builds and the answers it gives are those of PostGraphile 4 and the plugins listed [below](#key-design-points). A client written for such an API needs no change.

It is built for the databases that indexers write: it serves Omniplex and [SubQuery](https://subquery.network/) databases. On top of PostGraphile it has what those need: history by block height, `_metadata`, and a schema that reloads when the indexer changes it.

It began as a replacement for SubQuery's [`@subql/query`](https://github.com/subquery/subql/tree/main/packages/query), which is PostGraphile with a set of plugins. So it also takes that service's command line and environment variables, and drops in where that service ran. The [migration guide](docs/content/docs/migration.mdx) has the short list of differences, and what changes for clients of omnihedron 1.x.

It is not all of PostGraphile. It is read-only: queries and subscriptions, no mutations. It exposes no SQL functions other than full-text search functions.

---

## Why Rust?

PostGraphile runs on Node.js, on one thread. Under high query concurrency the event loop saturates and the process becomes the bottleneck — even when PostgreSQL has capacity to spare.

omnihedron:
- Dispatches work across all CPU cores via [Tokio](https://tokio.rs/)
- Has no garbage collector pauses or JIT deoptimisations
- Maintains stable throughput at tens of thousands of concurrent connections
- Produces **2–5x lower p99 tail latency** under load

---

## Benchmarks

Measured against a real indexer database (a SubQuery testnet: 47 tables, 9 enum types). "PostGraphile" in these tables is PostGraphile 4 on Node.js as `@subql/query` runs it. Both services connect to the same PostgreSQL instance. 10,000 requests per test, complex GraphQL queries (not just metadata).

### Throughput (req/sec) — 10,000 requests, complex queries

| Concurrency | Query | omnihedron | PostGraphile | Speedup |
|---|---|---|---|---|
| 100 | Filtered connection (20 rows) | 2,610 | 411 | 6.4x |
| 100 | Nested relations | 5,807 | 656 | 8.8x |
| 100 | Complex filter + distinct | 3,374 | 290 | 11.6x |
| 100 | 100 rows + edges | 2,125 | 277 | 7.7x |
| 100 | Aggregates (sum+min only) | 4,302 | 751 | 5.7x |
| 100 | Full aggregates + groupBy | 575 | 537 | ~same |
| 500 | Filtered connection | 2,739 | 455 | 6.0x |
| 500 | Nested relations | 6,104 | 735 | 8.3x |
| 1,000 | Complex filter | 2,469 | 331 | 7.5x |
| 5,000 | Filtered connection | 2,784 | 416 | 6.7x |
| 5,000 | Nested relations | 6,333 | 727 (timing out) | 8.7x |
| 10,000 | Filtered connection | 2,776 | dead | ∞ |
| 10,000 | Nested relations | 5,945 | dead | ∞ |

### p99 Tail Latency

| Concurrency | Query | omnihedron p99 | PostGraphile p99 |
|---|---|---|---|
| 100 | Filtered connection | 101ms | 1,961ms |
| 100 | Nested relations | 94ms | 1,031ms |
| 500 | Complex filter | 287ms | 5,872ms |
| 1,000 | 100 rows | 486ms | 12,647ms |
| 5,000 | Filtered connection | 1,830ms | 30,000ms (timeout) |

**Key observations:**

- **omnihedron is 6-12x faster** on query-heavy workloads (filters, relations, large results)
- **Selective aggregates** — only computes requested aggregates in SQL, making simple aggregates 13x faster than PostGraphile
- **PostGraphile collapses at ~5,000 concurrent connections** (Node.js event loop saturation)
- **omnihedron maintains stable throughput** up to 10,000+ concurrent connections
- **omnihedron p99 stays under 2s** at 5,000 concurrency; PostGraphile hits the 30s timeout

> Benchmarks run on a 128-core machine. Both services used a pool of 10 PostgreSQL connections (default). Run `cargo build --release --bin bench && ./target/release/bench --help` to reproduce.

---

## Memory

Measured on the same machine using `/proc/{pid}/status` (RSS = resident physical RAM).

### Idle (after startup, no traffic)

| Service | RSS |
|---|---|
| omnihedron (8 worker threads) | **21 MB** |
| PostGraphile (Node.js) | 167 MB |

### Peak under load (concurrency=500, 3,000 requests)

| Service | Peak RSS | Growth from idle |
|---|---|---|
| omnihedron (8 worker threads) | **47 MB** | +26 MB |
| PostGraphile (Node.js) | 408 MB | +241 MB (2.4x) |

**omnihedron uses ~8.7x less memory under load.**

The memory of the Node.js process grows significantly under load due to V8 heap expansion — the GC allows the heap to balloon as live objects accumulate. omnihedron's memory grows only by the working set of in-flight requests (async task state + query buffers) and stays flat once the pool of worker stacks is warm.

### About thread count and memory

Tokio defaults to one worker thread per CPU core. On a machine with many cores, this inflates RSS from thread stacks (each worker thread has its own stack, of up to 8 MiB, and uses more of it as it runs deep call chains). This is controlled with the `TOKIO_WORKER_THREADS` environment variable:

| Thread count | Idle RSS | Peak RSS (c=500) |
|---|---|---|
| 8 threads | 21 MB | 47 MB |
| 128 threads (128-core machine) | 678 MB | 680 MB |

For a PostgreSQL-bound service with a pool of 10 connections, 8–16 worker threads is optimal regardless of core count. Set `TOKIO_WORKER_THREADS=<n>` to match your deployment.

---

## Compatibility with PostGraphile

omnihedron answers like PostGraphile: the same schema, the same rows in the same order, the same cursors, the same errors.

This is checked on every CI run, against PostGraphile itself. The reference is the `@subql/query` service, which is PostGraphile 4 with the plugins listed [below](#key-design-points). The `tests/parity_*.rs` tests send the same request to both live services and require the same answer. `tests/parity_schema.rs` introspects both and compares every type, field, argument, default value and enum value. An intended difference must be listed there with its reason.

For every table in the PostgreSQL schema, the service generates:

```graphql
type Query {
  # Connection query (list + pagination + filtering)
  {entities}(
    first: Int, last: Int, offset: Int,
    before: Cursor, after: Cursor,
    blockHeight: String = "9223372036854775807",   # historical tables only
    orderBy: [{Entities}OrderBy!],
    orderByNull: NullOrder,
    filter: {Entity}Filter,
    distinct: [{table}_distinct_enum] = null
  ): {Entities}Connection

  # Single record by primary key
  {entity}(id: String!): {Entity}

  # Single record by nodeId
  {entity}ByNodeId(nodeId: ID!): {Entity}
}
```

With full connection/pagination types (`{Entities}Connection`, `{Entities}Edge`, `PageInfo`), filter input types (per-column operators: `equalTo`, `in`, `like`, `isNull`, logical `and`/`or`/`not`, relation filters), ordering, aggregates, full-text search and subscriptions — matching PostGraphile's naming conventions exactly.

The [API reference](docs/content/docs/api-reference.mdx) has an example of every kind of query.

---

## Architecture

```
PostgreSQL introspection (pg_catalog)
         │
         ▼
   Schema builder  ──→  async-graphql dynamic schema
         │
         ▼
   axum HTTP server  (Tokio, all CPU cores)
    ├── POST /          (queries + batches)
    ├── GET  /?query=   (queries)
    ├── WS   / and /ws  (subscriptions)
    ├── GET  /health
    └── GET  /metrics
         │
         ▼
   Hot reload listener  (LISTEN/NOTIFY on schema channel)
```

### Stack

| Concern | Crate |
|---|---|
| HTTP server | `axum` + `tower` |
| GraphQL engine | `async-graphql` (dynamic schema module) |
| PostgreSQL driver | `tokio-postgres` |
| Connection pooling | `deadpool-postgres` |
| Async runtime | `tokio` |
| Serialisation | `serde` + `serde_json` |
| Logging | `tracing` + `tracing-subscriber` |

### Key design points

**Dynamic schema** — `async-graphql`'s `dynamic` module builds the entire GraphQL schema at runtime from PostgreSQL introspection. No code generation, no compile-time schema.

**Ports of PostGraphile and its plugins** — each part of the API is a port of the code that defines it in PostGraphile: its connection and cursor SQL, its smart tags, `postgraphile-plugin-connection-filter`, `@graphile/pg-aggregates` and the simplify inflector. The parts that indexers add are ports too: the history, `_metadata` and full-text search plugins of `@subql/query`, and the request pipeline of Apollo Server that it serves through.

**Schema hot reload** — a dedicated PostgreSQL connection `LISTEN`s on the channel the indexer announces schema changes on. When a `schema_updated` notification arrives, introspection reruns and the schema is atomically swapped behind an `Arc<RwLock<Schema>>`. In-flight requests are unaffected.

**SQL safety** — all user-supplied values use parameterized `$N` placeholders. Column and table names come from introspection and are never interpolated from user input.

**Name inflection** — a port of the `pluralize` package, lodash `camelCase` and PostGraphile's inflectors: leading underscores are preserved, single-letter runs become acronyms (`cumulative_volume_u_s_ds` → `CumulativeVolumeUSD`), irregular plurals are handled (`metadata` → `Metadatum`, `people` → `Person`).

---

## Getting Started

### Prerequisites

- Rust: the toolchain pinned in `rust-toolchain.toml`
- PostgreSQL 14+
- A PostgreSQL database written by an indexer (Omniplex or SubQuery)

### Build

```bash
cargo build --release
```

### Run

```bash
./target/release/omnihedron \
  --name <schema_name> \
  --port 3000
```

Database connection via environment variables:

```bash
DB_HOST=localhost
DB_PORT=5432
DB_USER=postgres
DB_PASS=postgres
DB_DATABASE=indexer
```

GraphQL is then served on `http://localhost:3000/`:

```bash
curl -X POST http://localhost:3000/ \
  -H "Content-Type: application/json" \
  -d '{"query": "{ _metadata { lastProcessedHeight } }"}'
```

### Docker

The image is published as `polytopelabs/omnihedron`. Each release has two tags: its version and `latest`.

```bash
docker run --rm -p 3000:3000 \
  -e DB_HOST=<postgres_host> -e DB_USER=postgres -e DB_PASS=postgres -e DB_DATABASE=indexer \
  polytopelabs/omnihedron:latest --name <schema_name> --port 3000
```

For development, helper scripts in `scripts/` manage a local stack: PostgreSQL with the test fixtures, and omnihedron next to PostGraphile (the `@subql/query` service) for comparison.

```bash
# First-time setup: start PostgreSQL (port 5433) and load the fixtures
bash scripts/setup_db.sh

# Build the Rust binary + Docker image and start the services
bash scripts/start_services.sh

# Stop query services (leave PostgreSQL running)
bash scripts/stop_services.sh

# Stop everything including PostgreSQL
bash scripts/stop_services.sh --with-db
```

The fixtures create three schemas. Each is served by one omnihedron and one PostGraphile service:

| Schema | omnihedron | PostGraphile |
|---|---|---|
| `app` | `http://localhost:3000` | `http://localhost:3001` |
| `edge` | `http://localhost:3002` | `http://localhost:3003` |
| `omniplex` | `http://localhost:3006` | `http://localhost:3005` |

#### Health check

The image ships a built-in `HEALTHCHECK` that runs `omnihedron healthcheck`, which GETs
`/health` and exits `0` on a 2xx response, `1` otherwise. The image contains only
`ca-certificates` and `libssl3` — there is no `curl` or `wget`, and none is needed.

Recommended compose configuration:

```yaml
healthcheck:
  test: ["CMD", "omnihedron", "healthcheck"]
  interval: 10s
  timeout: 5s
  retries: 3
  start_period: 30s
```

An explicit compose `healthcheck` overrides the image's, so replace any existing `curl`
check with `["CMD", "omnihedron", "healthcheck"]`.

| Flag | Env var | Default | Description |
|---|---|---|---|
| `--url` | `OMNIHEDRON_HEALTHCHECK_URL` | `http://127.0.0.1:<port>/health` | Full URL to probe (overrides `--port`) |
| `--port` / `-p` | `PORT`, `SUBQL_QUERY_PORT`, `OMNIHEDRON_PORT` | `3000` | Port the local server listens on, chosen the way the server chooses it |
| `--timeout` | `OMNIHEDRON_HEALTHCHECK_TIMEOUT` | `3` | Request timeout in seconds |

The check inherits the container's environment but not its `command:` arguments. It reads
the port from the same variables as the server, in the same order, so a port set through
`PORT`, `SUBQL_QUERY_PORT` or `OMNIHEDRON_PORT` needs nothing more. If the port is set only
via `--port` in `command:`, pass the same `--port` in the healthcheck test.

Exit codes: `0` when `/health` returns 2xx; `1` when the probe fails (non-2xx, including
`503` when the database is down or the server is shutting down, timeout, connection error);
`2` on invalid arguments. Docker treats any non-zero exit as unhealthy.

---

## Configuration

The command line is the one of `@subql/query`, the PostGraphile service omnihedron first replaced, in every spelling yargs accepts (`--no-flag`, `--flag=false`, `--queryLimit`). An unknown flag is ignored, with a warning in the log.

Each flag can be set on the command line, by `SUBQL_QUERY_<FLAG>` as in `@subql/query`, or by `OMNIHEDRON_<FLAG>`. The first one found wins, in that order.

| Flag | Env var | Default | Description |
|---|---|---|---|
| `--name` / `-n` | `OMNIHEDRON_NAME` | required | Project name: the PostgreSQL schema, or a name in `public.subqueries` |
| `--port` / `-p` | `OMNIHEDRON_PORT` | first free port from 3000 to 3010 | HTTP port |
| `--playground` | `OMNIHEDRON_PLAYGROUND` | off | Enable GraphiQL UI |
| `--subscription` | `OMNIHEDRON_SUBSCRIPTION` | off | Enable WebSocket subscriptions |
| `--aggregate` | `OMNIHEDRON_AGGREGATE` | on | Enable the aggregate functions |
| `--unsafe` | `OMNIHEDRON_UNSAFE` | off | Remove the default page size. Alias: `--unsafe-mode`. |
| `--query-limit` | `OMNIHEDRON_QUERY_LIMIT` | `100` | Largest page a connection returns |
| `--query-batch-limit` | `OMNIHEDRON_QUERY_BATCH_LIMIT` | `50` | Max queries per batch |
| `--query-depth-limit` | `OMNIHEDRON_QUERY_DEPTH_LIMIT` | unlimited | Max field nesting depth |
| `--query-alias-limit` | `OMNIHEDRON_QUERY_ALIAS_LIMIT` | unlimited | Max field aliases |
| `--query-complexity` | `OMNIHEDRON_QUERY_COMPLEXITY` | unlimited | Max query complexity score |
| `--query-timeout` | `OMNIHEDRON_QUERY_TIMEOUT` | `10000` | Statement timeout (ms); a request has three times this |
| `--max-connection` | `OMNIHEDRON_MAX_CONNECTION` | `10` | PostgreSQL pool size |
| `--indexer` | `OMNIHEDRON_INDEXER` | none | Indexer API URL for metadata fallback |
| `--dictionary-optimisation` | `OMNIHEDRON_DICTIONARY_OPTIMISATION` | off | Treat any `orderBy` as unique |
| `--query-explain` | `OMNIHEDRON_QUERY_EXPLAIN` | off | Log every GraphQL query and SQL statement |
| `--disable-hot-schema` | `OMNIHEDRON_DISABLE_HOT_SCHEMA` | off | Disable schema hot reload |
| `--sl-keep-alive-interval` | `OMNIHEDRON_SL_KEEP_ALIVE_INTERVAL` | `180000` | Schema listener keep-alive (ms) |
| `--metrics` | `OMNIHEDRON_METRICS` | on | Serve Prometheus metrics at `/metrics` |
| `--shutdown-timeout` | `OMNIHEDRON_SHUTDOWN_TIMEOUT` | `30` | Seconds to wait for running requests on shutdown |
| `--no-historical` | `OMNIHEDRON_NO_HISTORICAL` | off | Skip the `_block_range` condition |
| `--log-level` | `OMNIHEDRON_LOG_LEVEL` | `info` | `fatal\|error\|warn\|info\|debug\|trace\|silent` |
| `--output-fmt` | `OMNIHEDRON_OUTPUT_FMT` | `colored` | `json\|colored` |
| `--log-path` / `--log-rotate` | `OMNIHEDRON_LOG_PATH` / `OMNIHEDRON_LOG_ROTATE` | none / off | Log to a file instead of stdout, with rotation |
| `--pg-ca` / `--pg-key` / `--pg-cert` | `OMNIHEDRON_PG_CA` / `_KEY` / `_CERT` | none | PostgreSQL TLS certificates |

The plain variables `@subql/query` reads work too:

| Variable | Effect |
|---|---|
| `PORT` | The port to listen on. It wins over `--port`. |
| `NAME` | Replaces the value of `--name` |
| `PLAYGROUND` | Turns the playground on. An empty value, `false`, `0`, `no` or `off` leaves it off. |
| `NODE_ENV` | `production` turns introspection off |

Database variables: `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASS`, `DB_DATABASE`, and `DB_HOST_READ` for a read replica. Without `DB_DATABASE` the database name is the user name.

See [Configuration](docs/content/docs/configuration.mdx) for details.

---

## Testing

```bash
# Unit tests only
cargo test --bin omnihedron

# Everything: sets up the database, starts the services, runs the tests, stops the services
bash scripts/run_integration_tests.sh

# Or step by step
bash scripts/setup_db.sh        # PostgreSQL on :5433, fixtures loaded by tests/fixtures/load.sh
bash scripts/start_services.sh  # app: omnihedron :3000 / PostGraphile :3001, edge: :3002 / :3003, omniplex: :3006 / :3005
cargo test
```

The integration tests send the same request to omnihedron and to PostGraphile (the `@subql/query` service) and require the same answer. They skip when the services are not reachable, unless `CI` or `REQUIRE_SERVICES` is set.

Three schemas are served, each by one omnihedron and one PostGraphile service:

| Schema | Fixtures | What it is |
|---|---|---|
| `app` | `tests/fixtures/test_db.sql`, `type_coverage.sql` | A dump of a real multi-chain SubQuery database, with timestamp history |
| `edge` | `tests/fixtures/edge*.sql` | Single-chain layout with block-height history and edge-case rows |
| `omniplex` | `tests/fixtures/omniplex.sql` | The layout production runs on: Omniplex's tables with real rows, and the queries the client applications send |

The tests:

- `tests/parity_schema.rs` — the whole introspected schema of both services. An intended difference must be listed in its `ACCEPTED` table with a reason.
- `tests/parity_naming.rs`, `parity_values.rs`, `parity_connection.rs`, `parity_filters.rs`, `parity_aggregates.rs`, `parity_http.rs` — one file per area. `data` must be identical, including row order and cursors.
- `tests/parity_omniplex.rs` — every query the client applications send, on the Omniplex layout, and what that layout has that a SubQuery database does not.
- `tests/test_*.rs` — older tests of single features against the schema `app`.

The URLs come from `RUST_SERVICE_URL`, `TS_SERVICE_URL`, `RUST_EDGE_URL`, `TS_EDGE_URL`, `RUST_OMNIPLEX_URL` and `TS_OMNIPLEX_URL`. See [Testing](docs/content/docs/testing.mdx).

### Running benchmarks

```bash
cargo build --release --bin bench

# Single service
./target/release/bench --url http://localhost:3000 --concurrency 100 --requests 1000

# Compare both (requires the services from scripts/start_services.sh)
bash scripts/bench_compare.sh
```
