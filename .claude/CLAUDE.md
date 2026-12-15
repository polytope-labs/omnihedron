# omnihedron — Claude Context

## What this project is

**omnihedron** is a high-performance Rust rewrite of `@subql/query` (the GraphQL query service for SubQuery Network indexers). The TypeScript original uses PostGraphile to auto-generate a full GraphQL API from a live PostgreSQL schema at runtime. This port replicates that behaviour entirely in Rust, producing an identical external API while handling high concurrent load across all CPU cores.

It is a drop-in replacement. It takes the same command line and environment, builds the same schema, and gives the same answer to the same request. That is the invariant every change must keep.

GitHub: https://github.com/polytope-labs/omnihedron
Docker Hub: `polytopelabs/omnihedron`

---

## Stack

| Concern | Crate |
|---|---|
| HTTP server | `axum` |
| GraphQL engine | `async-graphql` (dynamic schema module) |
| PostgreSQL driver | `tokio-postgres` |
| Connection pooling | `deadpool-postgres` |
| CLI | `clap` |
| Logging | `tracing` + `tracing-subscriber` |
| Serialisation | `serde` + `serde_json` |

---

## Key architectural facts

- **Dynamic schema** — `async-graphql`'s `dynamic` module builds the entire GraphQL schema at runtime from PostgreSQL introspection. No code generation, no compile-time schema.
- **Every part is a port** — each area of the API is a port of the code the TypeScript service runs for it: PostGraphile's connection and cursor SQL, `postgraphile-plugin-connection-filter`, `@graphile/pg-aggregates`, the simplify inflector, SubQuery's own plugins, Apollo Server 3's request pipeline, yargs. When behaviour is unclear, read the TypeScript source and copy what it does.
- **One definition per rule** — names come from `schema/inflector.rs`. `orderBy` values come from `schema/ordering.rs`. Filter operators come from `sql/filter/operators.rs`. Aggregates come from `sql/aggregates.rs`. Both the schema and the SQL are built from these, so they cannot disagree. A name is never parsed back into SQL.
- **PostgreSQL renders values** — the `SELECT` list (`sql/values.rs`) asks PostgreSQL for the form the client receives (`::text`, `to_json`, `json_agg`), as PostGraphile does. Do not format values in Rust.
- **Schema hot reload** — a dedicated PostgreSQL connection `LISTEN`s on the SubQuery schema channel. When a `schema_updated` notification arrives, introspection reruns and the schema is atomically swapped behind an `Arc<RwLock<Schema>>`. In-flight requests are unaffected.
- **SQL safety** — all user-supplied values use parameterised `$N` placeholders. Column and table names come from introspection and are never interpolated from user input.

---

## The parity rule

Any change to what a client can see must be proved against the TypeScript service with a `tests/parity_*.rs` test: send the same request to both services and require the same answer. An intended difference must be added to `ACCEPTED` in `tests/parity_schema.rs` with its reason.

---

## How a request flows

1. `server.rs` — every path is GraphQL (`POST`, `GET ?query=`, WebSocket on `/` and `/ws`), except `GET /health` and `GET /metrics`.
2. `pipeline/request.rs` — parses the body or query string as Express's body parsers do (100 kB limit, form-encoded and compressed bodies).
3. `pipeline/apollo.rs` — Apollo's `runHttpQuery`: methods, batches, persisted queries, the status and envelope of each outcome, the `query-complexity` and `cache-control` headers.
4. `validation/guard.rs` — hard bounds on nesting and fragment expansion, before anything recursive sees the document.
5. `pipeline/ext.rs` — an engine extension. After validation it applies the limits (complexity, depth, aliases), then the errors graphql-js finds at execution. It gives every resolver error its `path`, and turns the error of a nullable field into `null`.
6. `resolvers/*` — run SQL through one pooled connection per request (`db::RequestClient`).
7. `pipeline/shape.rs` — orders `data` like the query, and moves an error PostGraphile would have found while planning a root field up to that root field.

A request that never ran answers HTTP 400 without `data`. A request with a failed field answers HTTP 200 with `data` and `errors`.

---

## What is implemented

### Schema

- PostgreSQL introspection from `pg_catalog` (tables, views, columns, primary keys, unique constraints, unique indexes, foreign keys, enums, search functions, smart tags). It works for a role that can only `SELECT`.
- Per table: object type, `nodeId`, connection and edge types, filter input, `orderBy` / `distinct` / `groupBy` enums, aggregate types.
- Root fields per table: `{entities}` connection (nullable), one lookup per primary key and unique constraint with the real key columns as arguments, `{entity}ByNodeId`.
- `node(nodeId:)`, `query`, `nodeId` on `Query` (the root is a `Node`).
- Forward relations, backward relations (connection), one-to-one backward relations (single record plus a deprecated connection), many-to-many relations through a junction table.
- `_metadata(chainId)` and `_metadatas`: ports of `GetMetadataPlugin`.
- Full-text search fields: a connection whose rows come from the search function. The `search` argument is parsed by a port of `pg-tsquery` (`sql/search.rs`).
- Subscriptions (`--subscription`): one field per table, payload `{Entity}Payload { id mutation_type _entity }`.
- Enum types with their filter types. Hash-named enum types go through `pg_enum_type_to_gql_name` (`869e90c211` → `_869E90C211`).

### Connections

`resolvers/connection.rs` is the one engine behind root, nested, many-to-many and search connections. `sql/builder.rs` writes its statements.

- Arguments: `first`, `last`, `offset`, `before`, `after`, the historical argument, `orderBy`, `orderByNull`, `filter`, `distinct`.
- Rules (`sql/pagination.rs`, a port of `PgConnectionArgFirstLastBeforeAfter.ts`): `0` and `""` mean "not given"; negative values reach PostgreSQL and fail there; `first` with `last`, and `last` with `offset`, are errors.
- Page size: without `first`/`last` the page is `--query-limit`, unless `--unsafe`. An explicit `first`/`last` is clamped to `--query-limit` in both modes.
- Default order: the primary key (`_id` on a historical table). The primary key is appended to any order that is not unique.
- Statements run only for what is selected: rows, `COUNT(*)`, and an `EXISTS` for each page-info flag. `totalCount` and the aggregates ignore cursors, pagination and `distinct`.
- Only the columns behind the selected fields are read (`select_list` in `resolvers/connection.rs`), plus key columns.

### Filters

`sql/filter.rs` compiles the `filter` argument. `sql/filter/operators.rs` is the operator table: per column type, which operators exist, their SQL, and how the operand is typed. `schema/filters.rs` registers the input types from the same table.

- `FilterContext` holds the filter metadata of every table, keyed by table name. `build_filter_sql` switches to the related table's entry when it descends into a relation, so relation filters work at any depth.
- `build_filter_sql_at` takes the request's historical value, so related rows are read at the same height.
- `null` and `{}` inside a filter are errors. An operator the builder does not know is an error, never a dropped condition.
- `includes` / `startsWith` / `endsWith` escape `%` and `_`.

### Aggregates

`sql/aggregates.rs` holds the aggregate specs as data. `schema/aggregates.rs` registers the types from them and `resolvers/aggregates.rs` builds SQL from them. Only the selected aggregates are computed. `aggregates { count }` is omnihedron-only.

### Historical tables

- A table with `_block_range` is historical. `--no-historical` turns that off.
- The argument is `timestamp` when the default metadata table has `historicalStateEnabled = "timestamp"`, else `blockHeight` (`resolvers::metadata::historical_arg_name`, the single definition; startup and hot reload both call it). On timestamp projects `blockHeight` is accepted too.
- The value goes to PostgreSQL as `$n::bigint` untouched (`sql/height.rs`). The default is `9223372036854775807`.
- An entity remembers the height it was read at (`_block_height` on the row), and the relations below it read at the same height.
- `_id` and `_block_range` are independent, and every query that names either one first checks that the table has it. Omniplex, which replaces SubQuery in hyperbridge, writes the same app schema with neither column and declares its relations as `@foreignKey` table comments.

### Relations

- A foreign key is one-to-one when a single-column unique index covers it: a primary key, a `UNIQUE` constraint, or a bare `CREATE UNIQUE INDEX`. Partial and expression indexes do not count. The relation *filter* looks at constraints only, as the filter plugin does.
- What a field reads under every parent row of a page is batched by a `DataLoader` (`resolvers/dataloader.rs`): the rows, count and page-info flags of a nested connection, its aggregates, the junction rows of a many-to-many edge, one-to-one relations and forward relations. A resolver describes the statement for one parent, which reads the values of its parent as `__parent.vN`; the loader runs the statements asked for together as one, with a lateral join over an array of the parents. A statement for n parents counts against `MAX_STATEMENTS` (`RequestClient::query_charged`) by what it reads (`dataloader::Reads`): n for a page of rows each, one for each 1,000 parents for one row each. And the request's client is cancelled when the request is dropped, so the loader's task stops with it.
- Composite foreign keys are skipped with a warning.

### Operations

- Hot reload (`hot_reload/listener.rs`): the listener sends its keep-alive on the LISTEN connection itself (it is that session `idle_session_timeout` would close), in the same loop that receives notifications. It rebuilds the schema after every reconnect, because notifications sent while disconnected are lost.
- Channel names are SubQuery's `hashName`: a 64-bit BLAKE2b hash with `0x` (`db/hash.rs`). The metadata table names use the same hash.
- Subscriptions share one LISTEN connection (`db/notifier.rs`).
- `/health` compares the table count the live schema was built from with `count_tables`, which shares `list_tables` (and so the internal-table filter) with `introspect_schema`.
- Query timeout: PostgreSQL `statement_timeout`, set on every pool connection (`src/db/pool.rs`).
- `DB_HOST_READ` is used for queries only when subscriptions are off.
- `--query-explain` logs each GraphQL query and each SQL statement at info level. It does not run `EXPLAIN`.
- Prometheus metrics (`metrics.rs`), a three-tier prepared statement cache (`db/stmt_cache.rs`), graceful shutdown with `--shutdown-timeout`.

### Things to know about async-graphql 7.x

- Children of the current field: `ctx.field().selection_set()`. Presence of a child: `ctx.look_ahead().field("nodes").exists()`. `.selection_fields()` returns the matched node itself, not its children.
- A dynamic schema does not coerce a single enum value into a list for the resolver, so `enum_names` in `resolvers/connection.rs` accepts both a list and a bare value.
- A list of enums or objects cannot hold a `null` item: `resolve_list` passes the item to the type's resolver. This is why a NULL element inside an array of enums, intervals, points or ranges cannot be returned as `null`.
- A resolver error has no `path` and drops the key from `data`. `sql::values::null_on_error` and the pipeline extension restore both.
- `TextParam` in `sql/values.rs` sends every parameter in text format and accepts any server type. PostgreSQL then converts it to the type of the column, which avoids OID mismatch errors.

---

## Project structure

```
src/
  main.rs                  # Entry point, port selection, logging setup, server startup
  config.rs                # Config struct (clap), healthcheck subcommand, DbConfig
  yargs.rs                 # Rewrites the command line the way yargs reads it; SUBQL_QUERY_* env
  server.rs                # axum router, /health, /metrics, WebSocket upgrade
  healthcheck.rs           # `omnihedron healthcheck`
  logging.rs               # Log file with rotation (--log-path, --log-rotate)
  metrics.rs               # Prometheus metrics
  db/
    pool.rs                # Pool setup, TLS, statement_timeout
    schema_discovery.rs    # --name → PostgreSQL schema
    hash.rs                # SubQuery's hashName / blake2AsHex: channel and metadata table names
    notifier.rs            # One LISTEN connection for all subscribers
    stmt_cache.rs          # Prepared statement cache
  introspection/
    model.rs               # TableInfo, ColumnInfo, ForeignKey, smart tags, row lookups
    queries.rs             # pg_catalog queries
    types.rs               # PG type → GraphQL type mapping
  pipeline/
    request.rs             # Body and query-string parsing, as Express does it
    apollo.rs              # Apollo's runHttpQuery: status, envelope, batches, persisted queries
    ext.rs                 # Engine extension: limits, error paths, nullable-field errors
    shape.rs               # Field order and root-field errors, as graphql-js produces them
  validation/
    guard.rs               # Hard bounds on nesting and fragment expansion
    complexity.rs          # --query-complexity (port of QueryComplexityPlugin)
    depth.rs               # --query-depth-limit (port of QueryDepthLimitPlugin)
    aliases.rs             # --query-alias-limit (port of QueryAliasLimitPlugin)
    literals.rs            # Int literals outside 32 bits
    variables.rs           # Port of graphql-js getVariableValues
  schema/
    builder.rs             # Core: introspection → async-graphql dynamic schema
    inflector.rs           # Every GraphQL name (ports of pluralize, lodash, graphile inflectors)
    inflector/tests.rs     # Compares the inflector with names from the real libraries
    ordering.rs            # The values of the orderBy and distinct enums, with their SQL
    filters.rs             # Filter input type registration
    aggregates.rs          # Aggregate type registration
    cursor.rs              # Cursor and nodeId encode/decode
    metadata.rs            # _Metadata / _Metadatas types
    subscriptions.rs       # Subscription fields and payload types
    value_types.rs         # reg* scalars and range objects
  resolvers/
    connection.rs          # The connection engine (root, nested, many-to-many, search)
    single.rs              # Lookup by key, by nodeId, node()
    relations.rs           # Forward, backward and many-to-many relations
    dataloader.rs          # Batches the statements every parent row of a page asks
    aggregates.rs          # aggregates and groupedAggregates
    metadata.rs            # _metadata, _metadatas, historical argument name
    search.rs              # Full-text search fields
  sql/
    builder.rs             # The statements of a connection: rows, count, page-info flags
    ordering.rs            # ORDER BY terms and cursor prefix
    pagination.rs          # first/last/offset/after/before rules, cursor conditions
    filter.rs              # filter argument → WHERE
    filter/operators.rs    # The operator table, per column type
    aggregates.rs          # The aggregate specs, groupBy values, having
    height.rs              # The historical value of a request
    search.rs              # Port of pg-tsquery
    values.rs              # SELECT lists, row decoding, query parameters
  hot_reload/              # LISTEN/NOTIFY schema reload with atomic schema swap
  bin/bench.rs             # Load generator
docker/
  Dockerfile               # Copies pre-built binary; build on host first
  Dockerfile.ci            # Multi-stage build; the published image is built from it
  docker-compose.yml       # Dev stack: postgres, fixture loader, both pairs of services
  docker-compose.ci.yml    # CI stack: postgres, fixture loader, the two TypeScript services
scripts/
  setup_db.sh              # Start postgres + load fixtures (tests/fixtures/load.sh), write .env.test
  start_services.sh        # Build binary + image, start both pairs of services
  stop_services.sh         # Stop services (--with-db to also stop postgres)
  run_integration_tests.sh # setup, start, cargo test --tests, stop
  create_fixture.sh        # Regenerate tests/fixtures/test_db.sql from a live DB
  bench_compare.sh         # Throughput benchmarks vs TypeScript
tests/
  common/mod.rs            # Service URLs, TestClient, assert_same (strict), compare_responses (loose)
  parity_schema.rs         # Whole introspected schema of both services; ACCEPTED table
  parity_naming.rs         # Names, lookups, node ids
  parity_values.rs         # Scalar rendering, column types, _metadata
  parity_connection.rs     # Ordering, cursors, page info, distinct, nested, many-to-many, search
  parity_filters.rs        # Filter operators and relation filters
  parity_aggregates.rs     # aggregates, groupedAggregates, having
  parity_http.rs           # Status codes, headers, body formats, batches, hostile documents
  test_*.rs                # Older feature tests against the schema `app`
  fixtures/
    load.sh                # Loads every fixture; used by CI, the dev compose file and setup_db.sh
    test_db.sql            # Schema `app`: dump of a real multi-chain database + hand-written test_* tables
    type_coverage.sql      # Schema `app`: one table with a column of every PostgreSQL type
    edge.sql, edge_*.sql   # Schema `edge`: single-chain layout, edge-case rows, one file per parity area
    omniplex.sql           # Schema `omniplex`: the layout production runs on (Omniplex's tables, real rows)
    omniplex_client_queries.json  # Every query the client applications send, with the shapes of each call site
    inflection_*.tsv       # Names generated by the real libraries (inflection_generate.js)
    cli_ts_cases.json      # What yargs makes of each command line in the TypeScript service
```

---

## Configuration

The command line is read as yargs reads it in the TypeScript service (`src/yargs.rs`): `--no-flag`, `--flag=false`, camelCase spellings, unknown options ignored, a boolean true only for the exact value `true`.

Each flag can come from the command line, then `SUBQL_QUERY_<FLAG>`, then `OMNIHEDRON_<FLAG>`.

| Flag | Env var | Default | Description |
|---|---|---|---|
| `--name` / `-n` | `OMNIHEDRON_NAME` | required | Project name: PostgreSQL schema, or a name in `public.subqueries` |
| `--port` / `-p` | `OMNIHEDRON_PORT` | first free port 3000–3010 | HTTP port |
| `--playground` | `OMNIHEDRON_PLAYGROUND` | off | Enable GraphiQL UI |
| `--subscription` | `OMNIHEDRON_SUBSCRIPTION` | off | Enable WebSocket subscriptions |
| `--aggregate` | `OMNIHEDRON_AGGREGATE` | on | Enable the aggregate functions |
| `--unsafe` (alias `--unsafe-mode`) | `OMNIHEDRON_UNSAFE` | off | Remove the default page size |
| `--query-limit` | `OMNIHEDRON_QUERY_LIMIT` | 100 | Largest page a connection returns |
| `--query-batch-limit` | `OMNIHEDRON_QUERY_BATCH_LIMIT` | — | Max operations per batch |
| `--query-depth-limit` | `OMNIHEDRON_QUERY_DEPTH_LIMIT` | — | Max field nesting depth |
| `--query-alias-limit` | `OMNIHEDRON_QUERY_ALIAS_LIMIT` | — | Max aliased fields |
| `--query-complexity` | `OMNIHEDRON_QUERY_COMPLEXITY` | — | Max complexity score |
| `--query-timeout` | `OMNIHEDRON_QUERY_TIMEOUT` | 10000 | Statement timeout ms |
| `--max-connection` | `OMNIHEDRON_MAX_CONNECTION` | 10 | PostgreSQL pool size |
| `--indexer` | `OMNIHEDRON_INDEXER` | — | Indexer URL for metadata fallback |
| `--dictionary-optimisation` | `OMNIHEDRON_DICTIONARY_OPTIMISATION` | off | Treat any `orderBy` as unique |
| `--no-historical` | `OMNIHEDRON_NO_HISTORICAL` | off | Skip `_block_range` filtering |
| `--query-explain` | `OMNIHEDRON_QUERY_EXPLAIN` | off | Log GraphQL queries and SQL statements |
| `--metrics` | `OMNIHEDRON_METRICS` | on | Prometheus `/metrics` |
| `--shutdown-timeout` | `OMNIHEDRON_SHUTDOWN_TIMEOUT` | 30 | Graceful shutdown timeout, seconds |
| `--disable-hot-schema` | `OMNIHEDRON_DISABLE_HOT_SCHEMA` | off | Disable schema hot reload |
| `--sl-keep-alive-interval` | `OMNIHEDRON_SL_KEEP_ALIVE_INTERVAL` | 180000 | Schema listener keep-alive ms |
| `--pg-ca` / `--pg-key` / `--pg-cert` | `OMNIHEDRON_PG_CA` / `_KEY` / `_CERT` | — | PostgreSQL TLS files |
| `--log-level` | `OMNIHEDRON_LOG_LEVEL` | info | fatal\|error\|warn\|info\|debug\|trace\|silent |
| `--output-fmt` | `OMNIHEDRON_OUTPUT_FMT` | colored | json\|colored |
| `--log-path` | `OMNIHEDRON_LOG_PATH` | — | Log to this file instead of stdout |
| `--log-rotate` | `OMNIHEDRON_LOG_ROTATE` | off | Rotate the log file |

Plain variables, read as the TypeScript service reads them: `PORT` (wins over `--port`), `NAME` (replaces `--name`), `PLAYGROUND` (turns the playground on, unless empty, `false`, `0`, `no` or `off`), `NODE_ENV=production` (introspection off).

Database env vars: `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASS`, `DB_DATABASE`, `DB_HOST_READ`. Each falls back to libpq's `PG*` variable. The default database name is the user name.

`--unsafe` does not disable the depth, alias, complexity and batch limits. It only removes the default page size.

Memory tip: set `TOKIO_WORKER_THREADS=8` on many-core machines — Tokio defaults to one thread per CPU core, and each worker thread has its own stack (up to 8 MiB, `WORKER_STACK` in `main.rs`). For a PostgreSQL-bound service with a pool of 10 connections, 8–16 threads is optimal.

---

## PostgreSQL type → GraphQL type mapping

`src/introspection/types.rs`, a port of PostGraphile's `PgTypesPlugin`.

| PostgreSQL type | GraphQL type |
|---|---|
| `text`, `varchar`, `char`, `name`, `citext` | `String` |
| `int2`, `int4` | `Int` |
| `int8` | `BigInt` (serialised as JSON **string** to preserve precision) |
| `numeric` | `BigFloat` (serialised as JSON **string**) |
| `float4`, `float8`, `money` | `Float` |
| `bool` | `Boolean` |
| `timestamp`, `timestamptz` | `Datetime` |
| `date` | `Date` |
| `time`, `timetz` | `Time` |
| `interval` | `Interval` (object) |
| `json`, `jsonb` | `JSON` |
| `uuid` | `UUID` |
| `bit`, `varbit` | `BitString` |
| `inet` | `InternetAddress` |
| `point` | `Point` (object) |
| range types | `IntRange`, `BigIntRange`, `BigFloatRange`, `DatetimeRange`, `DateRange` (objects) |
| `oid` | `BigFloat` |
| `regclass`, `regtype`, … | `RegClass`, `RegType`, … |
| enum types | GraphQL enum with its own filter type |
| arrays | list of the element type |
| everything else (`bytea`, `cidr`, `macaddr`, `tsvector`, …) | `String` |

---

## Naming conventions (PostGraphile-compatible)

All naming logic lives in `src/schema/inflector.rs`. It is a port of the `pluralize` npm package, lodash `camelCase`, graphile-build's `formatInsideUnderscores` / `constantCase`, and the simplify inflector. The unit tests compare it with names generated by the real libraries (`tests/fixtures/inflection_*.tsv`).

**Table → names** (table `transfers`):
- type `Transfer`, connection field `transfers`, lookup `transfer`, `transferByNodeId`
- `TransfersConnection`, `TransfersEdge`, `TransfersOrderBy`, `TransfersGroupBy` (plural)
- `TransferFilter`, `TransferAggregates`, `TransferPayload` (singular)
- distinct enum `transfers_distinct_enum` (the table name, as it is)

**Non-obvious cases:**
- `cumulative_volume_u_s_ds` → type `CumulativeVolumeUSD`, field `cumulativeVolumeUSDs`, connection type `CumulativeVolumeUsdsConnection`
- `metadata` → type `Metadatum`, fields `metadata` / `metadatum`
- `media` → type `Media`, fields `medias` / `media` (the connection field always differs from the lookup)
- `order_v2s` → `OrderV2`, `orderV2s`
- column `chainId` → `orderBy` value `CHAIN_ID_ASC`, `distinct` value `CHAINID`

**Relations:**
- Forward: the FK column without `_id` / `_uuid` / … (`creator_id` → `creator`), else `{parent}By{Column}`.
- Backward: `{children}By{FkColumn}` (`testCollectionsByOwnerId`). When the column is named after the parent table, just `{children}`. `author_id` / `editor_id` / `reviewer_id` give `authored…` / `edited…` / `reviewed…`. `parent_id` / `child_id` give `child…` / `parent…`.
- One-to-one backward: the singular of the above (`namingProfileByCreatorId`).
- Tags: `@fieldName`, `@foreignFieldName`, `@foreignSingleFieldName` override. `@singleForeignFieldName` (the spelling SubQuery and Omniplex write) is read as `@foreignSingleFieldName`; PostGraphile ignores it, so such fields are named differently there (see `ACCEPTED` in `tests/parity_schema.rs`).
- Many-to-many: `{others}By{Junction}{Key}And{OtherKey}`.

**Enum type names:** `@enumName` if present. Otherwise `pg_enum_type_to_gql_name`: prepend `_` if the name starts with a digit, then `upperCamelCase` with digit→letter word boundaries (`869e90c211` → `_869E90C211`).

---

## Cursor & nodeId format

`src/schema/cursor.rs`. Both are base64-encoded JSON, as in PostGraphile, and are interchangeable with the TypeScript service's.

**Cursor:** `base64(["<orderBy name>", ..., [<value of each ORDER BY expression>]])`.
- No `orderBy`: `["primary_key_asc",["<pk>"]]`.
- `orderBy: [NAME_DESC]`: `["name_desc",["Henry","<pk>"]]` — the primary key is appended unless the order is unique.
- A set without a unique order (search results, a view without a key): `["natural", <row number>]`.
- A cursor is only valid under the ordering that made it: the cursor condition compares the names first.
- Numbers above 2^53 are written as strings, so they keep their digits. TypeScript rounds them.
- Decoding is as lenient as Node's `Buffer.from(text, "base64")`.

**nodeId:** `base64(["<table name, pluralised>", ...primary key values])` — e.g. `["test_authors","1111…"]` (the `_id` of a historical table) or `["test_orders","test-order-1"]`. A `bigint` key is a JSON number while it is a safe integer. A malformed or unknown nodeId resolves to `null`, not an error. The root `Query` has the nodeId `query`.

---

## SQL patterns

**Connection** (`sql/builder.rs`), one statement per selected part:
```sql
-- rows (nodes / edges / cursors)
SELECT [DISTINCT ON (t."col")] t."id", ... [, json_build_array('name_desc', json_build_array(t."name", t."_id"))::text AS "__cursor"]
FROM "{schema}"."{table}" AS t
WHERE t._block_range @> $1::bigint [AND {filter}] [AND {cursor conditions}]
ORDER BY {orderBy terms}, t."_id" ASC
[LIMIT n] [OFFSET n]

-- totalCount (no cursors, no pagination, no distinct)
SELECT COUNT(*) FROM "{schema}"."{table}" AS t WHERE t._block_range @> $1::bigint [AND {filter}]

-- hasNextPage / hasPreviousPage, when not already known
SELECT EXISTS (SELECT 1 FROM ... OFFSET n)
```
A `last` request reads in reverse order and reverses the rows back.

**Lookup:**
```sql
SELECT {all columns} FROM "{schema}"."{table}" AS t
WHERE t."id" = $1::text::{type} [AND t._block_range @> $2::text::bigint ORDER BY lower(t._block_range) DESC] LIMIT 1
```

**Under a list of parents** (`resolvers/dataloader.rs`): a statement is written for one parent, and reads the values of the parent as `__parent.v1`, `__parent.v2`, … cast to the type of the column they are compared with. The loader runs those that are the same statement for different parents as one:
```sql
SELECT x.*, __parent.ord AS "__key"
FROM unnest($n+1::text[], …) WITH ORDINALITY AS __parent(v1, …, ord)
CROSS JOIN LATERAL (<the statement of one parent>) AS x
```

**Forward relation:**
```sql
SELECT {columns} FROM "{schema}"."{related_table}" AS t
WHERE t."{key}" = __parent.v1::{type} [AND t._block_range @> $1::bigint]
```

**Backward relation:** the connection engine with the fixed condition `t."{fk_column}" = __parent.v1::{type}`.

**Many-to-many:** the connection engine with `t."id" IN (SELECT j."{far_key}" FROM {junction} j WHERE j."{near_key}" = __parent.v1::{type})`.

**Aggregates:** the connection value carries `_agg_ctx` (`schema`, `table`, `from`, `where_clause`, `params`, `parent_values`), a WHERE without cursors and pagination. `resolvers/aggregates.rs` runs one `SELECT … FROM … WHERE … [GROUP BY …] [HAVING …]` over it, through the loader when the connection is under a parent.

---

## Multi-chain `_metadata`

A multi-chain project has one metadata table per chain, named `_metadata_0x<hash>`, where the hash is the 64-bit BLAKE2b hash of the chain id (`db::hash::blake2_as_hex_64`): the genesis hash on Substrate chains, the chain id on EVM chains. `_metadata(chainId:)` computes that name. Without `chainId` it reads the first metadata table PostgreSQL lists, which is also the table the historical argument name is read from.

`queryNodeVersion` is omnihedron's own version.

---

## Tests

See `docs/content/docs/testing.mdx` for the full description.

- **Unit tests** — in `src/**`. `cargo test --bin omnihedron`. There is no library target, so `cargo test --lib` does not work.
- **Parity tests** — `tests/parity_*.rs`. Each sends the same request to both services and compares with `assert_same`: `data` identical (row order, cursors, JSON types), errors with the same `path`. `parity_http.rs` also compares status, headers and codes.
- **Older tests** — `tests/test_*.rs`, against the schema `app`. Some compare through the looser `compare_responses` (sorts by `id`, strips cursors); some probe omnihedron only.

Three schemas, one database, loaded by `tests/fixtures/load.sh`:

| Schema | Fixtures | Rust | TypeScript |
|---|---|---|---|
| `app` | `test_db.sql`, `type_coverage.sql` — multi-chain, timestamp history | :3000 | :3001 |
| `edge` | `edge.sql`, `edge_*.sql` — single-chain, block-height history, edge-case rows | :3002 | :3003 |
| `omniplex` | `omniplex.sql` — **the layout production runs on**: Omniplex's tables (no history columns, relations in table comments, one keccak-named metadata table per chain), real rows | :3006 | :3005 |

Production is omnihedron over an Omniplex database, and nothing else. `tests/parity_omniplex.rs` runs every query of the client applications (`omniplex_client_queries.json`) on that layout against the TypeScript service. A change must keep it green; when a client application gains a query, add it to the JSON file.

One more omnihedron instance (CI only, :3004) connects as the `SELECT`-only role `parity_ro`.

Environment: `RUST_SERVICE_URL`, `TS_SERVICE_URL`, `RUST_EDGE_URL`, `TS_EDGE_URL`, `RUST_OMNIPLEX_URL`, `TS_OMNIPLEX_URL`, `RUST_READ_ONLY_URL` (optional), `SCHEMA_NAME`. Tests skip when the services are not reachable, unless `CI` or `REQUIRE_SERVICES` is set: then a missing service fails them.

`test_limits::test_query_limit` is `#[ignore]`d: it needs omnihedron **without** `--unsafe`. CI restarts the `app` instance in safe mode and runs it with `--ignored`.

Never send a `GET /?query=…` carrying a mutation or a subscription to the TypeScript service: it crashes that process.

---

## Differences from the TypeScript service

The full lists are in `docs/content/docs/migration.mdx`. Keep them in step with the code.

**Kept on purpose** (omnihedron has it, TypeScript does not): `OMNIHEDRON_*` variables and the `--unsafe-mode` alias; `/ws`, `/health`, `/metrics`, the `healthcheck` subcommand; `blockHeight` beside `timestamp` on timestamp projects; `aggregates { count }`. For Omniplex databases (built against 1.x): `_metadata(chainId:)` also reads the table Omniplex names after the chain (`_metadata_` + `db::hash::keccak_as_hex_64`) when SubQuery's does not exist, `lastProcessedTimestamp` is read when stored as text, and the schema listener also listens on the 1.x channel name (`db::hash::schema_channel_1x`).

**Deliberately different** (a TypeScript defect that is not copied): numbers above 2^53 in cursors and JSON keep their digits; a forward relation under `node(nodeId:)` / `…ByNodeId` on a historical table returns the row; search on a table without history has no historical argument and works; the plain `PLAYGROUND` variable is off for `false`, `0`, `no`, `off`; `_MetadatasEdge` is not in the schema; errors carry no `extensions.exception` stack trace. `@singleForeignFieldName` (the spelling SubQuery and Omniplex write) names a one-to-one field, where TypeScript names it after the table.

**Known remaining differences:** the wording of validation errors is async-graphql's; a filter literal of the wrong shape fails while executing (HTTP 200) instead of while validating (HTTP 400); a NULL element inside an array of enums, intervals, points or ranges cannot be `null`; no `ETag` / 304; the order of fields and enum values in introspection can differ.

**Not supported** (a warning is logged): composite foreign keys, `@name` on a table or column, domain types as their own scalars.

**Consequence for tests:** a query that must be valid on both services cannot use `aggregates { count }`. Use `distinctCount { id }` or `totalCount`.

---

## CI

| Workflow | Trigger | What it does |
|---|---|---|
| `fmt.yml` | PR to main | `cargo +nightly fmt --all -- --check` |
| `integration-tests.yml` | PR to main, push to main | `docker/docker-compose.ci.yml` up (postgres, fixtures, three TypeScript services) → build Rust → start omnihedron for `app`, `edge`, `omniplex` and the read-only role → `cargo test --tests` → restart `app` without `--unsafe` → `cargo test --test test_limits -- --ignored` |
| `docker-publish.yml` | Push `v*` tag | Checks the tag against `Cargo.toml`, builds `docker/Dockerfile.ci`, pushes `polytopelabs/omnihedron` with the version and `latest` tags, creates the GitHub release |
| `docs.yml` | PR or push to main touching `docs/**` | `pnpm install --frozen-lockfile` and `pnpm build` in `docs/`; deploys to GitHub Pages on push |

All workflows: `cancel-in-progress: true`.

**Important:** always use `cargo +nightly fmt`. The `rust-toolchain.toml` pins the build toolchain but rustfmt must be run with `+nightly`. The CI workflow uses `dtolnay/rust-toolchain@nightly` + `cargo +nightly fmt`.

---

## Git workflow

**Never commit directly to `main`.** Always create a new branch, push it, and open a pull request. Wait for CI to pass before merging. Sign all commits with GPG.

---

## Development workflow

```bash
# First-time setup: PostgreSQL on :5433, fixtures loaded by tests/fixtures/load.sh
bash scripts/setup_db.sh

# Build and start both pairs of services
bash scripts/start_services.sh    # app: Rust :3000 / TS :3001, edge: :3002 / :3003, omniplex: :3006 / :3005

# Run tests
cargo test --bin omnihedron       # unit tests
cargo test                        # everything; integration tests need the services running

# Or all of it in one go
bash scripts/run_integration_tests.sh

# Format (nightly required)
cargo +nightly fmt --all

# Benchmarks
bash scripts/bench_compare.sh

# Reload changed fixtures: start from an empty database
docker compose -f docker/docker-compose.yml down -v && bash scripts/setup_db.sh

# Stop services
bash scripts/stop_services.sh
bash scripts/stop_services.sh --with-db   # also stops postgres
```

---

## Reference: TypeScript @subql/query files

| File | Purpose |
|---|---|
| `packages/query/src/yargs.ts` | All config options and defaults |
| `packages/query/src/graphql/graphql.module.ts` | Apollo + hot reload |
| `packages/query/src/graphql/project.service.ts` | Schema discovery SQL |
| `packages/query/src/graphql/plugins/GetMetadataPlugin.ts` | Metadata SQL |
| `packages/query/src/graphql/plugins/PgSubscriptionPlugin.ts` | LISTEN/NOTIFY |
| `packages/query/src/graphql/plugins/historical/PgBlockHeightPlugin.ts` | `_block_range` SQL |
| `packages/query/src/graphql/plugins/PgAggregateSpecsPlugin.ts` | Aggregation specs |
| `packages/query/src/graphql/plugins/PgDistinctPlugin.ts` | DISTINCT ON |
| `packages/query/src/graphql/plugins/PgSearchPlugin.ts` | Full-text search |
| `packages/query/src/graphql/plugins/PgConnectionArgFirstLastBeforeAfter.ts` | Pagination argument rules |
| `packages/query/src/graphql/plugins/QueryComplexityPlugin.ts` | Complexity algorithm |
| `packages/query/src/graphql/plugins/QueryDepthLimitPlugin.ts` | Depth limit |
| `packages/query/src/graphql/plugins/QueryAliasLimitPlugin.ts` | Alias limit |

Libraries the TypeScript service builds on, which omnihedron ports: `@subql/x-graphile-build-pg` (PostGraphile's PostgreSQL plugins, `QueryBuilder.js`, `queryFromResolveDataFactory.js`), `postgraphile-plugin-connection-filter`, `@graphile/pg-aggregates`, `@graphile-contrib/pg-simplify-inflector`, `@graphile-contrib/pg-order-by-related`, `@graphile-contrib/pg-many-to-many`, `pg-tsquery`, `pluralize`, Apollo Server 3.
