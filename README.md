# omnihedron

A GraphQL server for PostgreSQL, written in Rust, that follows [PostGraphile](https://www.graphile.org/postgraphile/).

It reads a PostgreSQL schema when it starts and serves a GraphQL API for it: connections with cursors, filters, ordering, aggregates, relations, full-text search and subscriptions. The schema and the answers are those of PostGraphile 4 and its plugins, so a client written for such an API needs no change.

It is built for the databases that indexers write, such as Omniplex and SubQuery. It began as a replacement for SubQuery's [`@subql/query`](https://github.com/subquery/subql/tree/main/packages/query), which is PostGraphile with a set of plugins, and it takes the same command line.

**Documentation: [polytope-labs.github.io/omnihedron](https://polytope-labs.github.io/omnihedron)**

## Quick start

```bash
docker run --rm -p 3000:3000 \
  -e DB_HOST=<postgres_host> -e DB_USER=postgres -e DB_PASS=postgres -e DB_DATABASE=indexer \
  polytopelabs/omnihedron:latest --name <schema_name> --port 3000
```

```bash
curl -X POST http://localhost:3000/ \
  -H "Content-Type: application/json" \
  -d '{"query": "{ _metadata { lastProcessedHeight } }"}'
```

To build from source, run `cargo build --release` and start `./target/release/omnihedron` with the same arguments and `DB_*` variables.

## Why

Measured against PostGraphile on Node.js, on the same database:

- 6 to 12 times the throughput on filters, relations and large pages.
- A p99 latency under 2 s at 5,000 concurrent connections, where Node.js times out.
- About 8 times less memory under load: 47 MB against 408 MB.

The numbers and how they were measured are on the [Performance](https://polytope-labs.github.io/omnihedron/performance) page.

## Documentation

| Page | What it covers |
|---|---|
| [Installation](https://polytope-labs.github.io/omnihedron/installation) | Building and running |
| [Configuration](https://polytope-labs.github.io/omnihedron/configuration) | Flags, environment variables, limits |
| [Docker](https://polytope-labs.github.io/omnihedron/docker) | The image and its health check |
| [Deployment](https://polytope-labs.github.io/omnihedron/deployment) | Running it in production |
| [API reference](https://polytope-labs.github.io/omnihedron/api-reference) | Every kind of query, with examples |
| [Migration](https://polytope-labs.github.io/omnihedron/migration) | Coming from `@subql/query` or from omnihedron 1.x, and every difference from PostGraphile |
| [How it works](https://polytope-labs.github.io/omnihedron/how-it-works) | Architecture, and how the schema and the SQL are made |
| [Testing](https://polytope-labs.github.io/omnihedron/testing) | The tests that compare every answer with PostGraphile |
| [Changelog](https://polytope-labs.github.io/omnihedron/changelog) | What changed in each release |

## Development

```bash
cargo test --bin omnihedron            # unit tests
bash scripts/run_integration_tests.sh  # starts PostgreSQL and both services, runs every test
```

## License

[Apache-2.0](LICENSE)
