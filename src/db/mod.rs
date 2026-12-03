// Copyright (C) 2026 Polytope Labs.
// SPDX-License-Identifier: Apache-2.0

// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! PostgreSQL connection pool and schema discovery.
//!
//! - [`pool::create_pool`]              — builds a `deadpool-postgres` connection pool, optionally
//!   with TLS using the certificates from [`Config`].
//! - [`schema_discovery::discover_schema`] — resolves the target PostgreSQL schema name from the
//!   project name supplied via `--name`.

pub mod hash;
pub mod notifier;
pub mod pool;
pub mod schema_discovery;
pub mod stmt_cache;

pub use pool::create_pool;
#[cfg(test)]
pub use pool::unreachable_pool;
pub use schema_discovery::discover_schema;
pub use stmt_cache::StmtCache;

/// Checkout a connection from the pool with metrics instrumentation.
///
/// Records `omnihedron_db_pool_wait_duration_seconds` (time spent waiting for a
/// connection) and `omnihedron_connection_checkout_total` (success/timeout counter).
pub async fn checkout(
	pool: &deadpool_postgres::Pool,
) -> Result<deadpool_postgres::Client, deadpool_postgres::PoolError> {
	let start = std::time::Instant::now();
	let result = pool.get().await;
	crate::metrics::record_pool_wait(start.elapsed().as_secs_f64());
	match &result {
		Ok(_) => crate::metrics::record_connection_checkout("success"),
		Err(_) => crate::metrics::record_connection_checkout("timeout"),
	}
	result
}

/// A per-request database client that shares a single connection and prepared
/// statement cache across all resolvers in a GraphQL request.
///
/// This avoids the N+1 connection checkout problem and enables prepared
/// statement reuse across resolvers, improving cache hit rates.
pub struct RequestClient {
	source: Source,
	/// `--query-explain`: log every statement before it runs.
	explain: bool,
}

enum Source {
	/// One connection for the whole request, with its statement cache. The first statement takes
	/// it from the pool, so a request that is refused before it runs, or that asks for nothing
	/// from the database, never waits for a connection.
	Held { pool: deadpool_postgres::Pool, held: tokio::sync::OnceCell<Held> },
	/// A connection for as long as one statement runs, for clients that outlive a request.
	Pooled(deadpool_postgres::Pool),
}

/// The connection of a [`Source::Held`] client, and the statements prepared on it.
struct Held {
	client: deadpool_postgres::Client,
	cache: tokio::sync::Mutex<StmtCache>,
}

/// A pool error as the statement error callers handle. Only a failing connection carries a
/// database error; the rest (the pool is closed, a wait timed out) are timeouts to a caller.
fn pool_error(error: deadpool_postgres::PoolError) -> tokio_postgres::Error {
	match error {
		deadpool_postgres::PoolError::Backend(e) => e,
		_ => tokio_postgres::Error::__private_api_timeout(),
	}
}

impl RequestClient {
	/// A client for one request. It takes no connection until it runs a statement.
	pub fn new(pool: &deadpool_postgres::Pool) -> Self {
		Self::with_explain(pool, false)
	}

	/// [`Self::new`], logging each statement at info level when `explain` is set.
	pub fn with_explain(pool: &deadpool_postgres::Pool, explain: bool) -> Self {
		let source = Source::Held { pool: pool.clone(), held: tokio::sync::OnceCell::new() };
		Self { source, explain }
	}

	/// A client that takes a connection from the pool for each statement and gives it back at
	/// once. A subscription lives for as long as its client stays connected, and must not keep a
	/// pooled connection that long.
	pub fn pooled(pool: deadpool_postgres::Pool) -> Self {
		Self { source: Source::Pooled(pool), explain: false }
	}

	fn explain(&self, sql: &str, params: &[&(dyn tokio_postgres::types::ToSql + Sync)]) {
		if self.explain {
			tracing::info!("SQL query: {sql} ({} parameters)", params.len());
		}
	}

	/// The connection of a request, taken from the pool by the first statement that needs it.
	/// Statements that run at the same time wait for that one checkout.
	async fn connection<'a>(
		pool: &deadpool_postgres::Pool,
		held: &'a tokio::sync::OnceCell<Held>,
	) -> Result<&'a Held, tokio_postgres::Error> {
		held.get_or_try_init(|| async {
			let client = checkout(pool).await?;
			Ok(Held { client, cache: tokio::sync::Mutex::new(StmtCache::new()) })
		})
		.await
		.map_err(pool_error)
	}

	/// Execute a query using the shared connection and statement cache.
	pub async fn query(
		&self,
		sql: &str,
		params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
	) -> Result<Vec<tokio_postgres::Row>, tokio_postgres::Error> {
		self.explain(sql, params);
		match &self.source {
			Source::Held { pool, held } => {
				let Held { client, cache } = Self::connection(pool, held).await?;
				cache.lock().await.query(client, sql, params).await
			},
			Source::Pooled(pool) => {
				let client = checkout(pool).await.map_err(pool_error)?;
				StmtCache::new().query(&client, sql, params).await
			},
		}
	}

	/// Execute a query expecting exactly one row.
	pub async fn query_one(
		&self,
		sql: &str,
		params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
	) -> Result<tokio_postgres::Row, tokio_postgres::Error> {
		self.explain(sql, params);
		match &self.source {
			Source::Held { pool, held } => {
				let Held { client, cache } = Self::connection(pool, held).await?;
				cache.lock().await.query_one(client, sql, params).await
			},
			Source::Pooled(pool) => {
				let client = checkout(pool).await.map_err(pool_error)?;
				StmtCache::new().query_one(&client, sql, params).await
			},
		}
	}

	/// Execute a query expecting zero or one row.
	#[allow(dead_code)]
	pub async fn query_opt(
		&self,
		sql: &str,
		params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
	) -> Result<Option<tokio_postgres::Row>, tokio_postgres::Error> {
		self.explain(sql, params);
		match &self.source {
			Source::Held { pool, held } => {
				let Held { client, cache } = Self::connection(pool, held).await?;
				cache.lock().await.query_opt(client, sql, params).await
			},
			Source::Pooled(pool) => {
				let client = checkout(pool).await.map_err(pool_error)?;
				StmtCache::new().query_opt(&client, sql, params).await
			},
		}
	}
}
