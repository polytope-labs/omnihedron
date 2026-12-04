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

//! Prepared statement cache leveraging deadpool-postgres's built-in per-connection cache.
//!
//! Uses `client.prepare_cached()` which persists prepared statements across
//! pool checkouts on the same underlying PostgreSQL connection. This means
//! a statement prepared in request N is reusable by request N+1 if they
//! happen to get the same connection from the pool.
//!
//! Additionally maintains a per-request `HashMap` to avoid repeated lookups
//! into the deadpool cache (which takes a read lock) for statements already
//! used within the current request.
//!
//! The statements prepared on one connection are bounded by [`MAX_PREPARED`]. The text of a
//! statement follows the shape of a request (the fields selected, the filters, the ordering), which
//! a client chooses, and each statement is also kept by the PostgreSQL backend of the connection. A
//! cache that has grown past the bound is emptied, and the statements it held are deallocated on
//! the server. A statement longer than [`MAX_CACHED_SQL`] is not kept at all: it is prepared for
//! the request that sent it, and closed when the request ends.
//!
//! Metrics are split into four tiers:
//! - **request hit**: same SQL reused within one GraphQL request
//! - **connection hit**: SQL already prepared on this pooled PG connection
//! - **miss**: statement sent to PostgreSQL for parse+plan
//! - **eviction**: statement forgotten, and deallocated on the server, because the cache was full

use std::collections::HashMap;
use tokio_postgres::{Row, Statement, types::ToSql};

/// Most statements kept prepared on one connection. Every document the client applications send,
/// in every shape recorded in `tests/fixtures/omniplex_client_queries.json`, prepares about 500 of
/// them on one connection; this is twice that, so nothing they send is prepared again, and a
/// connection's backend holds a few tens of megabytes of statements at most. (The TypeScript
/// service keeps 100, for far fewer distinct statements: one for each root field.)
pub const MAX_PREPARED: usize = 1_000;

/// The longest statement kept prepared on a connection, in bytes. The longest statement of the
/// client documents is 904 bytes, and their median 262; a filter at its bounds makes one of a
/// hundred kilobytes, and a thousand of those kept by a backend would be gigabytes.
pub const MAX_CACHED_SQL: usize = 8 * 1024;

/// A prepared statement cache that combines per-request fast lookup with
/// deadpool's per-connection persistent cache.
pub struct StmtCache {
	/// Per-request cache: avoids repeated deadpool cache lookups for
	/// statements used multiple times within the same request.
	request_stmts: HashMap<String, Statement>,
	/// Most statements the connection keeps prepared.
	limit: usize,
	/// A statement is being prepared. It still is when the future that asked for it was dropped
	/// before the server answered.
	preparing: bool,
	/// A statement was being prepared when its caller went away, and the request went on: the
	/// next statement found `preparing` set.
	orphaned: bool,
}

impl Default for StmtCache {
	fn default() -> Self {
		Self::new()
	}
}

impl StmtCache {
	pub fn new() -> Self {
		Self {
			request_stmts: HashMap::with_capacity(32),
			limit: MAX_PREPARED,
			preparing: false,
			orphaned: false,
		}
	}

	/// Whether a statement was being prepared when its caller went away, now or earlier in the
	/// request. The server may then hold a statement that the driver never learnt the name of,
	/// and so never closes.
	pub fn abandoned_preparing(&self) -> bool {
		self.preparing || self.orphaned
	}

	/// A cache that keeps `limit` statements per connection.
	#[cfg(test)]
	fn with_limit(limit: usize) -> Self {
		Self { limit, ..Self::new() }
	}

	/// Execute a query, preparing the statement on first use and caching it.
	pub async fn query(
		&mut self,
		client: &deadpool_postgres::Client,
		sql: &str,
		params: &[&(dyn ToSql + Sync)],
	) -> Result<Vec<Row>, tokio_postgres::Error> {
		let stmt = self.get_or_prepare(client, sql).await?;
		let start = std::time::Instant::now();
		let result = client.query(&stmt, params).await;
		crate::metrics::record_sql_query("select", start.elapsed().as_secs_f64());
		result
	}

	/// Execute a query expecting exactly one row.
	pub async fn query_one(
		&mut self,
		client: &deadpool_postgres::Client,
		sql: &str,
		params: &[&(dyn ToSql + Sync)],
	) -> Result<Row, tokio_postgres::Error> {
		let stmt = self.get_or_prepare(client, sql).await?;
		let start = std::time::Instant::now();
		let result = client.query_one(&stmt, params).await;
		crate::metrics::record_sql_query("select", start.elapsed().as_secs_f64());
		result
	}

	/// Execute a query expecting zero or one row.
	#[allow(dead_code)]
	pub async fn query_opt(
		&mut self,
		client: &deadpool_postgres::Client,
		sql: &str,
		params: &[&(dyn ToSql + Sync)],
	) -> Result<Option<Row>, tokio_postgres::Error> {
		let stmt = self.get_or_prepare(client, sql).await?;
		let start = std::time::Instant::now();
		let result = client.query_opt(&stmt, params).await;
		crate::metrics::record_sql_query("select", start.elapsed().as_secs_f64());
		result
	}

	async fn get_or_prepare(
		&mut self,
		client: &deadpool_postgres::Client,
		sql: &str,
	) -> Result<Statement, tokio_postgres::Error> {
		// Fast path: already used in this request
		if let Some(stmt) = self.request_stmts.get(sql) {
			crate::metrics::record_stmt_cache_hit_request();
			return Ok(stmt.clone());
		}

		// Check deadpool's per-connection cache size before and after to
		// distinguish connection-level hits from true PG misses.
		let kept = sql.len() <= MAX_CACHED_SQL;
		let size_before = client.statement_cache.size();
		// Still set: the caller of an earlier statement went away while it was prepared (the
		// engine drops the fields beside one that failed), and the request goes on.
		self.orphaned |= self.preparing;
		self.preparing = true;
		let prepared =
			if kept { client.prepare_cached(sql).await } else { client.prepare(sql).await };
		self.preparing = false;
		let stmt = prepared?;
		let size_after = client.statement_cache.size();

		if size_after > size_before || !kept {
			// Cache grew — this was a true miss, PG parsed+planned the statement
			crate::metrics::record_stmt_cache_miss();
			if size_after > self.limit {
				// Full. Dropping the statements closes them on the server once nothing else
				// holds one, so this request forgets its own as well.
				client.statement_cache.clear();
				self.request_stmts.clear();
				crate::metrics::record_stmt_cache_evictions(size_after);
			}
		} else {
			// Cache didn't grow — statement was already prepared on this connection
			crate::metrics::record_stmt_cache_hit_connection();
		}

		self.request_stmts.insert(sql.to_string(), stmt.clone());
		Ok(stmt)
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use axum::http::Method;
	use serde_json::json;

	use super::StmtCache;
	use crate::{
		db::pool::database_pool,
		pipeline::apollo::{ApqCache, Ctx, run_http_query},
		schema::testing::database_schema,
	};

	/// The statements prepared on the one connection of a pool, not counting the test's own.
	async fn prepared(pool: &deadpool_postgres::Pool) -> i64 {
		let connection = pool.get().await.unwrap();
		connection
			.query_one(
				"SELECT count(*) FROM pg_prepared_statements WHERE statement NOT LIKE '%pg_prepared%'",
				&[],
			)
			.await
			.unwrap()
			.get(0)
	}

	/// A statement that wrote `first` and `offset` into its text would be prepared again for each
	/// pair a client sends, and every one stays on the server for as long as the connection lives.
	#[tokio::test]
	async fn every_page_a_client_asks_for_has_the_same_prepared_statements() {
		let Some(pool) = database_pool(1).await else { return };
		let pool = Arc::new(pool);
		let flags = ["--unsafe", "--query-limit", "1000"];
		let Some((schema, cfg)) = database_schema(&pool, "omniplex", &flags).await else { return };
		let apq = ApqCache::default();
		let ctx = Ctx { schema, cfg: &cfg, pool: Some(&pool), apq: &apq };

		for first in 1..=40 {
			for offset in [0, first * 7] {
				let query = format!(
					"{{ iOrderV3s(first: {first}, offset: {offset}) {{ totalCount nodes {{ id }} \
					 pageInfo {{ hasNextPage hasPreviousPage endCursor }} }} }}"
				);
				let reply = run_http_query(&ctx, &Method::POST, json!({ "query": query })).await;
				assert_eq!(reply.status, 200, "{}", reply.body);
			}
		}
		// The rows with and without an `OFFSET`, the count, and the flag.
		let statements = prepared(&pool).await;
		assert!(statements <= 6, "{statements} statements for 80 pages");
	}

	/// An `in` list with a placeholder for each item made one prepared statement for each length.
	#[tokio::test]
	async fn lists_of_every_length_have_the_same_prepared_statements() {
		let Some(pool) = database_pool(1).await else { return };
		let pool = Arc::new(pool);
		let flags = ["--unsafe", "--query-limit", "1000"];
		let Some((schema, cfg)) = database_schema(&pool, "omniplex", &flags).await else { return };
		let apq = ApqCache::default();
		let ctx = Ctx { schema, cfg: &cfg, pool: Some(&pool), apq: &apq };

		for length in 1..=40 {
			let list = vec!["\"0xaa\""; length].join(", ");
			let query = format!(
				"{{ iOrderV3s(first: 5, filter: {{ id: {{ in: [{list}], notIn: [{list}] }}, \
				 user: {{ inInsensitive: [{list}] }} }}) {{ totalCount nodes {{ id }} \
				 pageInfo {{ hasNextPage }} }} }}"
			);
			let reply = run_http_query(&ctx, &Method::POST, json!({ "query": query })).await;
			assert_eq!(reply.status, 200, "{}", reply.body);
			assert!(!reply.body.contains("errors"), "{}", reply.body);
		}
		// The rows, the count and the flag.
		let statements = prepared(&pool).await;
		assert!(statements <= 4, "{statements} statements for 40 lengths");
	}

	/// A statement much longer than any a client application sends is prepared for the request
	/// that sent it, once, and closed with it.
	#[tokio::test]
	async fn a_long_statement_is_not_kept_on_the_connection() {
		let Some(pool) = database_pool(1).await else { return };
		let connection = pool.get().await.unwrap();
		let held = || async {
			let count = "SELECT count(*) FROM pg_prepared_statements \
			             WHERE statement LIKE '%long_statement%' AND statement NOT LIKE '%pg_prepared%'";
			connection.query_one(count, &[]).await.unwrap().get::<_, i64>(0)
		};
		let long =
			format!("SELECT 1 AS long_statement /* {} */", "x".repeat(super::MAX_CACHED_SQL));
		let kept = connection.statement_cache.size();
		let mut cache = StmtCache::new();
		for _ in 0..3 {
			let row = cache.query_one(&connection, &long, &[]).await.unwrap();
			assert_eq!(row.get::<_, i32>(0), 1);
		}
		assert_eq!(connection.statement_cache.size(), kept);
		assert_eq!(held().await, 1);
		drop(cache);
		assert_eq!(held().await, 0);
		// One of an ordinary length stays for the next request.
		let mut cache = StmtCache::new();
		cache.query_one(&connection, "SELECT 2 AS long_statement", &[]).await.unwrap();
		drop(cache);
		assert_eq!(held().await, 1);
	}

	/// The statements a connection keeps prepared are bounded: a cache that grows past its limit
	/// is emptied, and the server deallocates what it held.
	#[tokio::test]
	async fn a_full_cache_forgets_its_statements_and_the_server_deallocates_them() {
		let Some(pool) = database_pool(1).await else { return };
		let connection = pool.get().await.unwrap();
		let mut cache = StmtCache::with_limit(10);
		for n in 0..25 {
			let sql = format!("SELECT {n}::int AS one_of_many_{n}");
			let row = cache.query_one(&connection, &sql, &[]).await.unwrap();
			assert_eq!(row.get::<_, i32>(0), n);
			assert!(
				connection.statement_cache.size() <= 10,
				"{}",
				connection.statement_cache.size()
			);
		}
		let held: i64 = connection
			.query_one(
				"SELECT count(*) FROM pg_prepared_statements WHERE statement LIKE '%one_of_many%' \
				 AND statement NOT LIKE '%pg_prepared%'",
				&[],
			)
			.await
			.unwrap()
			.get(0);
		assert!((1..=10).contains(&held), "{held} statements are still prepared");
		// What was forgotten is prepared again when it is asked for.
		let row = cache
			.query_one(&connection, "SELECT 0::int AS one_of_many_0", &[])
			.await
			.unwrap();
		assert_eq!(row.get::<_, i32>(0), 0);
	}
}
