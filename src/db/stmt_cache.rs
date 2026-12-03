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
//! Metrics are split into three tiers:
//! - **request hit**: same SQL reused within one GraphQL request
//! - **connection hit**: SQL already prepared on this pooled PG connection
//! - **miss**: statement sent to PostgreSQL for parse+plan

use std::collections::HashMap;
use tokio_postgres::{Row, Statement, types::ToSql};

/// A prepared statement cache that combines per-request fast lookup with
/// deadpool's per-connection persistent cache.
pub struct StmtCache {
	/// Per-request cache: avoids repeated deadpool cache lookups for
	/// statements used multiple times within the same request.
	request_stmts: HashMap<String, Statement>,
}

impl Default for StmtCache {
	fn default() -> Self {
		Self::new()
	}
}

impl StmtCache {
	pub fn new() -> Self {
		Self { request_stmts: HashMap::with_capacity(32) }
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
		let size_before = client.statement_cache.size();
		let stmt = client.prepare_cached(sql).await?;
		let size_after = client.statement_cache.size();

		if size_after > size_before {
			// Cache grew — this was a true miss, PG parsed+planned the statement
			crate::metrics::record_stmt_cache_miss();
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
}
