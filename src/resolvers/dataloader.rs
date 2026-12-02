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

//! Dataloader for batching forward relation queries.
//!
//! When resolving forward FK relations (e.g., `transfer.account`), individual
//! `SELECT ... WHERE id = $1` queries are batched into a single
//! `SELECT ... WHERE id IN ($1, $2, ...)` query, eliminating the N+1 problem.

use std::collections::HashMap;

use async_graphql::dataloader::Loader;
use deadpool_postgres::Pool;
use serde_json::Value;
use tracing::trace;

use crate::sql::{
	height::Height,
	values::{json_to_pg_params, row_to_json},
};

/// Key for the relation dataloader — identifies which table and optional
/// block height to use for the batched query.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RelationKey {
	/// The value to look up
	pub id: String,
	/// The column the value is looked up in: the one the foreign key references
	pub key_column: String,
	/// Schema name
	pub schema: String,
	/// Target table name
	pub table: String,
	/// The `SELECT` list of the columns to fetch (see [`crate::sql::values::select_list`]); it
	/// must include the key column.
	pub select: String,
	/// Whether the target table is historical
	pub is_historical: bool,
	/// The height the parent entity was read at, which the related row is read at too
	pub block_height: Option<Height>,
}

/// Batches forward relation lookups into a single IN query.
pub struct RelationLoader {
	pool: Pool,
}

impl RelationLoader {
	pub fn new(pool: Pool) -> Self {
		Self { pool }
	}
}

impl Loader<RelationKey> for RelationLoader {
	type Value = Value;
	type Error = async_graphql::Error;

	fn load(
		&self,
		keys: &[RelationKey],
	) -> impl std::future::Future<Output = Result<HashMap<RelationKey, Self::Value>, Self::Error>> + Send
	{
		let keys = keys.to_vec();
		let pool = self.pool.clone();

		async move {
			if keys.is_empty() {
				return Ok(HashMap::new());
			}

			crate::metrics::record_dataloader_batch_size(keys.len());

			// Group keys by (schema, table, select list, is_historical, block_height) since
			// different tables or column sets need separate queries.
			let mut groups: HashMap<
				(String, String, String, String, bool, Option<Height>),
				Vec<&RelationKey>,
			> = HashMap::new();
			for key in &keys {
				let group_key = (
					key.schema.clone(),
					key.table.clone(),
					key.key_column.clone(),
					key.select.clone(),
					key.is_historical,
					key.block_height.clone(),
				);
				groups.entry(group_key).or_default().push(key);
			}

			let client = crate::db::checkout(&pool).await?;
			let mut results = HashMap::new();

			for ((schema, table, key_column, select_cols, is_historical, block_height), group_keys) in
				&groups
			{
				let ids: Vec<&str> = group_keys.iter().map(|k| k.id.as_str()).collect();

				// Build IN clause with parameterized placeholders
				let placeholders: Vec<String> = (1..=ids.len()).map(|i| format!("${i}")).collect();
				let in_clause = placeholders.join(", ");

				let mut where_parts =
					vec![format!("t.\"{}\" IN ({in_clause})", key_column.replace('"', "\"\""))];
				let mut param_count = ids.len();

				if *is_historical {
					param_count += 1;
					where_parts.push(format!("t._block_range @> ${param_count}::bigint"));
				}

				let where_clause = format!("WHERE {}", where_parts.join(" AND "));
				// Only historical tables have the `_id` column to order versions by.
				let order = if *is_historical { " ORDER BY t._id ASC" } else { "" };
				let sql = format!(
					r#"SELECT {select_cols} FROM "{schema}"."{table}" AS t {where_clause}{order}"#
				);

				trace!(sql = %sql, count = ids.len(), "Executing batched relation query");

				// The row is read at the height of its parent, the latest one when the parent
				// has none. The value reaches PostgreSQL as the client sent it, so an invalid
				// one is a database error, as in PostGraphile.
				let mut values: Vec<Value> =
					ids.iter().map(|id| Value::String(id.to_string())).collect();
				if *is_historical {
					values.push(block_height.clone().unwrap_or_else(Height::latest).param());
				}
				let params = json_to_pg_params(&values);

				let pg_refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
					.iter()
					.map(|p| p.as_ref() as &(dyn tokio_postgres::types::ToSql + Sync))
					.collect();

				let sql_start = std::time::Instant::now();
				let rows = client.query(&sql, &pg_refs).await?;
				crate::metrics::record_sql_query("select", sql_start.elapsed().as_secs_f64());

				// Map results back to keys by id
				for row in &rows {
					let mut node = row_to_json(row);
					// Propagate the height for nested relations
					if let Some(height) = block_height {
						height.stamp(&mut node);
					}
					if let Some(id_val) = node.get(key_column).map(|v| match v {
						Value::String(s) => s.clone(),
						other => other.to_string(),
					}) {
						// Find the matching key(s) and insert results
						for key in group_keys.iter() {
							if key.id == id_val {
								results.insert((*key).clone(), node.clone());
							}
						}
					}
				}
			}

			Ok(results)
		}
	}
}
