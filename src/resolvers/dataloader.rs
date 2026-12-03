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
//! `SELECT ... WHERE id = ANY($1)` query, eliminating the N+1 problem. The statement text does not
//! depend on how many keys a batch holds, so one prepared statement serves them all.

use std::{collections::HashMap, sync::Arc};

use async_graphql::dataloader::Loader;
use serde_json::Value;
use tracing::trace;

use crate::{
	db::RequestClient,
	resolvers::{relations::array_param, statement_failed},
	sql::{
		height::Height,
		qualified, quote,
		values::{json_to_pg_params, row_to_json},
	},
};

/// The position of a key in a batch, which a row of the batch carries to say which key it answers.
const KEY_COLUMN: &str = "__key";

/// Key for the relation dataloader — identifies which table and optional
/// block height to use for the batched query.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RelationKey {
	/// The value to look up
	pub id: String,
	/// The column the value is looked up in: the one the foreign key references
	pub key_column: String,
	/// The type of that column as SQL, which the text of the value is read as. A row is found by
	/// the equality of that type (`1` and `1.0` are one `numeric`), not by comparing texts.
	pub key_type: String,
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

/// Batches forward relation lookups into one query per table and column set.
///
/// It runs them on the request's own client: a loader that took a connection of its own would hold
/// two for one request, which with enough requests at once leaves every connection waiting for a
/// second (see [`RequestClient`]).
pub struct RelationLoader {
	client: Arc<RequestClient>,
}

impl RelationLoader {
	pub fn new(client: Arc<RequestClient>) -> Self {
		Self { client }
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
		let client = self.client.clone();

		async move {
			if keys.is_empty() {
				return Ok(HashMap::new());
			}

			crate::metrics::record_dataloader_batch_size(keys.len());

			// Group keys by (schema, table, column, select list, is_historical, block_height)
			// since different tables or column sets need separate queries.
			let mut groups: HashMap<
				(String, String, String, String, String, bool, Option<Height>),
				Vec<&RelationKey>,
			> = HashMap::new();
			for key in &keys {
				let group_key = (
					key.schema.clone(),
					key.table.clone(),
					key.key_column.clone(),
					key.key_type.clone(),
					key.select.clone(),
					key.is_historical,
					key.block_height.clone(),
				);
				groups.entry(group_key).or_default().push(key);
			}

			let mut results = HashMap::new();

			for (
				(schema, table, key_column, key_type, select_cols, is_historical, block_height),
				group_keys,
			) in &groups
			{
				// The keys are one array parameter, so the statement is the same whatever their
				// number. Each is read as the type of the column and joined to it, and the row
				// says which key it answers by the key's position (`__key`): a row is found by
				// the equality of the column's type, and not by the text of its value, which
				// differs for equal values (`1` and `1.0`, `char(n)` padding, a time zone).
				let ids =
					Value::Array(group_keys.iter().map(|k| Value::String(k.id.clone())).collect());
				let mut where_parts: Vec<String> = Vec::new();
				let mut values: Vec<Value> = vec![array_param(&ids)];

				// The row is read at the height of its parent, the latest one when the parent
				// has none. The value reaches PostgreSQL as the client sent it, so an invalid
				// one is a database error, as in PostGraphile.
				if *is_historical {
					let height = block_height.clone().unwrap_or_else(Height::latest);
					let at = height.sql(|raw| {
						values.push(raw);
						format!("${}", values.len())
					});
					where_parts.push(format!("t._block_range @> {at}"));
				}

				let where_clause = if where_parts.is_empty() {
					String::new()
				} else {
					format!(" WHERE {}", where_parts.join(" AND "))
				};
				// Only historical tables have the `_id` column to order versions by.
				let order = if *is_historical { " ORDER BY t._id ASC" } else { "" };
				let sql = format!(
					"SELECT k.ord AS \"{KEY_COLUMN}\", {select_cols} \
					 FROM unnest($1::text[]) WITH ORDINALITY AS k(v, ord) \
					 JOIN {} AS t ON t.{} = k.v::{key_type}{where_clause}{order}",
					qualified(schema, table),
					quote(key_column),
				);

				trace!(sql = %sql, count = group_keys.len(), "Executing batched relation query");

				let params = json_to_pg_params(&values);

				let pg_refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
					.iter()
					.map(|p| p.as_ref() as &(dyn tokio_postgres::types::ToSql + Sync))
					.collect();

				let rows =
					client.query(&sql, &pg_refs).await.map_err(|e| statement_failed(&sql, e))?;

				for row in &rows {
					let mut node = row_to_json(row);
					// Which key this row answers: its position in the array, counted from 1.
					let Some(key) = node
						.as_object_mut()
						.and_then(|map| map.remove(KEY_COLUMN))
						.and_then(|position| position.as_str()?.parse::<usize>().ok())
						.and_then(|position| group_keys.get(position.checked_sub(1)?))
					else {
						continue;
					};
					// Propagate the height for nested relations
					if let Some(height) = block_height {
						height.stamp(&mut node);
					}
					results.insert((*key).clone(), node);
				}
			}

			Ok(results)
		}
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use async_graphql::dataloader::Loader;
	use axum::http::Method;
	use serde_json::json;

	use super::{RelationKey, RelationLoader};
	use crate::{
		db::RequestClient,
		pipeline::apollo::{ApqCache, Ctx, run_http_query},
		schema::testing::database_schema,
	};

	/// A request holds the connection of its first statement while it waits for the loader, so a
	/// loader that took a connection of its own left every connection of a small pool held by a
	/// request that waited for a second one: nothing finished until the request deadline.
	#[tokio::test]
	async fn more_requests_than_connections_can_each_load_a_forward_relation() {
		let Some(pool) = crate::db::pool::database_pool(2).await else { return };
		let pool = Arc::new(pool);
		let flags = ["--unsafe", "--query-limit", "1000", "--query-timeout", "2000"];
		let Some((schema, cfg)) = database_schema(&pool, "omniplex", &flags).await else { return };
		let apq = ApqCache::default();
		let ctx = Ctx { schema, cfg: &cfg, pool: Some(&pool), apq: &apq };

		let body = json!({ "query": "{ iOrderV3Fills(first: 3) { nodes { id order { id } } } }" });
		let replies = futures::future::join_all(
			(0..6).map(|_| run_http_query(&ctx, &Method::POST, body.clone())),
		)
		.await;
		for reply in replies {
			assert_eq!(reply.status, 200, "{}", reply.body);
			let answer: serde_json::Value = serde_json::from_str(&reply.body).unwrap();
			let nodes = answer["data"]["iOrderV3Fills"]["nodes"].as_array().expect("nodes");
			assert_eq!(nodes.len(), 3, "{answer}");
			assert!(nodes.iter().all(|node| node["order"]["id"].is_string()), "{answer}");
		}
		// Every connection is back, and none was added for the loaders.
		assert_eq!(pool.status().size, 2);
		assert_eq!(pool.status().available, 2);
	}

	fn key(table: &str, id: &str) -> RelationKey {
		RelationKey {
			id: id.to_string(),
			key_column: "id".to_string(),
			key_type: "text".to_string(),
			schema: "omniplex".to_string(),
			table: table.to_string(),
			select: "t.\"id\"".to_string(),
			is_historical: false,
			block_height: None,
		}
	}

	/// The client gets PostgreSQL's message, as from every other resolver, not the `db error` that
	/// the driver prints for an error that came from the server.
	#[tokio::test]
	async fn a_failing_batch_reports_the_message_of_postgresql() {
		let Some(pool) = crate::db::pool::database_pool(1).await else { return };
		let loader = RelationLoader::new(Arc::new(RequestClient::new(&pool)));
		let error = loader.load(&[key("no_such_table", "1")]).await.unwrap_err();
		assert_eq!(error.message, "relation \"omniplex.no_such_table\" does not exist");
	}

	/// The text of the statement does not depend on the number of keys, so a batch of any size
	/// finds its statement prepared on the connection.
	#[tokio::test]
	async fn a_batch_is_one_prepared_statement_whatever_its_size() {
		let Some(pool) = crate::db::pool::database_pool(1).await else { return };
		let ids: Vec<String> = {
			let connection = pool.get().await.unwrap();
			let rows = connection
				.query("SELECT id FROM omniplex.i_order_v3s ORDER BY id LIMIT 30", &[])
				.await
				.unwrap();
			rows.iter().map(|row| row.get(0)).collect()
		};
		if ids.len() < 30 {
			assert!(std::env::var("CI").is_err(), "the omniplex schema is missing and CI is set");
			eprintln!("SKIP: no omniplex rows");
			return;
		}
		let loader = RelationLoader::new(Arc::new(RequestClient::new(&pool)));
		for size in [1, 2, 7, 30] {
			let keys: Vec<RelationKey> =
				ids[..size].iter().map(|id| key("i_order_v3s", id)).collect();
			let found = loader.load(&keys).await.unwrap();
			assert_eq!(found.len(), size);
		}
		// The loader held the only connection of the pool; now it is idle, and is the one asked.
		drop(loader);
		let session = pool.get().await.unwrap();
		let prepared: i64 = session
			.query_one(
				"SELECT count(*) FROM pg_prepared_statements WHERE statement LIKE '%unnest($1::text[])%' AND statement NOT LIKE '%pg_prepared%'",
				&[],
			)
			.await
			.unwrap()
			.get(0);
		assert_eq!(prepared, 1);
	}
}
