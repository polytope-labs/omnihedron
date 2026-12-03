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

//! Single-record resolvers — lookup by a unique key or by `nodeId`.
//!
//! - [`resolve_lookup`] — `{entity}(id: …)`, `{entity}By{Columns}(…)`: one argument per column of a
//!   primary key or unique constraint.
//! - [`resolve_by_node_id`] — `{entity}ByNodeId(nodeId: ID!)`.
//! - [`resolve_node`] — `node(nodeId: ID!)`, for any table.
//!
//! Historical tables store one row per version of an entity, discriminated by the
//! `_block_range` column. [`resolve_lookup`] therefore *must* constrain the lookup to a
//! single version — without it, `WHERE id = $1 LIMIT 1` returns whichever version
//! PostgreSQL happens to reach first in heap order, which is arbitrary and unstable.
//! A `nodeId` needs no such predicate: it encodes the primary key, which is unique *per version
//! row*, so it already identifies exactly one row.

use std::{collections::HashMap, sync::Arc};

use async_graphql::{Value as GqlValue, dynamic::ResolverContext};
use serde_json::Value;
use tokio_postgres::types::ToSql;
use tracing::trace;

use crate::{
	config::Config,
	introspection::model::TableInfo,
	schema::{
		cursor::decode_node_id,
		inflector::{column_field_name, node_id_alias, table_to_type_name},
	},
	sql::values::{row_to_json, select_list},
};

/// The value of the historical argument when none is given: the open version.
const LATEST: &str = "9223372036854775807";

fn quote(identifier: &str) -> String {
	format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// `"schema"."table" AS t`.
fn from_table(cfg: &Config, table: &TableInfo) -> String {
	format!("{}.{} AS t", quote(&cfg.name), quote(&table.name))
}

/// `t."column" = $n`, with the parameter (sent as text) cast to the type of the column, the way
/// PostgreSQL would read a literal.
fn key_condition(table: &TableInfo, column: &str, param: usize) -> async_graphql::Result<String> {
	// The key of a `nodeId` may be a column the schema hides (`_id`).
	let column = table
		.column_even_if_hidden(column)
		.ok_or_else(|| async_graphql::Error::new(format!("Unknown column: {column}")))?;
	Ok(format!("t.{} = ${param}::text::{}", quote(&column.name), column.sql_type))
}

/// A GraphQL argument as the text PostgreSQL parses into the column's type.
fn argument_text(value: &GqlValue) -> Option<String> {
	match value {
		GqlValue::Null => None,
		GqlValue::String(s) => Some(s.clone()),
		GqlValue::Enum(name) => Some(name.to_string()),
		other => other.clone().into_json().ok().map(|json| json.to_string()),
	}
}

/// What the historical argument asks for.
enum Height {
	/// The open version: no argument was given.
	Latest,
	/// An explicit `null`, which matches no version.
	Nothing,
	/// A value for PostgreSQL to read as a bigint (`"abc"` is an error, as in the reference).
	At(String),
}

/// `blockHeight ?? timestamp`: the first of the two arguments that is not null. `timestamp` is
/// the name `@subql/query` gives the argument of a project that keeps history by timestamp, and
/// has the open version as its default, so `blockHeight` (also accepted there) must come first.
fn requested_height(ctx: &ResolverContext<'_>) -> Height {
	let mut height = Height::Latest;
	for name in ["blockHeight", "timestamp"] {
		match ctx.args.get(name).map(|v| v.as_value().clone()) {
			None => {},
			Some(GqlValue::Null) => height = Height::Nothing,
			Some(value) => return Height::At(argument_text(&value).unwrap_or_default()),
		}
	}
	height
}

/// Resolve the row that a primary key or unique constraint identifies, from one argument per
/// column of the key.
///
/// Returns a plain `serde_json::Value` so nested field resolvers can use
/// `ctx.parent_value.try_downcast_ref::<serde_json::Value>()`.
pub async fn resolve_lookup(
	ctx: &ResolverContext<'_>,
	table: &TableInfo,
	columns: &[String],
	cfg: &Config,
	is_historical: bool,
) -> async_graphql::Result<Option<Value>> {
	let mut params: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
	let mut conditions = Vec::new();
	for column in columns {
		let argument = column_field_name(column);
		let value =
			ctx.args
				.get(&argument)
				.and_then(|v| argument_text(v.as_value()))
				.ok_or_else(|| {
					async_graphql::Error::new(format!("Missing required argument: {argument}"))
				})?;
		params.push(Box::new(value));
		conditions.push(key_condition(table, column, params.len())?);
	}

	// Historical tables keep every version of an entity. Select the single version whose
	// `_block_range` contains the requested point — the same rule the connection resolver applies.
	let mut block_height = None;
	if is_historical {
		let height = match requested_height(ctx) {
			Height::Latest => LATEST.to_string(),
			Height::Nothing => return Ok(None),
			Height::At(height) => height,
		};
		params.push(Box::new(height.clone()));
		conditions.push(format!("t._block_range @> ${}::text::bigint", params.len()));
		block_height = Some(height);
	}

	let order = if block_height.is_some() { " ORDER BY lower(t._block_range) DESC" } else { "" };
	let sql = format!(
		"SELECT {} FROM {} WHERE {}{order} LIMIT 1",
		select_list(table, None, "t"),
		from_table(cfg, table),
		conditions.join(" AND "),
	);
	trace!(sql = %sql, "Executing lookup query");

	let mut node = fetch(ctx, &sql, params).await?;
	// Propagate the requested blockHeight so nested relation resolvers filter consistently
	// (they read `_block_height` off the parent entity JSON).
	if let (Some(Value::Object(map)), Some(height)) = (&mut node, block_height) {
		map.insert("_block_height".to_string(), Value::String(height));
	}
	Ok(node)
}

async fn fetch(
	ctx: &ResolverContext<'_>,
	sql: &str,
	params: Vec<Box<dyn ToSql + Sync + Send>>,
) -> async_graphql::Result<Option<Value>> {
	let req_client = ctx
		.data::<Arc<crate::db::RequestClient>>()
		.map_err(|_| async_graphql::Error::new("Missing RequestClient in context"))?;
	let pg_refs: Vec<&(dyn ToSql + Sync)> =
		params.iter().map(|p| p.as_ref() as &(dyn ToSql + Sync)).collect();
	let rows = req_client.query(sql, &pg_refs).await.map_err(super::pg_to_gql_error)?;
	Ok(rows.first().map(row_to_json))
}

/// The tables that have a `nodeId` (a primary key), by what their `nodeId`s start with.
pub struct NodeTables {
	by_alias: HashMap<String, Arc<TableInfo>>,
	by_type: HashMap<String, Arc<TableInfo>>,
}

impl NodeTables {
	/// `tables` in the order the schema is built in: of two tables that a `nodeId` cannot tell
	/// apart, the first is the one `node(nodeId:)` finds, on every build.
	pub fn new<'a>(tables: impl IntoIterator<Item = &'a Arc<TableInfo>>) -> Self {
		let (mut by_alias, mut by_type) = (HashMap::new(), HashMap::new());
		for table in tables.into_iter().filter(|t| !t.primary_keys.is_empty()) {
			by_alias.entry(node_id_alias(&table.name)).or_insert_with(|| table.clone());
			by_type.entry(table_to_type_name(&table.name)).or_insert_with(|| table.clone());
		}
		NodeTables { by_alias, by_type }
	}

	/// The table of a `nodeId` that starts with `alias`: its alias, or else the name of its type.
	pub fn find(&self, alias: &str) -> Option<&Arc<TableInfo>> {
		self.by_alias.get(alias).or_else(|| self.by_type.get(alias))
	}
}

/// Read the row of `table` that has the primary key `identifiers`.
///
/// Any failure is "no such row": the reference service catches every error of a `nodeId` lookup
/// and answers `null`.
async fn fetch_node(
	ctx: &ResolverContext<'_>,
	cfg: &Config,
	table: &TableInfo,
	identifiers: &[Value],
) -> Option<Value> {
	if identifiers.len() != table.primary_keys.len() {
		return None;
	}
	let mut params: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
	let mut conditions = Vec::new();
	for (column, identifier) in table.primary_keys.iter().zip(identifiers) {
		let text = match identifier {
			Value::Null => return None,
			Value::String(s) => s.clone(),
			other => other.to_string(),
		};
		params.push(Box::new(text));
		conditions.push(key_condition(table, column, params.len()).ok()?);
	}
	let sql = format!(
		"SELECT {} FROM {} WHERE {} LIMIT 1",
		select_list(table, None, "t"),
		from_table(cfg, table),
		conditions.join(" AND "),
	);
	trace!(sql = %sql, "Executing nodeId query");
	match fetch(ctx, &sql, params).await {
		Ok(row) => row,
		Err(error) => {
			tracing::warn!(table = %table.name, error = %error.message, "A nodeId lookup failed and found nothing");
			None
		},
	}
}

fn node_id_argument(ctx: &ResolverContext<'_>) -> Option<String> {
	ctx.args.get("nodeId").and_then(|v| argument_text(v.as_value()))
}

/// Resolve a `{entity}ByNodeId(nodeId: ID!)` query. A `nodeId` that is malformed, or belongs to
/// another table, finds nothing.
pub async fn resolve_by_node_id(
	ctx: &ResolverContext<'_>,
	nodes: &NodeTables,
	table: &TableInfo,
	cfg: &Config,
) -> async_graphql::Result<Option<Value>> {
	let Some((alias, identifiers)) = node_id_argument(ctx).as_deref().and_then(decode_node_id)
	else {
		return Ok(None);
	};
	match nodes.find(&alias) {
		Some(found) if found.name == table.name => {},
		_ => return Ok(None),
	}
	Ok(fetch_node(ctx, cfg, table, &identifiers).await)
}

/// Resolve `node(nodeId: ID!)`: the row, and the table it is from. A `nodeId` that is malformed
/// or unknown finds nothing.
pub async fn resolve_node(
	ctx: &ResolverContext<'_>,
	nodes: &NodeTables,
	cfg: &Config,
) -> async_graphql::Result<Option<(Value, Arc<TableInfo>)>> {
	let Some((alias, identifiers)) = node_id_argument(ctx).as_deref().and_then(decode_node_id)
	else {
		return Ok(None);
	};
	let Some(table) = nodes.find(&alias) else { return Ok(None) };
	Ok(fetch_node(ctx, cfg, table, &identifiers).await.map(|row| (row, table.clone())))
}

#[cfg(test)]
mod tests {
	use crate::schema::testing::Scratch;

	/// A lookup by the key of a `char(n)` column, and by the `nodeId` that is made of it. The key
	/// was cast to `character`, which is `character(1)`: only a one-character key could be found.
	#[tokio::test]
	async fn a_key_of_a_fixed_length_type_is_found() {
		let ddl = "CREATE TABLE {s}.codes (id char(5) PRIMARY KEY, n int); \
			INSERT INTO {s}.codes VALUES ('ab', 1), ('abcde', 2), ('x', 3); \
			CREATE TABLE {s}.flags (id bit(8) PRIMARY KEY, n int); \
			INSERT INTO {s}.flags VALUES (B'10100000', 7);";
		let Some(scratch) = Scratch::create("fixedkey", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let node_id =
			scratch.query(&schema, r#"{ codes(first: 5) { nodes { id nodeId } } }"#).await;
		let ids = node_id["data"]["codes"]["nodes"].as_array().expect("rows").clone();
		let ab = ids
			.iter()
			.find(|n| n["id"].as_str().is_some_and(|id| id.trim() == "ab"))
			.unwrap();
		let by_key = scratch.query(&schema, r#"{ ab: code(id: "ab") { n } abcde: code(id: "abcde") { n } x: code(id: "x") { n } flag: flag(id: "10100000") { n } }"#).await;
		let by_node_id = scratch
			.query(&schema, &format!(r#"{{ codeByNodeId(nodeId: {}) {{ n }} }}"#, ab["nodeId"]))
			.await;
		scratch.remove().await;
		let data = &by_key["data"];
		assert_eq!(
			(&data["ab"]["n"], &data["abcde"]["n"], &data["x"]["n"], &data["flag"]["n"]),
			(
				&serde_json::json!(1),
				&serde_json::json!(2),
				&serde_json::json!(3),
				&serde_json::json!(7)
			),
			"{by_key}"
		);
		assert_eq!(by_node_id["data"]["codeByNodeId"]["n"], 1, "{by_node_id}");
	}
}
