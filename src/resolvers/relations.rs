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

//! Relation resolvers — foreign keys followed in either direction.
//!
//! - [`resolve_forward_relation`] — a field for each outgoing foreign key: one record of the
//!   referenced table.
//! - [`resolve_backward_single`] — the single record of a unique foreign key that points at this
//!   table.
//! - [`resolve_backward_relation`] and [`resolve_many_to_many`] — the records that reference this
//!   one, and the records of a table reached through a junction table, as connections. Both are the
//!   connection engine of [`super::connection`] over the rows that belong to the parent; the
//!   standard connection arguments therefore behave exactly as they do on a root field.

use std::{collections::HashMap, sync::Arc};

use async_graphql::{dataloader::DataLoader, dynamic::ResolverContext};
use serde_json::Value;
use tokio_postgres::types::ToSql;
use tracing::trace;

use crate::{
	config::Config,
	introspection::model::TableInfo,
	resolvers::{
		connection::{ConnectionSource, Fixed, RowSource, qualified, resolve_connection},
		dataloader::{RelationKey, RelationLoader},
	},
	sql::{
		filter::FilterContext,
		height::Height,
		ordering::OrderItem,
		values::{json_to_pg_params, row_to_json, select_list, table_info},
	},
};

/// Resolve a forward relation (FK → single parent record).
/// Returns a plain `serde_json::Value` for nested field resolution.
///
/// A historical foreign table is read at the height the parent entity was read at (the
/// `_block_height` it carries); with none, only the latest version is returned.
pub async fn resolve_forward_relation(
	ctx: &ResolverContext<'_>,
	foreign_table: &str,
	fk_column: &str,
	foreign_column: &str,
	foreign_is_historical: bool,
	foreign_columns: &[String],
	foreign_fk_fields: &HashMap<String, String>,
) -> async_graphql::Result<Option<Value>> {
	let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
	let fk_val = match parent.get(fk_column) {
		Some(v) if !v.is_null() => v.clone(),
		_ => return Ok(None),
	};

	let schema = ctx
		.data::<String>()
		.map_err(|_| async_graphql::Error::new("Missing schema name in context"))?
		.clone();

	let loader = ctx
		.data::<DataLoader<RelationLoader>>()
		.map_err(|_| async_graphql::Error::new("Missing DataLoader in context"))?;

	// Collect requested columns from the GraphQL selection set, ensuring `id` is always
	// included.  The selection set yields GraphQL field names while `foreign_columns` holds SQL
	// column names, so each field is turned into its column the way the connection resolvers do:
	// comparing the two directly would silently drop every multi-word column from the SELECT and
	// resolve its field to null, and so would inflecting the column name here, which leaves out
	// the underscore that a column starting with a digit gets in its field name.
	let foreign = table_info(ctx, foreign_table)?;
	let requested: std::collections::HashSet<String> =
		ctx.field().selection_set().map(|field| field.name().to_string()).collect();
	let mut columns: Vec<String> = requested
		.iter()
		.filter_map(|field| foreign.column_for_field(field))
		.map(|col| col.name.clone())
		.collect();
	// A nested forward relation resolves off the FK column, not the relation field name,
	// so pull in the column backing any requested relation.
	for (field, col) in foreign_fk_fields {
		if requested.contains(field) && !columns.contains(col) {
			columns.push(col.clone());
		}
	}
	// The column the foreign key references identifies the row; `_id` is what `nodeId` is made of.
	for col in [foreign_column, "id", "_id"] {
		if foreign_columns.iter().any(|c| c == col) && !columns.iter().any(|c| c == col) {
			columns.push(col.to_string());
		}
	}
	columns.sort();

	let key = RelationKey {
		id: value_text(&fk_val),
		schema,
		table: foreign_table.to_string(),
		key_column: foreign_column.to_string(),
		select: select_list(foreign, Some(&columns), "t"),
		is_historical: foreign_is_historical,
		block_height: Height::of_entity(parent),
	};

	let result = loader.load_one(key).await?;
	Ok(result)
}

/// Resolve a backward one-to-one relation (unique FK → single child record).
pub async fn resolve_backward_single(
	ctx: &ResolverContext<'_>,
	child_table: &str,
	fk_column: &str,
	parent_column: &str,
	child_is_historical: bool,
) -> async_graphql::Result<Option<Value>> {
	let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
	let parent_id = match parent.get(parent_column) {
		Some(v) if !v.is_null() => v.clone(),
		_ => return Ok(None),
	};

	let inherited = Height::of_entity(parent);
	let schema = ctx
		.data::<String>()
		.map_err(|_| async_graphql::Error::new("Missing schema name in context"))?
		.clone();

	let mut params: Vec<Value> = vec![Value::String(value_text(&parent_id))];
	let mut where_parts = vec![format!("t.{} = $1", quote(fk_column))];
	if child_is_historical {
		let height = inherited.clone().unwrap_or_else(Height::latest);
		let at = height.sql(|raw| {
			params.push(raw);
			format!("${}", params.len())
		});
		where_parts.push(format!("t._block_range @> {at}"));
	}

	let where_clause = format!("WHERE {}", where_parts.join(" AND "));
	let order = if child_is_historical { "ORDER BY t._id ASC" } else { "" };
	let select = select_list(table_info(ctx, child_table)?, None, "t");
	let sql = format!(
		"SELECT {select} FROM {} AS t {where_clause} {order} LIMIT 1",
		qualified(&schema, child_table)
	);

	let req_client = ctx
		.data::<std::sync::Arc<crate::db::RequestClient>>()
		.map_err(|_| async_graphql::Error::new("Missing RequestClient in context"))?;
	let pg_params = json_to_pg_params(&params);
	let pg_refs: Vec<&(dyn ToSql + Sync)> =
		pg_params.iter().map(|p| p.as_ref() as &(dyn ToSql + Sync)).collect();

	trace!(sql = %sql, "Executing backward single relation query");
	let rows = req_client.query(&sql, &pg_refs).await.map_err(super::pg_to_gql_error)?;
	Ok(rows.first().map(|row| {
		let mut node = row_to_json(row);
		if let Some(height) = &inherited {
			height.stamp(&mut node);
		}
		node
	}))
}

/// A foreign key that points at the table of the parent entity.
pub struct BackwardRelation {
	/// The table that holds the foreign key: the rows of the connection.
	pub child: Arc<TableInfo>,
	pub fk_column: String,
	/// The column of the parent that the foreign key references.
	pub parent_column: String,
	pub child_is_historical: bool,
	pub orders: Arc<HashMap<String, OrderItem>>,
	/// The relation fields of the child and the columns they read.
	pub relation_keys: Arc<HashMap<String, String>>,
}

/// Resolve a backward relation: the child rows whose foreign key is the parent's.
///
/// The rows are read at the height of the parent (`_block_height`) when it has one. Any
/// failure surfaces as the failure of the field, as every nested read is part of the
/// root field's query in PostGraphile.
pub async fn resolve_backward_relation(
	ctx: &ResolverContext<'_>,
	relation: &BackwardRelation,
	cfg: &Config,
	filter_ctx: &FilterContext,
) -> async_graphql::Result<Value> {
	let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
	// A parent without the key matches no row: `fk = NULL`.
	let key = parent.get(&relation.parent_column).map_or(Value::Null, value_param);
	let source = ConnectionSource {
		table: &relation.child,
		is_historical: relation.child_is_historical,
		rows: RowSource::Table,
		fixed: vec![Fixed {
			sql: format!("t.{} = {{}}", quote(&relation.fk_column)),
			params: vec![key],
		}],
		inherited: Height::of_entity(parent),
		orders: &relation.orders,
		relation_keys: &relation.relation_keys,
		edge_extras: vec![],
		extra_columns: vec![],
	};
	resolve_connection(ctx, source, cfg, filter_ctx).await
}

/// A table reached from the parent through a junction table:
/// `parent ← junction → right`.
pub struct ManyToMany {
	pub junction: Arc<TableInfo>,
	/// The column of the parent that the junction references.
	pub parent_column: String,
	/// The junction column that references the parent.
	pub to_left: String,
	/// The junction column that references the right table.
	pub to_right: String,
	/// The column of the right table that the junction references.
	pub right_column: String,
	pub right: Arc<TableInfo>,
	pub right_is_historical: bool,
	pub orders: Arc<HashMap<String, OrderItem>>,
	pub relation_keys: Arc<HashMap<String, String>>,
	/// The fields of an edge that are columns of the one junction row between its nodes
	/// (field → column); empty when the edge reads the junction rows as a connection.
	pub edge_columns: HashMap<String, String>,
}

/// Name of the edge value that carries the parent's key, for the fields of the edge that
/// read the junction rows.
pub const EDGE_LEFT_KEY: &str = "_left_key";

/// Resolve a many-to-many relation: the rows of the right table that some junction row
/// links to the parent.
///
/// The junction rows are not read at the height; the right table is
/// (`PgManyToManyRelationPlugin.js`).
pub async fn resolve_many_to_many(
	ctx: &ResolverContext<'_>,
	relation: &ManyToMany,
	cfg: &Config,
	filter_ctx: &FilterContext,
) -> async_graphql::Result<Value> {
	let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
	let key = parent.get(&relation.parent_column).map_or(Value::Null, value_param);
	let junction = qualified(&cfg.name, &relation.junction.name);
	let source = ConnectionSource {
		table: &relation.right,
		is_historical: relation.right_is_historical,
		rows: RowSource::Table,
		fixed: vec![Fixed {
			sql: format!(
				"t.{right} IN (SELECT j.{to_right} FROM {junction} j WHERE j.{to_left} = {{}})",
				right = quote(&relation.right_column),
				to_right = quote(&relation.to_right),
				to_left = quote(&relation.to_left),
			),
			params: vec![key.clone()],
		}],
		inherited: Height::of_entity(parent),
		orders: &relation.orders,
		relation_keys: &relation.relation_keys,
		edge_extras: vec![(EDGE_LEFT_KEY.to_string(), key.clone())],
		extra_columns: vec![relation.right_column.clone()],
	};
	let mut connection = resolve_connection(ctx, source, cfg, filter_ctx).await?;
	if !relation.edge_columns.is_empty() {
		add_junction_columns(ctx, relation, &key, &mut connection, cfg).await?;
	}
	Ok(connection)
}

/// Read the junction row between each edge's node and the parent, for the columns the
/// edges selected. There is at most one such row: the junction is unique on the two keys.
async fn add_junction_columns(
	ctx: &ResolverContext<'_>,
	relation: &ManyToMany,
	left_key: &Value,
	connection: &mut Value,
	cfg: &Config,
) -> async_graphql::Result<()> {
	let selected: Vec<(&String, &String)> = relation
		.edge_columns
		.iter()
		.filter(|(field, _)| {
			ctx.field()
				.selection_set()
				.filter(|f| f.name() == "edges")
				.any(|edges| edges.selection_set().any(|f| f.name() == field.as_str()))
		})
		.collect();
	let Some(edges) = connection.get_mut("edges").and_then(Value::as_array_mut) else {
		return Ok(());
	};
	if selected.is_empty() || edges.is_empty() {
		return Ok(());
	}

	let columns: Vec<String> = selected.iter().map(|(_, column)| (*column).clone()).collect();
	let select = select_list(&relation.junction, Some(&columns), "j");
	let right_keys: Vec<Value> = edges
		.iter()
		.map(|edge| {
			edge.pointer(&format!("/node/{}", relation.right_column))
				.map_or(Value::Null, value_param)
		})
		.collect();
	let sql = format!(
		"SELECT {select}, j.{to_right}::text AS \"__right\" FROM {junction} j WHERE j.{to_left} = $1 AND j.{to_right}::text = ANY($2::text[])",
		junction = qualified(&cfg.name, &relation.junction.name),
		to_right = quote(&relation.to_right),
		to_left = quote(&relation.to_left),
	);
	let keys = Value::Array(right_keys.iter().filter(|k| !k.is_null()).cloned().collect());
	let params = json_to_pg_params(&[left_key.clone(), array_param(&keys)]);
	let refs: Vec<&(dyn ToSql + Sync)> =
		params.iter().map(|p| p.as_ref() as &(dyn ToSql + Sync)).collect();
	let client = ctx
		.data::<std::sync::Arc<crate::db::RequestClient>>()
		.map_err(|_| async_graphql::Error::new("Missing RequestClient in context"))?;
	let rows = client.query(&sql, &refs).await.map_err(super::pg_to_gql_error)?;
	let by_right: HashMap<String, Value> = rows
		.iter()
		.filter_map(|row| {
			let mut value = row_to_json(row);
			let right = value.as_object_mut()?.remove("__right")?;
			Some((right.as_str()?.to_string(), value))
		})
		.collect();
	for (edge, key) in edges.iter_mut().zip(&right_keys) {
		let Some(junction_row) = key.as_str().and_then(|k| by_right.get(k)) else { continue };
		for (field, column) in &selected {
			edge[field.as_str()] =
				junction_row.get(column.as_str()).cloned().unwrap_or(Value::Null);
		}
	}
	Ok(())
}

/// A JSON array as the text of a PostgreSQL array of text.
pub(super) fn array_param(values: &Value) -> Value {
	let items = values.as_array().map(Vec::as_slice).unwrap_or(&[]);
	let escaped: Vec<String> = items
		.iter()
		.map(|v| format!("\"{}\"", value_text(v).replace('\\', "\\\\").replace('"', "\\\"")))
		.collect();
	Value::String(format!("{{{}}}", escaped.join(",")))
}

/// The junction rows between the node of an edge and the parent of the connection
/// (the field of an edge when several junction rows may link the same two rows).
pub struct EdgeJunction {
	pub junction: Arc<TableInfo>,
	/// The junction column that references the node.
	pub to_right: String,
	/// The column of the node's table that the junction references.
	pub right_column: String,
	/// The junction column that references the parent of the connection.
	pub to_left: String,
	pub junction_is_historical: bool,
	pub orders: Arc<HashMap<String, OrderItem>>,
	pub relation_keys: Arc<HashMap<String, String>>,
}

pub async fn resolve_edge_junction(
	ctx: &ResolverContext<'_>,
	relation: &EdgeJunction,
	cfg: &Config,
	filter_ctx: &FilterContext,
) -> async_graphql::Result<Value> {
	let edge = ctx.parent_value.try_downcast_ref::<Value>()?;
	let node = edge.get("node");
	let right = node
		.and_then(|n| n.get(&relation.right_column))
		.map_or(Value::Null, value_param);
	let left = edge.get(EDGE_LEFT_KEY).map_or(Value::Null, value_param);
	let source = ConnectionSource {
		table: &relation.junction,
		is_historical: relation.junction_is_historical,
		rows: RowSource::Table,
		fixed: vec![
			Fixed { sql: format!("t.{} = {{}}", quote(&relation.to_right)), params: vec![right] },
			Fixed { sql: format!("t.{} = {{}}", quote(&relation.to_left)), params: vec![left] },
		],
		inherited: node.and_then(Height::of_entity),
		orders: &relation.orders,
		relation_keys: &relation.relation_keys,
		edge_extras: vec![],
		extra_columns: vec![],
	};
	resolve_connection(ctx, source, cfg, filter_ctx).await
}

/// A column value as the text PostgreSQL parses.
fn value_text(value: &Value) -> String {
	match value {
		Value::String(s) => s.clone(),
		other => other.to_string(),
	}
}

/// A column value as a parameter: text, so PostgreSQL reads it as the type of the column
/// it is compared with.
fn value_param(value: &Value) -> Value {
	match value {
		Value::Null => Value::Null,
		other => Value::String(value_text(other)),
	}
}

pub(super) fn quote(name: &str) -> String {
	format!("\"{}\"", name.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use axum::http::Method;
	use serde_json::{Value, json};

	use crate::{
		db::pool::{database_pool, test_admin},
		pipeline::apollo::{ApqCache, Ctx, run_http_query},
		schema::testing::database_schema,
	};

	/// A column whose name starts with a digit has a field with an underscore in front. A forward
	/// relation looked its columns up by inflecting their names, left that one out of the
	/// statement, and answered `null` for it (an error when it is not nullable).
	#[tokio::test]
	async fn a_forward_relation_reads_a_column_whose_name_starts_with_a_digit() {
		let Some(pool) = database_pool(2).await else { return };
		let pool = Arc::new(pool);
		let name = format!("omni_digits_{}", std::process::id());
		let admin = test_admin().await;
		admin
			.batch_execute(&format!(
				"DROP SCHEMA IF EXISTS {name} CASCADE; CREATE SCHEMA {name}; \
				 CREATE TABLE {name}.owners (id text PRIMARY KEY, \"2nd_name\" text NOT NULL); \
				 CREATE TABLE {name}.pets (id text PRIMARY KEY, \
				   owner_id text NOT NULL REFERENCES {name}.owners (id)); \
				 INSERT INTO {name}.owners VALUES ('o1', 'Second'); \
				 INSERT INTO {name}.pets VALUES ('p1', 'o1');"
			))
			.await
			.unwrap();
		let result = async {
			let (schema, cfg) = database_schema(&pool, &name, &[]).await?;
			let apq = ApqCache::default();
			let ctx = Ctx { schema, cfg: &cfg, pool: Some(&pool), apq: &apq };
			let run = |query: &str| {
				let body = json!({ "query": query });
				let ctx = &ctx;
				async move {
					let reply = run_http_query(ctx, &Method::POST, body).await;
					serde_json::from_str::<Value>(&reply.body).unwrap()
				}
			};
			let fields = run(r#"{ __type(name: "Owner") { fields { name } } }"#).await;
			let field = fields["data"]["__type"]["fields"]
				.as_array()
				.unwrap()
				.iter()
				.filter_map(|f| f["name"].as_str())
				.find(|name| name.starts_with('_'))
				.expect("a field for the column that starts with a digit")
				.to_string();
			Some((
				field.clone(),
				run(&format!("{{ pets {{ nodes {{ owner {{ id {field} }} }} }} }}")).await,
			))
		}
		.await;
		admin.batch_execute(&format!("DROP SCHEMA {name} CASCADE")).await.unwrap();
		let Some((field, answer)) = result else { return };
		assert_eq!(
			answer["data"]["pets"]["nodes"][0]["owner"],
			json!({ "id": "o1", field: "Second" }),
			"{answer}"
		);
	}
}
