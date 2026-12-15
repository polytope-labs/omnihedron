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
//!
//! None of them reads the database for its parent row alone. Each describes the statement for one
//! parent, which reads the key of the parent as a value (see [`parent_value`]), and the dataloader
//! runs it once for all the parents of a page.

use std::{collections::HashMap, sync::Arc};

use async_graphql::dynamic::ResolverContext;
use serde_json::Value;

use crate::{
	config::Config,
	introspection::model::TableInfo,
	resolvers::{
		connection::{ConnectionSource, Fixed, RowSource, resolve_connection},
		dataloader::{ParentStatement, Reads, load, load_many, parent_value, row_json},
	},
	sql::{
		filter::FilterContext,
		height::Height,
		ordering::OrderItem,
		qualified, quote,
		values::{select_list, table_info},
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
	foreign_keys: &HashMap<String, String>,
) -> async_graphql::Result<Option<Value>> {
	let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
	let fk_val = match key_of(parent, fk_column)? {
		Value::Null => return Ok(None),
		value => value,
	};

	let schema = ctx
		.data::<String>()
		.map_err(|_| async_graphql::Error::new("Missing schema name in context"))?
		.clone();

	// Collect requested columns from the GraphQL selection set, ensuring `id` is always
	// included.  The selection set yields GraphQL field names while the table's columns are SQL
	// names, so each field is turned into its column the way the connection resolvers do:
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
	// A relation selected on the related row reads a column of it, not the relation field name,
	// so pull in the column behind any requested relation.
	for (field, col) in foreign_keys {
		if requested.contains(field) && !columns.contains(col) {
			columns.push(col.clone());
		}
	}
	// The column the foreign key references identifies the row; `_id` is what `nodeId` is made of.
	for col in [foreign_column, "id", "_id"] {
		if foreign.column_even_if_hidden(col).is_some() && !columns.iter().any(|c| c == col) {
			columns.push(col.to_string());
		}
	}
	columns.sort();

	let mut params: Vec<Value> = Vec::new();
	let mut conditions = vec![format!(
		"t.{} = {}",
		quote(foreign_column),
		parent_value(1, &column_type(foreign, foreign_column)?)
	)];
	// The row is read at the height of its parent, the latest one when the parent has none. The
	// value reaches PostgreSQL as the client sent it, so an invalid one is a database error, as in
	// PostGraphile.
	let inherited = Height::of_entity(parent);
	if foreign_is_historical {
		let height = inherited.clone().unwrap_or_else(Height::latest);
		let at = height.sql(|raw| {
			params.push(raw);
			format!("${}", params.len())
		});
		conditions.push(format!("t._block_range @> {at}"));
	}
	// Only historical tables have the `_id` column to order versions by.
	let order = if foreign_is_historical { " ORDER BY t._id ASC" } else { "" };
	let sql = format!(
		"SELECT {} FROM {} AS t WHERE {}{order}",
		select_list(foreign, Some(&columns), "t"),
		qualified(&schema, foreign_table),
		conditions.join(" AND ")
	);

	let values = vec![parent_text(&fk_val)];
	let rows = load(ctx, ParentStatement { sql, params, values, reads: Reads::OneRow }).await?;
	// Of several rows that match, the last one wins.
	Ok(rows.last().map(|row| {
		let mut node = row_json(row);
		// Propagate the height for nested relations.
		if let Some(height) = &inherited {
			height.stamp(&mut node);
		}
		node
	}))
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
	let parent_id = match key_of(parent, parent_column)? {
		Value::Null => return Ok(None),
		value => value,
	};

	let inherited = Height::of_entity(parent);
	let schema = ctx
		.data::<String>()
		.map_err(|_| async_graphql::Error::new("Missing schema name in context"))?
		.clone();

	let child = table_info(ctx, child_table)?;
	let mut params: Vec<Value> = Vec::new();
	let mut conditions = vec![format!(
		"t.{} = {}",
		quote(fk_column),
		parent_value(1, &column_type(child, fk_column)?)
	)];
	if child_is_historical {
		let height = inherited.clone().unwrap_or_else(Height::latest);
		let at = height.sql(|raw| {
			params.push(raw);
			format!("${}", params.len())
		});
		conditions.push(format!("t._block_range @> {at}"));
	}

	let order = if child_is_historical { " ORDER BY t._id ASC" } else { "" };
	let sql = format!(
		"SELECT {} FROM {} AS t WHERE {}{order} LIMIT 1",
		select_list(child, None, "t"),
		qualified(&schema, child_table),
		conditions.join(" AND ")
	);

	let values = vec![parent_text(&parent_id)];
	let rows = load(ctx, ParentStatement { sql, params, values, reads: Reads::OneRow }).await?;
	Ok(rows.first().map(|row| {
		let mut node = row_json(row);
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
/// The rows are read at the height of the parent (`_block_height`) when it has one. The key of the
/// parent is a value the statements read, so the same statements serve every parent of a page, and
/// the dataloader runs them once for all of them. Any failure surfaces as the failure of the
/// field, as every nested read is part of the root field's query in PostGraphile.
pub async fn resolve_backward_relation(
	ctx: &ResolverContext<'_>,
	relation: &BackwardRelation,
	cfg: &Config,
	filter_ctx: &FilterContext,
) -> async_graphql::Result<Value> {
	let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
	// A parent whose key is NULL matches no row: `fk = NULL`.
	let key = value_param(&key_of(parent, &relation.parent_column)?);
	let source = ConnectionSource {
		table: &relation.child,
		is_historical: relation.child_is_historical,
		rows: RowSource::Table,
		fixed: vec![Fixed {
			sql: format!("t.{} = {{}}", quote(&relation.fk_column)),
			values: vec![(key, column_type(&relation.child, &relation.fk_column)?)],
		}],
		inherited: Height::of_entity(parent),
		orders: &relation.orders,
		relation_keys: &relation.relation_keys,
		edge_extras: vec![],
		extra_columns: vec![],
		nested: true,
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
	let key = value_param(&key_of(parent, &relation.parent_column)?);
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
			values: vec![(key.clone(), column_type(&relation.junction, &relation.to_left)?)],
		}],
		inherited: Height::of_entity(parent),
		orders: &relation.orders,
		relation_keys: &relation.relation_keys,
		edge_extras: vec![(EDGE_LEFT_KEY.to_string(), key.clone())],
		extra_columns: vec![relation.right_column.clone()],
		nested: true,
	};
	let mut connection = resolve_connection(ctx, source, cfg, filter_ctx).await?;
	if !relation.edge_columns.is_empty() {
		add_junction_columns(ctx, relation, &key, &mut connection, cfg).await?;
	}
	Ok(connection)
}

/// Read the junction row between each edge's node and the parent, for the columns the
/// edges selected. There is at most one such row: the junction is unique on the two keys.
///
/// Each edge asks for its row alone, and the dataloader runs the statements of every edge of every
/// parent of the page as one.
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
	// Both keys are read as the type of the junction's column they are compared with: a row is
	// found by the equality of that type, and not by the text of the node's value, which differs
	// for equal values (a `timestamptz` is `to_json` text there and `::text` here).
	let sql = format!(
		"SELECT {} FROM {} j WHERE j.{} = {} AND j.{} = {}",
		select_list(&relation.junction, Some(&columns), "j"),
		qualified(&cfg.name, &relation.junction.name),
		quote(&relation.to_left),
		parent_value(1, &column_type(&relation.junction, &relation.to_left)?),
		quote(&relation.to_right),
		parent_value(2, &column_type(&relation.junction, &relation.to_right)?),
	);
	// The statement of each edge that has a node with a key.
	let statements: Vec<(usize, ParentStatement)> = edges
		.iter()
		.enumerate()
		.filter_map(|(position, edge)| {
			let key = edge
				.pointer(&format!("/node/{}", relation.right_column))
				.filter(|key| !key.is_null())?;
			let values = vec![parent_text(left_key), parent_text(key)];
			let statement =
				ParentStatement { sql: sql.clone(), params: vec![], values, reads: Reads::OneRow };
			Some((position, statement))
		})
		.collect();
	if statements.is_empty() {
		return Ok(());
	}
	let found = load_many(ctx, statements.iter().map(|(_, statement)| statement.clone())).await?;
	for (position, statement) in &statements {
		let Some(row) = found.get(statement).and_then(|rows| rows.first()) else { continue };
		let junction_row = row_json(row);
		for (field, column) in &selected {
			edges[*position][field.as_str()] =
				junction_row.get(column.as_str()).cloned().unwrap_or(Value::Null);
		}
	}
	Ok(())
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
	let right = match node {
		Some(node) => value_param(&key_of(node, &relation.right_column)?),
		None => Value::Null,
	};
	let left = edge.get(EDGE_LEFT_KEY).map_or(Value::Null, value_param);
	let source = ConnectionSource {
		table: &relation.junction,
		is_historical: relation.junction_is_historical,
		rows: RowSource::Table,
		fixed: vec![
			Fixed {
				sql: format!("t.{} = {{}}", quote(&relation.to_right)),
				values: vec![(right, column_type(&relation.junction, &relation.to_right)?)],
			},
			Fixed {
				sql: format!("t.{} = {{}}", quote(&relation.to_left)),
				values: vec![(left, column_type(&relation.junction, &relation.to_left)?)],
			},
		],
		inherited: node.and_then(Height::of_entity),
		orders: &relation.orders,
		relation_keys: &relation.relation_keys,
		edge_extras: vec![],
		extra_columns: vec![],
		nested: true,
	};
	resolve_connection(ctx, source, cfg, filter_ctx).await
}

/// The column of `row` that a relation reads its key from, NULL included. A row that does not carry
/// the column was read without it, which is a mistake of the service and not an empty relation:
/// reading it as NULL would leave the relation empty for every row, and say nothing.
fn key_of(row: &Value, column: &str) -> async_graphql::Result<Value> {
	row.get(column).cloned().ok_or_else(|| {
		async_graphql::Error::new(format!(
			"internal: the row has no `{column}` to read a relation by"
		))
	})
}

/// A column value as the text PostgreSQL parses.
fn value_text(value: &Value) -> String {
	match value {
		Value::String(s) => s.clone(),
		other => other.to_string(),
	}
}

/// A column value as a value of the parent that a statement reads (see [`parent_value`]): text,
/// so PostgreSQL reads it as the type of the column it is compared with, and `None` for `NULL`.
pub(super) fn parent_text(value: &Value) -> Option<String> {
	match value {
		Value::Null => None,
		other => Some(value_text(other)),
	}
}

/// A column value as a parameter, as [`parent_text`] says it.
fn value_param(value: &Value) -> Value {
	parent_text(value).map_or(Value::Null, Value::String)
}

/// The type that a value of the parent is cast to when it is compared with the column `name` of
/// `table`, as SQL: the column's type without a modifier that would cut the key (`char(5)`), and
/// a domain as the type it is over (see `ColumnInfo::key_type`).
fn column_type(table: &TableInfo, name: &str) -> async_graphql::Result<String> {
	table
		.column_even_if_hidden(name)
		.map(|column| column.key_type.clone())
		.ok_or_else(|| async_graphql::Error::new(format!("Unknown column: {name}")))
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	/// Rows are matched to keys by what PostgreSQL says is equal. The text of two equal values is
	/// not always the same text: `1.0` and `1.00` are one `numeric`, and a `timestamptz` is
	/// written with a `T` by `to_json` and with a space by `::text`. A forward relation and the
	/// columns of a junction row found the row and then threw it away, and answered `null`.
	#[tokio::test]
	async fn a_row_is_found_by_the_equality_of_its_key_and_not_by_its_text() {
		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}.accounts (id numeric(10, 2) PRIMARY KEY, name text); \
			CREATE TABLE {s}.entries (id text PRIMARY KEY, \
			  account_id numeric(5, 1) NOT NULL REFERENCES {s}.accounts (id)); \
			CREATE TABLE {s}.moments (at timestamptz PRIMARY KEY); \
			CREATE TABLE {s}.owners (id text PRIMARY KEY); \
			CREATE TABLE {s}.owner_moments (owner_id text NOT NULL REFERENCES {s}.owners (id), \
			  moment_at timestamptz NOT NULL REFERENCES {s}.moments (at), note text, \
			  PRIMARY KEY (owner_id, moment_at)); \
			INSERT INTO {s}.accounts VALUES (1.00, 'one'), (2.50, 'two and a half'); \
			INSERT INTO {s}.entries VALUES ('e1', 1.0), ('e2', 2.5), ('e3', 2.5); \
			INSERT INTO {s}.moments VALUES ('2026-01-02 03:04:05.5+00'), ('2026-02-03 04:05:06+00'); \
			INSERT INTO {s}.owners VALUES ('o1'); \
			INSERT INTO {s}.owner_moments VALUES ('o1', '2026-01-02 03:04:05.5+00', 'first'), \
			  ('o1', '2026-02-03 04:05:06+00', 'second');";
		let Some(scratch) = Scratch::create("equal", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;

		let answer = scratch
			.query(&schema, "{ entries(orderBy: ID_ASC) { nodes { id account { name } } } }")
			.await;
		let names: Vec<&serde_json::Value> = answer["data"]["entries"]["nodes"]
			.as_array()
			.unwrap_or_else(|| panic!("{answer}"))
			.iter()
			.map(|node| &node["account"]["name"])
			.collect();
		assert_eq!(
			names,
			[&json!("one"), &json!("two and a half"), &json!("two and a half")],
			"{answer}"
		);

		let answer = scratch
			.query(
				&schema,
				"{ owners { nodes { momentsByOwnerMomentOwnerIdAndMomentAt(orderBy: AT_ASC) { \
				 edges { note } } } } }",
			)
			.await;
		assert_eq!(
			answer["data"]["owners"]["nodes"][0]["momentsByOwnerMomentOwnerIdAndMomentAt"]["edges"],
			json!([{ "note": "first" }, { "note": "second" }]),
			"{answer}"
		);
		scratch.remove().await;
	}

	/// A relation reads its key from the row of its parent, and a row only carries the columns
	/// that were selected. A key that is neither the primary key nor `id` (here `code` and `slug`,
	/// which the foreign keys reference) was not selected for a relation that no map named: the
	/// connection that sits beside a one-to-one field, a many-to-many field, and any relation under
	/// a row that a forward relation loaded. The key read as NULL, and the relation was empty.
	#[tokio::test]
	async fn a_relation_gets_the_key_it_reads_whatever_is_selected() {
		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}.parents (id text PRIMARY KEY, code text NOT NULL UNIQUE, \
			  slug text NOT NULL UNIQUE); \
			CREATE TABLE {s}.tags (id text PRIMARY KEY); \
			CREATE TABLE {s}.kids (id text PRIMARY KEY, \
			  parent_code text NOT NULL UNIQUE REFERENCES {s}.parents (code)); \
			CREATE TABLE {s}.parent_tags (parent_code text NOT NULL REFERENCES {s}.parents (code), \
			  tag_id text NOT NULL REFERENCES {s}.tags (id), PRIMARY KEY (parent_code, tag_id)); \
			CREATE TABLE {s}.pets (id text PRIMARY KEY, \
			  owner_code text NOT NULL REFERENCES {s}.parents (code)); \
			CREATE TABLE {s}.badges (id text PRIMARY KEY, \
			  parent_slug text NOT NULL REFERENCES {s}.parents (slug)); \
			INSERT INTO {s}.parents VALUES ('p1', 'c1', 's1'), ('p2', 'c2', 's2'); \
			INSERT INTO {s}.tags VALUES ('t1'), ('t2'); \
			INSERT INTO {s}.kids VALUES ('k1', 'c1'); \
			INSERT INTO {s}.parent_tags VALUES ('c1', 't1'), ('c1', 't2'); \
			INSERT INTO {s}.pets VALUES ('x1', 'c1'), ('x2', 'c1'); \
			INSERT INTO {s}.badges VALUES ('b1', 's1');";
		let Some(scratch) = Scratch::create("keys", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let ask = |field: &str| {
			let scratch = &scratch;
			let schema = &schema;
			let query = format!("{{ parents(orderBy: ID_ASC) {{ nodes {{ id {field} }} }} }}");
			async move {
				let answer = scratch.query(schema, &query).await;
				assert!(answer["errors"].is_null(), "{query}: {answer}");
				answer["data"]["parents"]["nodes"][0].clone()
			}
		};
		// Only `id` is selected beside the relation: the parent's `code` has to come along.
		assert_eq!(ask("kidByParentCode { id }").await["kidByParentCode"], json!({ "id": "k1" }));
		let kids = ask("kidsByParentCode { nodes { id } }").await;
		assert_eq!(kids["kidsByParentCode"]["nodes"], json!([{ "id": "k1" }]));
		let tags = ask("tagsByParentTagParentCodeAndTagId { nodes { id } }").await;
		assert_eq!(
			tags["tagsByParentTagParentCodeAndTagId"]["nodes"],
			json!([{ "id": "t1" }, { "id": "t2" }])
		);
		let pets = ask("petsByOwnerCode { nodes { id } }").await;
		assert_eq!(pets["petsByOwnerCode"]["nodes"], json!([{ "id": "x1" }, { "id": "x2" }]));

		// A row that a forward relation loaded has the key of the relation it references, `code`,
		// and not the `slug` that other relations read.
		let answer = scratch
			.query(
				&schema,
				"{ pets(orderBy: ID_ASC, first: 1) { nodes { parentByOwnerCode { id \
				 badgesByParentSlug { nodes { id } } kidsByParentCode { nodes { id } } } } } }",
			)
			.await;
		assert_eq!(
			answer["data"]["pets"]["nodes"][0]["parentByOwnerCode"],
			json!({ "id": "p1", "badgesByParentSlug": { "nodes": [{ "id": "b1" }] },
				"kidsByParentCode": { "nodes": [{ "id": "k1" }] } }),
			"{answer}"
		);
		scratch.remove().await;
	}

	use axum::http::Method;
	use serde_json::{Value, json};

	use crate::{
		db::pool::{database_pool, test_admin},
		pipeline::apollo::{ApqCache, Ctx, run_http_query},
		schema::testing::database_schema,
	};

	/// A column whose field is not its name made snake case (`"chainId"` is `chainId`, and the
	/// name `chain_id` turns back into another column). A forward relation looked its columns up by
	/// inflecting their names, left that one out of the statement, and answered `null` for it (an
	/// error when it is not nullable). (A column that starts with a digit is not exposed: its
	/// `orderBy` values would start with `__`.)
	#[tokio::test]
	async fn a_forward_relation_reads_a_column_whose_field_is_not_its_name() {
		let Some(pool) = database_pool(2).await else { return };
		let pool = Arc::new(pool);
		let name = format!("omni_digits_{}", std::process::id());
		let admin = test_admin().await;
		admin
			.batch_execute(&format!(
				"DROP SCHEMA IF EXISTS {name} CASCADE; CREATE SCHEMA {name}; \
				 CREATE TABLE {name}.owners (id text PRIMARY KEY, \"chainId\" text NOT NULL); \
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
			let body = json!({ "query": "{ pets { nodes { owner { id chainId } } } }" });
			let reply = run_http_query(&ctx, &Method::POST, body).await;
			Some(serde_json::from_str::<Value>(&reply.body).unwrap())
		}
		.await;
		admin.batch_execute(&format!("DROP SCHEMA {name} CASCADE")).await.unwrap();
		let Some(answer) = result else { return };
		assert_eq!(
			answer["data"]["pets"]["nodes"][0]["owner"],
			json!({ "id": "o1", "chainId": "Second" }),
			"{answer}"
		);
	}
}
