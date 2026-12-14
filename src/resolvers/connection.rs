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

//! The connection engine.
//!
//! [`resolve_connection`] answers every kind of connection field — root lists, backward
//! relations, many-to-many relations and full-text search — from one description of
//! where the rows come from ([`ConnectionSource`]) and the standard arguments (`filter`,
//! `orderBy`, `orderByNull`, `distinct`, `first`, `last`, `offset`, `after`, `before`,
//! the historical value). The SQL itself is written by [`crate::sql::builder`]; this
//! module reads the arguments and the selection, runs the statements and assembles the
//! `{Entity}Connection` value (nodes, edges, pageInfo, totalCount and the context of
//! `aggregates`).

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use async_graphql::dynamic::ResolverContext;
use serde_json::{Value, json};
use tokio_postgres::types::ToSql;

use super::{
	dataloader::{ParentStatement, Reads, Rows, load, parent_value, row_json},
	pg_to_gql_error,
	relations::parent_text,
};
use crate::{
	config::Config,
	db::RequestClient,
	introspection::model::TableInfo,
	schema::{filters::filter_argument, ordering::distinct_column},
	sql::{
		builder::{CURSOR_COLUMN, ConnectionQuery, Flag, PageLen, Params},
		filter::{FilterContext, build_filter_sql_at},
		height::Height,
		ordering::{KeyColumn, OrderItem, OrderingInput, build_ordering},
		pagination::{Page, RawArgs},
		qualified,
		values::{json_to_pg_params, select_list as value_select_list},
	},
};

/// Where the rows of a connection come from.
pub enum RowSource {
	/// The table itself.
	Table,
	/// A set-returning search function; `query` is its argument (`NULL` when the client
	/// gave none).
	Search { function: String, query: Option<String> },
}

/// A condition that always applies to the rows (for a relation: the key of the parent).
/// `sql` holds one `{}` per entry of `values`. The statements read them as values of the parent
/// (see [`parent_value`]), so that one statement serves every parent of a page.
pub struct Fixed {
	pub sql: String,
	/// A value of the parent, and the SQL type of the column it is compared with.
	pub values: Vec<(Value, String)>,
}

/// Everything that distinguishes one kind of connection from another.
pub struct ConnectionSource<'a> {
	/// The table of the rows.
	pub table: &'a TableInfo,
	/// The rows carry `_block_range`, so they are read at a height.
	pub is_historical: bool,
	pub rows: RowSource,
	pub fixed: Vec<Fixed>,
	/// The height the parent entity was read at. It wins over the field's own argument.
	pub inherited: Option<Height>,
	/// What each value of the `orderBy` enum means.
	pub orders: &'a HashMap<String, OrderItem>,
	/// Relation field → the column of this table that the relation reads, so a selected
	/// relation brings its key along.
	pub relation_keys: &'a HashMap<String, String>,
	/// Added to every edge, for the fields of an edge that need the parent (many-to-many).
	pub edge_extras: Vec<(String, Value)>,
	/// Columns the rows carry although no field selects them.
	pub extra_columns: Vec<String>,
	/// The connection is a field of a row, one for each parent, and not a field of the query. With
	/// no `first` or `last` it has `--query-limit` as its page size, in `--unsafe` mode too.
	pub nested: bool,
}

/// What the client asked a connection for.
struct Wants {
	nodes: bool,
	edges: bool,
	total: bool,
	has_next: bool,
	has_previous: bool,
	cursors: bool,
}

impl Wants {
	fn read(ctx: &ResolverContext<'_>) -> Self {
		let look = ctx.look_ahead();
		let page_info = look.field("pageInfo");
		let exists = |name: &str| page_info.field(name).exists();
		let (start, end) = (exists("startCursor"), exists("endCursor"));
		let edges = look.field("edges").exists();
		Wants {
			nodes: look.field("nodes").exists(),
			edges,
			total: look.field("totalCount").exists(),
			has_next: exists("hasNextPage"),
			has_previous: exists("hasPreviousPage"),
			cursors: edges || start || end,
		}
	}

	/// The rows are needed for the page itself or for what is derived from it.
	fn rows(&self) -> bool {
		self.nodes || self.edges || self.cursors || self.has_next || self.has_previous
	}
}

/// Answer a connection field.
pub async fn resolve_connection(
	ctx: &ResolverContext<'_>,
	src: ConnectionSource<'_>,
	cfg: &Config,
	filter_ctx: &FilterContext,
) -> async_graphql::Result<Value> {
	let table = src.table;
	let schema = &cfg.name;

	// ── Arguments ────────────────────────────────────────────────────────────
	let page = Page::new(
		RawArgs {
			first: int_arg(ctx, "first"),
			last: int_arg(ctx, "last"),
			offset: int_arg(ctx, "offset"),
			after: string_arg(ctx, "after"),
			before: string_arg(ctx, "before"),
		},
		// A connection of the query is unbounded in `--unsafe` mode, as in PostGraphile. One under
		// a parent row is a page, or the rows of every parent would be held at once.
		cfg.unsafe_mode && !src.nested,
		cfg.query_limit as i64,
	)
	.map_err(|e| async_graphql::Error::new(e.to_string()))?;

	let order_by = order_by_names(ctx)?;
	let items: Vec<&OrderItem> =
		order_by.iter().filter_map(|name| src.orders.get(name.as_str())).collect();
	let distinct = distinct_columns(ctx, table);
	// The rows of a search function are not ordered by their key: PostGraphile only adds the
	// key to the order of a table's own connections. A table with no primary key is ordered by a
	// unique key on columns that cannot be NULL when it has one (PostGraphile does not). A view,
	// say, is not ordered by anything it happens to have called `id`: nothing makes that unique,
	// and its cursors are row numbers, as PostGraphile's are.
	let primary_keys: Vec<KeyColumn> = match src.rows {
		RowSource::Table => table
			.order_key()
			.iter()
			.map(|key| {
				table.column_even_if_hidden(key).map_or_else(
					|| KeyColumn { name: key.clone(), wide: false, nullable: false },
					KeyColumn::of,
				)
			})
			.collect(),
		RowSource::Search { .. } => vec![],
	};
	let mut ordering = build_ordering(&OrderingInput {
		items,
		nulls_first: nulls_first(ctx),
		distinct: &distinct,
		primary_keys: &primary_keys,
		assume_unique: cfg.dictionary_optimisation,
	});

	// ── Rows, conditions and parameters ──────────────────────────────────────
	let mut params = Params::default();
	let mut base: Vec<String> = Vec::new();

	let height = if src.is_historical {
		let height =
			src.inherited.clone().or_else(|| height_arg(ctx)).unwrap_or_else(Height::latest);
		let placeholder = height.sql(|raw| params.push(raw));
		base.push(format!("t._block_range @> {placeholder}"));
		for term in &mut ordering.terms {
			term.expr = term.expr.replace("{H}", &placeholder);
		}
		Some(height)
	} else {
		// Below a historical parent the height still applies to what follows.
		src.inherited.clone()
	};

	let from = match &src.rows {
		RowSource::Table => qualified(schema, &table.name),
		RowSource::Search { function, query } => {
			let argument = params.push(query.clone().map_or(Value::Null, Value::String));
			format!("{}({argument})", qualified(schema, function))
		},
	};

	// The values of the parent that the statements read, and so what tells them from the
	// statements of the other parents. A `NULL` key matches no row, as `fk = NULL` does.
	let mut parent_values: Vec<Option<String>> = Vec::new();
	for fixed in &src.fixed {
		let mut sql = fixed.sql.clone();
		for (value, sql_type) in &fixed.values {
			parent_values.push(parent_text(value));
			sql = sql.replacen("{}", &parent_value(parent_values.len(), sql_type), 1);
		}
		base.push(sql);
	}

	if let Some(filter) = filter_argument(ctx)? {
		let mut offset = params.len();
		let raw_height = match &height {
			Some(Height::At(raw)) => Some(raw.as_str()),
			_ => None,
		};
		let (conditions, values) =
			build_filter_sql_at(&filter, &table.name, "t", &mut offset, filter_ctx, raw_height)?;
		base.extend(conditions);
		for value in values {
			params.push(value);
		}
	}

	let wants = Wants::read(ctx);
	let query = ConnectionQuery::new(
		from.clone(),
		base,
		params.into_vec(),
		select_list(ctx, table, src.relation_keys, &src.extra_columns),
		ordering,
		distinct.into_iter().map(|column| column.name).collect(),
		page,
	)
	.map_err(|e| async_graphql::Error::new(e.to_string()))?;

	// ── Statements ───────────────────────────────────────────────────────────
	let rows_statement = if wants.rows() {
		Some(
			query
				.rows(wants.cursors)
				.map_err(|e| async_graphql::Error::new(e.to_string()))?,
		)
	} else {
		None
	};
	let count_statement = wants.total.then(|| query.count());
	let (rows, total) = tokio::join!(
		async {
			match &rows_statement {
				Some((sql, params)) => run(ctx, sql, params, &parent_values).await.map(Some),
				None => Ok(None),
			}
		},
		async {
			match &count_statement {
				Some((sql, params)) => run(ctx, sql, params, &parent_values).await.map(Some),
				None => Ok(None),
			}
		},
	);
	let rows = rows?.unwrap_or_else(|| Rows::from([]));
	let total: i64 = total?.and_then(|rows| rows.first().map(|row| row.get(0))).unwrap_or(0);

	// ── Page info ────────────────────────────────────────────────────────────
	let flag = |flag: Result<Flag, anyhow::Error>| -> async_graphql::Result<Flag> {
		flag.map_err(|e| async_graphql::Error::new(e.to_string()))
	};
	// Each parent's page has a length of its own, which the statement of a flag reads from SQL,
	// as the last of the values of its parent.
	let mut flag_values = parent_values.clone();
	let rows_read = parent_value(flag_values.len() + 1, "bigint");
	let page_len = if parent_values.is_empty() {
		PageLen::Rows(rows.len())
	} else {
		flag_values.push(Some(rows.len().to_string()));
		PageLen::Sql(&rows_read)
	};
	let next = if wants.has_next { Some(flag(query.has_next_page(page_len))?) } else { None };
	let previous =
		if wants.has_previous { Some(flag(query.has_previous_page(page_len))?) } else { None };
	let (has_next, has_previous) =
		tokio::join!(answer(ctx, next, &flag_values), answer(ctx, previous, &flag_values),);
	let (has_next, has_previous) = (has_next?, has_previous?);

	// ── The value ────────────────────────────────────────────────────────────
	let flip = query.flipped();
	let mut entries: Vec<(Value, Option<String>)> = rows
		.iter()
		.map(|row| {
			let mut node = row_json(row);
			let cursor = node
				.as_object_mut()
				.and_then(|map| map.remove(CURSOR_COLUMN))
				.and_then(|raw| raw.as_str().map(|raw| query.cursor_of(raw)));
			if let Some(height) = &height {
				height.stamp(&mut node);
			}
			(node, cursor)
		})
		.collect();
	if flip {
		entries.reverse();
	}

	let start_cursor = entries.first().and_then(|(_, c)| c.clone());
	let end_cursor = entries.last().and_then(|(_, c)| c.clone());

	let mut nodes: Vec<Value> = Vec::new();
	let mut edges: Vec<Value> = Vec::new();
	for (node, cursor) in entries {
		if wants.edges {
			let mut edge = json!({ "cursor": cursor, "node": node });
			for (key, value) in &src.edge_extras {
				edge[key] = value.clone();
			}
			edges.push(edge);
			if wants.nodes {
				nodes.push(edges.last().unwrap()["node"].clone());
			}
		} else if wants.nodes {
			nodes.push(node);
		}
	}

	Ok(json!({
		"nodes": nodes,
		"edges": edges,
		"pageInfo": {
			"hasNextPage": has_next,
			"hasPreviousPage": has_previous,
			"startCursor": start_cursor,
			"endCursor": end_cursor,
		},
		"totalCount": total,
		// What `aggregates` and `groupedAggregates` read. It describes every row of the
		// connection: no cursor, no pagination.
		"_agg_ctx": {
			"from": from,
			"where_clause": query.base_where(),
			"params": query.base_params(),
			// The values of the parent that `where_clause` reads: empty for a connection of the
			// query, which has none.
			"parent_values": parent_values,
		},
	}))
}

/// Run a page-info flag: the statement, or the answer it is known to have.
async fn answer(
	ctx: &ResolverContext<'_>,
	flag: Option<Flag>,
	parent: &[Option<String>],
) -> async_graphql::Result<bool> {
	match flag {
		None | Some(Flag::Known(false)) => Ok(false),
		Some(Flag::Known(true)) => Ok(true),
		Some(Flag::Query(sql, params)) =>
			Ok(run(ctx, &sql, &params, parent).await?.first().is_some_and(|row| row.get(0))),
	}
}

/// Run a statement of a connection. One that reads the values of a parent is the same statement
/// for every parent of a page: it goes through the dataloader, which runs it once for all of them.
/// One that reads none runs on the client of the request.
pub(super) async fn run(
	ctx: &ResolverContext<'_>,
	sql: &str,
	params: &[Value],
	parent: &[Option<String>],
) -> async_graphql::Result<Rows> {
	if !parent.is_empty() {
		let statement = ParentStatement {
			sql: sql.to_string(),
			params: params.to_vec(),
			values: parent.to_vec(),
			reads: Reads::Page,
		};
		return load(ctx, statement).await;
	}
	let client = ctx
		.data::<Arc<RequestClient>>()
		.map_err(|_| async_graphql::Error::new("Missing RequestClient in context"))?;
	tracing::trace!(sql = %sql, "Executing connection statement");
	let params = json_to_pg_params(params);
	let refs: Vec<&(dyn ToSql + Sync)> =
		params.iter().map(|p| p.as_ref() as &(dyn ToSql + Sync)).collect();
	client.query(sql, &refs).await.map(Rows::from).map_err(pg_to_gql_error)
}

// ── Arguments ─────────────────────────────────────────────────────────────────

fn int_arg(ctx: &ResolverContext<'_>, name: &str) -> Option<i64> {
	ctx.args.get(name).and_then(|v| v.i64().ok())
}

fn string_arg(ctx: &ResolverContext<'_>, name: &str) -> Option<String> {
	ctx.args.get(name).and_then(|v| v.string().ok()).map(str::to_string)
}

/// The historical value of the field: `blockHeight`, else `timestamp` (the order of
/// `blockHeight ?? timestamp` in `PgBlockHeightPlugin.ts`). An explicit `null` is kept.
pub fn height_arg(ctx: &ResolverContext<'_>) -> Option<Height> {
	["blockHeight", "timestamp"].iter().find_map(|name| {
		ctx.args.get(name).map(|v| match v.as_value() {
			async_graphql::Value::String(raw) => Height::At(raw.clone()),
			_ => Height::Null,
		})
	})
}

/// Most values `orderBy` takes. An entry that sorts by related rows or by an aggregate is a
/// correlated sub-query for every row, run again by the cursor condition and by each page-info
/// statement, so a long list is a request for as many sub-queries as it has entries. A client
/// application sends at most three.
const MAX_ORDER_BY: usize = 32;

/// The values of `orderBy`, whether it was written as a list or as one value.
fn order_by_names(ctx: &ResolverContext<'_>) -> async_graphql::Result<Vec<String>> {
	bounded_order_by(enum_names(ctx.args.get("orderBy").map(|v| v.as_value())))
}

/// `names` without the entries that repeat an earlier one, which sort by what the rows are
/// already sorted by and change nothing but the cost, or an error when there are too many.
fn bounded_order_by(mut names: Vec<String>) -> async_graphql::Result<Vec<String>> {
	if names.len() > MAX_ORDER_BY {
		return Err(async_graphql::Error::new(format!(
			"orderBy takes at most {MAX_ORDER_BY} values, and this one has {}.",
			names.len()
		)));
	}
	let mut seen = HashSet::new();
	names.retain(|name| seen.insert(name.clone()));
	Ok(names)
}

/// The columns of `distinct`. A value that names no column is ignored, as the plugin
/// does.
fn distinct_columns(ctx: &ResolverContext<'_>, table: &TableInfo) -> Vec<KeyColumn> {
	enum_names(ctx.args.get("distinct").map(|v| v.as_value()))
		.iter()
		.filter_map(|name| distinct_column(table, name).and_then(|name| table.column(name)))
		.map(KeyColumn::of)
		.collect()
}

fn enum_names(value: Option<&async_graphql::Value>) -> Vec<String> {
	let name = |v: &async_graphql::Value| match v {
		async_graphql::Value::Enum(name) => Some(name.as_str().to_string()),
		async_graphql::Value::String(s) => Some(s.clone()),
		_ => None,
	};
	match value {
		Some(async_graphql::Value::List(items)) => items.iter().filter_map(name).collect(),
		Some(single) => name(single).into_iter().collect(),
		None => vec![],
	}
}

/// `orderByNull`: `NULLS_FIRST` is `Some(true)`, `NULLS_LAST` `Some(false)`.
fn nulls_first(ctx: &ResolverContext<'_>) -> Option<bool> {
	match ctx.args.get("orderByNull")?.as_value() {
		async_graphql::Value::Enum(name) => Some(name.as_str() == "NULLS_FIRST"),
		async_graphql::Value::String(name) => Some(name == "NULLS_FIRST"),
		_ => None,
	}
}

// ── Selection ─────────────────────────────────────────────────────────────────

/// The `SELECT` list of the rows: the columns the client selected on the nodes (or on
/// the node of the edges), the key columns of the relations it selected, and the columns
/// every row needs (its key and `_id`, for `nodeId`).
///
/// This is the one place that decides what a row is read as; with no field selected
/// there is nothing to read and the rows only exist to be counted and given cursors.
fn select_list(
	ctx: &ResolverContext<'_>,
	table: &TableInfo,
	relation_keys: &HashMap<String, String>,
	extra_columns: &[String],
) -> String {
	let mut requested: HashSet<String> = HashSet::new();
	let mut collect = |entity: async_graphql::SelectionField<'_>| {
		for field in entity.selection_set() {
			requested.insert(field.name().to_string());
		}
	};
	for top in ctx.field().selection_set() {
		match top.name() {
			"nodes" => collect(top),
			"edges" =>
				for node in top.selection_set().filter(|f| f.name() == "node") {
					collect(node);
				},
			_ => {},
		}
	}
	let mut columns = select_columns(table, &requested, relation_keys);
	for column in extra_columns {
		if !columns.contains(column) {
			columns.push(column.clone());
		}
	}
	value_select_list(table, Some(&columns), "t")
}

/// The columns behind the requested fields (see [`select_list`]): the selected ones, the key
/// columns of selected relations and the columns every row carries.
pub fn select_columns(
	table: &TableInfo,
	requested: &HashSet<String>,
	relation_keys: &HashMap<String, String>,
) -> Vec<String> {
	let mut columns: Vec<String> = Vec::new();
	let mut add = |name: &str| {
		if !columns.iter().any(|c| c == name) {
			columns.push(name.to_string());
		}
	};

	for key in &table.primary_keys {
		add(key);
	}
	// `id` and `_id` are carried whatever the schema shows of them: relations and `nodeId`
	// are made of them.
	for always in ["id", "_id"] {
		if let Some(column) = table.column_even_if_hidden(always) {
			add(&column.name);
		}
	}
	// In a fixed order: a set is read in another order each time, and the statements of one
	// field under different parents would be different statements, which the dataloader cannot
	// run as one.
	let mut requested: Vec<&String> = requested.iter().collect();
	requested.sort();
	for field in requested {
		if let Some(column) = table.column_for_field(field) {
			add(&column.name);
		}
		if let Some(key) = relation_keys.get(field).and_then(|key| table.column(key)) {
			add(&key.name);
		}
	}
	columns
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;
	use crate::introspection::model::ColumnInfo;

	fn table() -> TableInfo {
		let column = |name: &str| ColumnInfo {
			name: name.to_string(),
			pg_type: "text".to_string(),
			udt_name: "text".to_string(),
			is_nullable: true,
			..Default::default()
		};
		let mut table = TableInfo::new(
			"t",
			vec![column("id"), column("block_number"), column("_id"), column("chainId")],
		);
		table.primary_keys = vec!["_id".to_string()];
		table
	}

	fn requested(names: &[&str]) -> HashSet<String> {
		names.iter().map(|s| s.to_string()).collect()
	}

	#[test]
	fn order_by_is_bounded_and_drops_repeats() {
		let names = |n: usize, f: &dyn Fn(usize) -> String| (0..n).map(f).collect::<Vec<_>>();
		let distinct = |i: usize| format!("COLUMN_{i}_ASC");
		assert_eq!(bounded_order_by(names(MAX_ORDER_BY, &distinct)).unwrap().len(), MAX_ORDER_BY);
		assert_eq!(
			bounded_order_by(names(MAX_ORDER_BY + 1, &distinct)).unwrap_err().message,
			format!(
				"orderBy takes at most {MAX_ORDER_BY} values, and this one has {}.",
				MAX_ORDER_BY + 1
			)
		);
		// A repeat of an earlier entry is dropped, and the rest keep their order.
		let repeated = ["ID_ASC", "NAME_DESC", "ID_ASC", "ID_DESC", "NAME_DESC"].map(String::from);
		assert_eq!(
			bounded_order_by(repeated.to_vec()).unwrap(),
			["ID_ASC", "NAME_DESC", "ID_DESC"].map(String::from)
		);
		// The limit is on what was sent: it is what costs a request its time.
		assert!(bounded_order_by(vec!["ID_ASC".to_string(); MAX_ORDER_BY + 1]).is_err());
		assert!(bounded_order_by(vec!["ID_ASC".to_string(); MAX_ORDER_BY]).is_ok());
	}

	#[test]
	fn rows_always_carry_their_key() {
		let columns = select_columns(&table(), &requested(&[]), &HashMap::new());
		assert_eq!(columns, ["_id", "id"]);
	}

	#[test]
	fn selected_fields_become_their_columns() {
		let columns = select_columns(
			&table(),
			&requested(&["blockNumber", "chainId", "other"]),
			&HashMap::new(),
		);
		assert!(columns.contains(&"block_number".to_string()), "{columns:?}");
		assert!(columns.contains(&"chainId".to_string()), "{columns:?}");
	}

	#[test]
	fn a_selected_relation_brings_its_key() {
		let keys = HashMap::from([("owner".to_string(), "chainId".to_string())]);
		let columns = select_columns(&table(), &requested(&["owner"]), &keys);
		assert!(columns.contains(&"chainId".to_string()), "{columns:?}");
	}

	#[test]
	fn a_table_without_id_is_read_by_its_key() {
		let mut t = table();
		t.columns.retain(|c| c.name != "id");
		t.primary_keys = vec!["chainId".to_string()];
		assert_eq!(select_columns(&t, &requested(&[]), &HashMap::new()), ["chainId", "_id"]);
	}

	/// A table or view with no primary key is paged by row number, as PostGraphile does. Ordering
	/// by an `id` column that is not unique made a cursor skip the rows that shared its value.
	#[tokio::test]
	async fn a_table_without_a_key_is_paged_by_row_number() {
		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}.logs (id text, n int); \
			INSERT INTO {s}.logs VALUES ('a', 1), ('a', 2), ('a', 3), ('b', 4), ('b', 5); \
			CREATE VIEW {s}.log_view AS SELECT id, n FROM {s}.logs;";
		let Some(scratch) = Scratch::create("nokey", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let page = |field: &str, after: Option<&str>| {
			let after = after.map_or(String::new(), |c| format!(", after: \"{c}\""));
			format!(
				"{{ {field}(first: 2{after}) {{ nodes {{ n }} pageInfo {{ endCursor hasNextPage }} }} }}"
			)
		};
		for field in ["logs", "logViews"] {
			let mut seen = Vec::new();
			let mut after: Option<String> = None;
			loop {
				let answer = scratch.query(&schema, &page(field, after.as_deref())).await;
				let connection = &answer["data"][field];
				seen.extend(
					connection["nodes"]
						.as_array()
						.expect("nodes")
						.iter()
						.map(|n| n["n"].as_i64().unwrap()),
				);
				if connection["pageInfo"]["hasNextPage"] != true {
					break;
				}
				after = connection["pageInfo"]["endCursor"].as_str().map(str::to_string);
				// The cursor is a row number.
				let decoded =
					crate::schema::cursor::decode_cursor(after.as_deref().unwrap()).unwrap();
				assert_eq!(decoded.get(0).and_then(Value::as_str), Some("natural"), "{decoded}");
			}
			assert_eq!(seen, [1, 2, 3, 4, 5], "{field}");
		}
		scratch.remove().await;
	}

	/// A set with no key and an `orderBy` has no cursor that says where a row is among the others:
	/// `after` is refused with the reason, as PostGraphile does, and not read as a position of
	/// another ordering.
	#[tokio::test]
	async fn after_on_a_keyless_set_with_an_order_by_is_refused() {
		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}.logs (id text, n int); \
			INSERT INTO {s}.logs VALUES ('a', 1), ('a', 2), ('b', 3);";
		let Some(scratch) = Scratch::create("keylessorder", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let first = scratch
			.query(&schema, "{ logs(orderBy: [ID_ASC], first: 1) { pageInfo { endCursor } } }")
			.await;
		let cursor = first["data"]["logs"]["pageInfo"]["endCursor"].as_str().expect("a cursor");
		let after = format!(
			"{{ logs(orderBy: [ID_ASC], first: 1, after: \"{cursor}\") {{ nodes {{ n }} }} }}"
		);
		let answer = scratch.query(&schema, &after).await;
		let message = answer["errors"][0]["message"].as_str().expect("an error");
		assert!(message.contains("The order supplied is not unique"), "{answer}");
		scratch.remove().await;
	}

	/// A table without a primary key that has a unique key on columns that cannot be NULL is
	/// ordered and paged by it: the rows of a walk are the rows of the table, whatever order they
	/// are stored in. One whose unique column can be NULL, and a view, have no such key, and their
	/// cursors are positions.
	#[tokio::test]
	async fn a_table_without_a_primary_key_is_ordered_by_a_unique_key_that_cannot_be_null() {
		use crate::schema::{cursor::decode_cursor, testing::Scratch};
		let ddl = "CREATE TABLE {s}.items (id text NOT NULL UNIQUE, label text); \
			INSERT INTO {s}.items VALUES ('c', 'x'), ('a', 'y'), ('e', 'x'), ('b', 'y'), ('d', 'x'); \
			CREATE TABLE {s}.maybes (id text UNIQUE, label text); \
			INSERT INTO {s}.maybes VALUES ('b', 'x'), ('a', 'y'); \
			CREATE TABLE {s}.pairs (a text NOT NULL, b text NOT NULL, UNIQUE (a, b)); \
			INSERT INTO {s}.pairs VALUES ('x', '2'), ('x', '1'), ('w', '9');";
		let Some(scratch) = Scratch::create("uniquekey", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;

		let expected = all(&scratch, &schema, "orderBy: [NATURAL]").await;
		assert_eq!(expected, ["a", "b", "c", "d", "e"]);
		for size in [1, 2, 3] {
			for backwards in [false, true] {
				let walked =
					walk(&scratch, &schema, "orderBy: [NATURAL]", size, backwards, &expected).await;
				assert_eq!(walked, expected, "pages of {size}, backwards: {backwards}");
			}
		}
		// Under a column that is not unique the key follows it, and the cursors are the key's.
		let by_label = all(&scratch, &schema, "orderBy: [LABEL_DESC]").await;
		assert_eq!(by_label, ["a", "b", "c", "d", "e"]);
		let page = |field: &str| {
			format!("{{ {field}(first: 1) {{ nodes {{ id }} pageInfo {{ endCursor }} }} }}")
		};
		let answer = scratch.query(&schema, &page("items")).await;
		let end = answer["data"]["items"]["pageInfo"]["endCursor"].as_str().expect("a cursor");
		assert_eq!(decode_cursor(end).unwrap(), json!(["primary_key_asc", ["a"]]));
		// A unique column that can be NULL is no key: positions, as before.
		let answer = scratch.query(&schema, &page("maybes")).await;
		let end = answer["data"]["maybes"]["pageInfo"]["endCursor"].as_str().expect("a cursor");
		assert_eq!(decode_cursor(end).unwrap(), json!(["natural", 1]));
		// A unique constraint on two columns is a key: both.
		let answer = scratch.query(&schema, "{ pairs { nodes { a b } } }").await;
		let rows: Vec<String> = answer["data"]["pairs"]["nodes"]
			.as_array()
			.expect("rows")
			.iter()
			.map(|row| format!("{}{}", row["a"].as_str().unwrap(), row["b"].as_str().unwrap()))
			.collect();
		assert_eq!(rows, ["w9", "x1", "x2"], "{answer}");
		scratch.remove().await;
	}

	/// Every page of `items(<args>)`, followed with `first`/`after` or, backwards, `last`/`before`,
	/// as the ids in the order of the connection. Each page must be that many consecutive rows of
	/// `expected`, the whole connection, and say whether there are rows before it and after it.
	async fn walk(
		scratch: &crate::schema::testing::Scratch,
		schema: &(async_graphql::dynamic::Schema, std::sync::Arc<Config>),
		args: &str,
		size: usize,
		backwards: bool,
		expected: &[String],
	) -> Vec<String> {
		let mut pages: Vec<Vec<String>> = Vec::new();
		let mut cursor: Option<String> = None;
		for _ in 0..200 {
			let window = match (&cursor, backwards) {
				(None, false) => format!("first: {size}"),
				(None, true) => format!("last: {size}"),
				(Some(c), false) => format!("first: {size}, after: \"{c}\""),
				(Some(c), true) => format!("last: {size}, before: \"{c}\""),
			};
			let query = format!(
				"{{ items({args}, {window}) {{ nodes {{ id }} \
				 pageInfo {{ hasNextPage hasPreviousPage startCursor endCursor }} }} }}"
			);
			let answer = scratch.query(schema, &query).await;
			let connection = &answer["data"]["items"];
			assert!(connection.is_object(), "{query}: {answer}");
			let nodes = connection["nodes"].as_array().expect("nodes");
			let ids: Vec<String> =
				nodes.iter().map(|n| n["id"].as_str().unwrap().to_string()).collect();
			let info = &connection["pageInfo"];
			if let Some(first) = ids.first() {
				let at =
					expected.iter().position(|id| id == first).expect("a row of the connection");
				assert_eq!(ids, expected[at..at + ids.len()], "{query}: not consecutive rows");
				assert_eq!(info["hasNextPage"], at + ids.len() < expected.len(), "{query}: {info}");
				assert_eq!(info["hasPreviousPage"], at > 0, "{query}: {info}");
			}
			let (more, next) = if backwards {
				(&info["hasPreviousPage"], &info["startCursor"])
			} else {
				(&info["hasNextPage"], &info["endCursor"])
			};
			pages.push(ids);
			if more != true || nodes.is_empty() {
				// The last page says so.
				assert_ne!(more, true, "{query}: an empty page with a page beyond it");
				break;
			}
			cursor = next.as_str().map(str::to_string);
		}
		if backwards {
			pages.reverse();
		}
		pages.concat()
	}

	/// The rows of `items(<args>)` in the order of the connection, in one page.
	async fn all(
		scratch: &crate::schema::testing::Scratch,
		schema: &(async_graphql::dynamic::Schema, std::sync::Arc<Config>),
		args: &str,
	) -> Vec<String> {
		let answer = scratch
			.query(schema, &format!("{{ items({args}) {{ nodes {{ id }} }} }}"))
			.await;
		let nodes = answer["data"]["items"]["nodes"].as_array().expect("nodes");
		nodes.iter().map(|n| n["id"].as_str().unwrap().to_string()).collect()
	}

	/// A column with NULLs is paged through completely, whichever way it is ordered and whichever
	/// way the walk goes: every row exactly once, in the order of the connection. A NULL in a
	/// cursor was compared with `=` and `<`, which are never true, so the page after the first
	/// NULL was empty and a walk lost every row that came after it. And `last` returned the first
	/// rows of the reverse order, which with `orderByNull` are not the last rows of the order.
	#[tokio::test]
	async fn a_column_with_nulls_is_paged_through_completely() {
		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY, grp int, label text); \
			INSERT INTO {s}.items VALUES ('a', 1, 'x'), ('b', NULL, NULL), ('c', 2, 'y'), \
			('d', NULL, 'z'), ('e', 1, NULL), ('f', 3, 'x'), ('g', NULL, NULL), ('h', 2, 'y'), \
			('i', NULL, 'z'), ('j', 3, NULL), ('k', 1, 'x'), ('l', NULL, 'y'), ('m', 2, NULL);";
		let Some(scratch) = Scratch::create("nulls", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;

		let orders = ["[GRP_ASC]", "[GRP_DESC]", "[GRP_ASC, LABEL_DESC]", "[LABEL_DESC, GRP_ASC]"];
		for order in orders {
			for nulls in ["", ", orderByNull: NULLS_FIRST", ", orderByNull: NULLS_LAST"] {
				let args = format!("orderBy: {order}{nulls}");
				let expected = all(&scratch, &schema, &args).await;
				assert_eq!(expected.len(), 13, "{args}");
				for size in [1, 2, 5, 13] {
					for backwards in [false, true] {
						let walked =
							walk(&scratch, &schema, &args, size, backwards, &expected).await;
						assert_eq!(
							walked, expected,
							"{args}, pages of {size}, backwards: {backwards}"
						);
					}
				}
				// `last` is the end of the order, not the start of the reverse one.
				let end = all(&scratch, &schema, &format!("{args}, last: 4")).await;
				assert_eq!(end, expected[9..], "last of {args}");
			}
		}
		// The NULLs are where `orderByNull` puts them.
		let first = all(&scratch, &schema, "orderBy: [GRP_ASC], orderByNull: NULLS_FIRST").await;
		assert_eq!(first[..5], ["b", "d", "g", "i", "l"]);
		let last = all(&scratch, &schema, "orderBy: [GRP_ASC]").await;
		assert_eq!(last[8..], ["b", "d", "g", "i", "l"]);
		scratch.remove().await;
	}

	/// A unique index allows any number of NULLs, so a unique column that can hold one does not
	/// identify a row: the key is appended, and the NULLs are placed by the cursor. Without the key
	/// the page after a NULL was empty, and the NULL rows were in no fixed order. `@notNull` says
	/// nothing to the database, so it does not change that.
	#[tokio::test]
	async fn a_unique_column_that_can_be_null_does_not_identify_a_row() {
		use crate::schema::{cursor::decode_cursor, testing::Scratch};
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY, code text UNIQUE, \
			serial text UNIQUE NOT NULL); \
			INSERT INTO {s}.items VALUES ('a', 'x', '1'), ('b', NULL, '2'), ('c', 'y', '3'), \
			('d', NULL, '4'), ('e', NULL, '5'), ('f', 'z', '6'), ('g', NULL, '7');";
		let Some(scratch) = Scratch::create("uniquenull", ddl, 2).await else { return };
		for tagged in [false, true] {
			if tagged {
				scratch.execute("COMMENT ON COLUMN {s}.items.code IS '@notNull';").await;
			}
			let schema = scratch.schema(&[]).await;
			for order in ["CODE_ASC", "CODE_DESC"] {
				let args = format!("orderBy: [{order}]");
				let expected = all(&scratch, &schema, &args).await;
				assert_eq!(expected.len(), 7, "{args}");
				for size in [1, 2, 3] {
					for backwards in [false, true] {
						let walked =
							walk(&scratch, &schema, &args, size, backwards, &expected).await;
						assert_eq!(
							walked, expected,
							"{args}, pages of {size}, backwards: {backwards}, @notNull: {tagged}"
						);
					}
				}
			}
			// What identifies a row is in its cursor alone: the key follows a column that can be
			// NULL, and a unique `NOT NULL` column needs none.
			let cursor = |order: &str| {
				format!("{{ items(orderBy: [{order}], first: 1) {{ pageInfo {{ endCursor }} }} }}")
			};
			for (order, values) in [("CODE_ASC", 2), ("SERIAL_ASC", 1)] {
				let answer = scratch.query(&schema, &cursor(order)).await;
				let end =
					answer["data"]["items"]["pageInfo"]["endCursor"].as_str().expect("a cursor");
				let decoded = decode_cursor(end).unwrap();
				assert_eq!(decoded[1].as_array().map(Vec::len), Some(values), "{order}: {decoded}");
			}
		}
		scratch.remove().await;
	}

	/// The cursor of a `numeric` that a double cannot hold keeps every digit. It went through a
	/// double, so rows whose values differ only beyond the 17th digit were one value to the next
	/// page, which repeated or skipped them. A value a double does hold is still a number, as
	/// PostGraphile writes it.
	#[tokio::test]
	async fn a_numeric_is_paged_through_without_rounding() {
		use crate::schema::{cursor::decode_cursor, testing::Scratch};
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY, price numeric, amount bigint); \
			INSERT INTO {s}.items VALUES \
			('a', 1.00000000000000000001, 9007199254740993), \
			('b', 1.00000000000000000002, 9007199254740994), \
			('c', 1.00000000000000000003, 9007199254740993), \
			('d', 1.00000000000000000004, 9223372036854775807), \
			('e', 0.5, 5), \
			('f', 12345678901234567890.12345, 9223372036854775806), \
			('g', 12345678901234567890.12346, 9007199254740992), \
			('h', 2, 9007199254740991), \
			('i', 9007199254740993, 1), \
			('j', 9007199254740994, 2), \
			('k', 1.0000000000000000000, 3);";
		let Some(scratch) = Scratch::create("wide", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;

		for order in ["PRICE_ASC", "PRICE_DESC", "AMOUNT_ASC", "AMOUNT_DESC"] {
			let args = format!("orderBy: [{order}]");
			let expected = all(&scratch, &schema, &args).await;
			assert_eq!(expected.len(), 11, "{args}");
			for size in [1, 3] {
				for backwards in [false, true] {
					let walked = walk(&scratch, &schema, &args, size, backwards, &expected).await;
					assert_eq!(walked, expected, "{args}, pages of {size}, backwards: {backwards}");
				}
			}
		}

		// What the cursors hold: the digits, as text, where a double would round them; a number
		// where it would not.
		let cursor_of = |first: &'static str| {
			let scratch = &scratch;
			let schema = &schema;
			async move {
				let answer = scratch
					.query(
						schema,
						&format!(
							"{{ items(orderBy: [PRICE_ASC], filter: {{ id: {{ equalTo: \"{first}\" }} }}) \
							 {{ edges {{ cursor }} }} }}"
						),
					)
					.await;
				let cursor =
					answer["data"]["items"]["edges"][0]["cursor"].as_str().unwrap().to_string();
				decode_cursor(&cursor).unwrap()
			}
		};
		assert_eq!(cursor_of("e").await, json!(["price_asc", [0.5, "e"]]));
		assert_eq!(cursor_of("h").await, json!(["price_asc", [2, "h"]]));
		assert_eq!(cursor_of("a").await, json!(["price_asc", ["1.00000000000000000001", "a"]]));
		assert_eq!(cursor_of("i").await, json!(["price_asc", ["9007199254740993", "i"]]));
		assert_eq!(cursor_of("k").await, json!(["price_asc", [1, "k"]]));
		scratch.remove().await;
	}

	/// A `float8` is read from PostgreSQL's JSON text, and serde_json's default parser is off in
	/// the last digit for about one value in ten: the service printed another number than the
	/// database does. `float_roundtrip` makes the parser exact.
	#[tokio::test]
	async fn a_float_prints_as_postgresql_prints_it() {
		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}.items (id int PRIMARY KEY, x float8); \
			INSERT INTO {s}.items SELECT g, random() * 100000 FROM generate_series(1, 2000) g;";
		let Some(scratch) = Scratch::create("floats", ddl, 2).await else { return };
		let schema = scratch.schema(&["--unsafe"]).await;
		let answer = scratch.query(&schema, "{ items(orderBy: ID_ASC) { nodes { id x } } }").await;
		let nodes = answer["data"]["items"]["nodes"].as_array().expect("nodes");
		assert_eq!(nodes.len(), 2000);
		let database = scratch.pool.get().await.unwrap();
		let rows = database
			.query(&format!("SELECT id, x::text FROM {}.items ORDER BY id", scratch.name), &[])
			.await
			.unwrap();
		let wrong = rows
			.iter()
			.zip(nodes)
			.filter(|(row, node)| {
				let text: String = row.get(1);
				node["x"].as_f64() != text.parse::<f64>().ok()
			})
			.count();
		assert_eq!(wrong, 0, "{wrong} of 2000 floats are not the number PostgreSQL has");
		drop(database);
		scratch.remove().await;
	}

	/// A value the service cannot read is an error on its field, said once in the log for the
	/// column and its type, and not a NULL that no one hears of. A `jsonb` can hold a number no
	/// double holds (`1e400`) and a nesting no parser reads (200 levels).
	#[tokio::test]
	async fn a_value_that_cannot_be_read_is_an_error_on_its_field() {
		use crate::schema::testing::{Logs, Scratch};
		let ddl = "CREATE TABLE {s}.docs (id int PRIMARY KEY, unreadable_data jsonb, note text); \
			INSERT INTO {s}.docs VALUES (1, '{\"a\": 1e400}', 'one'), \
			  (2, '{\"a\": 1}', 'two'), \
			  (3, ('[' || repeat('[', 200) || repeat(']', 200) || ']')::jsonb, 'three');";
		let Some(scratch) = Scratch::create("unreadable", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let logs = Logs::capture();
		let query = "{ docs(orderBy: ID_ASC) { nodes { id unreadableData note } } }";
		let answer = scratch.query(&schema, query).await;
		// The rows that can be read are, and so is everything else on the rows that cannot.
		let nodes = answer["data"]["docs"]["nodes"].as_array().expect("nodes");
		assert_eq!(nodes[0], json!({ "id": 1, "unreadableData": null, "note": "one" }), "{answer}");
		assert_eq!(nodes[1], json!({ "id": 2, "unreadableData": { "a": 1 }, "note": "two" }));
		assert_eq!(nodes[2], json!({ "id": 3, "unreadableData": null, "note": "three" }));
		let errors = answer["errors"].as_array().expect("an error for each value");
		assert_eq!(errors.len(), 2, "{answer}");
		for (error, id) in errors.iter().zip([0, 2]) {
			assert!(
				error["message"]
					.as_str()
					.unwrap()
					.starts_with("The value of column \"unreadable_data\" cannot be read: "),
				"{error}"
			);
			assert_eq!(error["path"], json!(["docs", "nodes", id, "unreadableData"]));
		}
		// Said once, however many values and requests there are.
		scratch.query(&schema, query).await;
		let said = logs.text().lines().filter(|line| line.contains("unreadable_data")).count();
		assert_eq!(said, 1, "{}", logs.text());
		scratch.remove().await;
	}
}
