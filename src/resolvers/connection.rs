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

//! List query resolver — the primary GraphQL connection field handler.
//!
//! [`resolve_connection`] handles all `{entities}(...)` root query fields,
//! translating the full set of GraphQL arguments (filter, orderBy, first/last,
//! after/before, offset, blockHeight, distinct) into a single parameterized
//! SQL query, executing it, and assembling the `{Entity}Connection` response
//! (nodes, edges, pageInfo, totalCount).

use std::collections::{HashMap, HashSet};

use async_graphql::dynamic::ResolverContext;
use serde_json::{Value, json};
use tokio_postgres::types::ToSql;
use tracing::trace;

use super::pg_error_detail;

use crate::{
	config::Config,
	introspection::TableInfo,
	schema::{cursor::encode_cursor, inflector::to_camel_case},
	sql::{
		filter::{FilterContext, TableFilterInfo, build_filter_sql},
		pagination::{PaginationArgs, resolve_pagination},
		values::{select_list, table_info},
	},
};

// Rows are read and parameters are written in `sql::values`; the resolvers reach them here.
pub use crate::sql::values::{json_to_pg_params, row_to_json};

/// Resolve a connection (list) query for the given table.
/// Returns a plain `serde_json::Value` so nested field resolvers can use
/// `ctx.parent_value.try_downcast_ref::<serde_json::Value>()`.
///
/// `filter_ctx` holds the filter metadata of every table, for relation-aware
/// filtering (exists, forward, some/none/every) at any nesting depth.
pub async fn resolve_connection_ctx(
	ctx: &ResolverContext<'_>,
	table: &str,
	cfg: &Config,
	is_historical: bool,
	columns: &[String],
	primary_keys: &[String],
	filter_ctx: &FilterContext,
	fk_field_to_col: &HashMap<String, String>,
) -> async_graphql::Result<Option<Value>> {
	// ── Extract arguments ─────────────────────────────────────────────────────
	// Match TS: first/last of 0 is treated as "not specified" (JS falsy: !0 === true).
	let first = ctx
		.args
		.get("first")
		.and_then(|v| v.i64().ok())
		.map(|n| n.max(0) as usize)
		.filter(|&n| n > 0);
	let last = ctx
		.args
		.get("last")
		.and_then(|v| v.i64().ok())
		.map(|n| n.max(0) as usize)
		.filter(|&n| n > 0);
	let after = ctx.args.get("after").and_then(|v| v.string().ok()).map(str::to_string);
	let before = ctx.args.get("before").and_then(|v| v.string().ok()).map(str::to_string);
	let offset = ctx.args.get("offset").and_then(|v| v.i64().ok()).map(|n| n.max(0) as usize);
	let block_height: Option<String> = ctx
		.args
		.get("blockHeight")
		.or_else(|| ctx.args.get("timestamp"))
		.and_then(|v| v.string().ok())
		.map(str::to_string);

	let filter_val: Option<Value> = ctx
		.args
		.get("filter")
		.map(|v| serde_json::to_value(v.as_value()).unwrap_or(Value::Null));

	let order_by_gql = ctx.args.get("orderBy").map(|v| v.as_value().clone());
	let order_by_null: Option<String> =
		ctx.args.get("orderByNull").and_then(|v| match v.as_value() {
			async_graphql::Value::Enum(s) => Some(s.as_str().to_string()),
			async_graphql::Value::String(s) => Some(s.clone()),
			_ => None,
		});
	let distinct_gql = ctx.args.get("distinct").map(|v| v.as_value().clone());

	let schema = &cfg.name;

	// Match TS behaviour: `--unsafe` removes the *default* limit when no first/last is
	// given (returning all rows), but explicit first/last values are ALWAYS clamped to
	// query_limit.  See PgConnectionArgFirstLastBeforeAfter.ts.
	let limit: Option<usize> = if first.is_some() || last.is_some() {
		// Explicit first/last — always clamp to query_limit.
		Some(first.or(last).unwrap().min(cfg.query_limit))
	} else if cfg.unsafe_mode {
		// No first/last + unsafe → no limit (return all rows).
		None
	} else {
		// No first/last + safe → default to query_limit.
		Some(cfg.query_limit)
	};

	// ── WHERE clauses ─────────────────────────────────────────────────────────
	let mut conditions: Vec<String> = vec![];
	let mut params: Vec<Value> = vec![];
	let mut param_offset: usize = 0;

	if is_historical {
		// Match PostGraphile: always use `_block_range @> N::bigint`.
		// Default blockHeight = MAX_INT64 (only matches rows with open upper bound).
		let bh = block_height.as_ref().and_then(|s| s.parse::<i64>().ok()).unwrap_or(i64::MAX);
		param_offset += 1;
		conditions.push(format!("t._block_range @> ${param_offset}::bigint"));
		params.push(json!(bh));
	}

	if let Some(f) = filter_val {
		let (filter_conds, filter_params) =
			build_filter_sql(&f, table, "t", &mut param_offset, filter_ctx)?;
		conditions.extend(filter_conds);
		params.extend(filter_params);
	}

	// ── ORDER BY ──────────────────────────────────────────────────────────────
	let order_clauses = parse_orderby_with_schema(
		order_by_gql.as_ref(),
		Some(schema),
		filter_ctx.tables.get(table),
	);
	let mut order_cols: Vec<String> = extract_order_cols(&order_clauses);
	// When no explicit orderBy is given the default ORDER BY is `t.id ASC`,
	// so the cursor must compare against the `id` column to work correctly.
	if order_cols.is_empty() {
		order_cols.push("id".to_string());
	}
	// Append the table's unique key as a final tiebreaker so that ordering by a
	// non-unique column produces a *total* order. Without this, tied rows come
	// back in an arbitrary, unstable order — yielding duplicate rows under offset
	// pagination and skipped rows under cursor pagination. The same columns are
	// appended to the ORDER BY below so the keyset cursor stays consistent with
	// it. (PostGraphile appends the primary key to every connection's ordering
	// for the same reason.)
	let tiebreak_cols = unique_tiebreak_cols(primary_keys, is_historical);
	for tb in &tiebreak_cols {
		if !order_cols.iter().any(|c| c == tb) {
			order_cols.push(tb.clone());
		}
	}

	// ── PAGINATION ────────────────────────────────────────────────────────────
	let pagination = resolve_pagination(
		&PaginationArgs { first, last, after: after.clone(), before: before.clone(), offset },
		&order_cols,
		&mut param_offset,
		cfg.query_limit,
	)?;

	// Build the base WHERE clause (without cursor condition) for totalCount.
	// totalCount must reflect ALL matching rows regardless of cursor position.
	let base_where_clause = if conditions.is_empty() {
		String::new()
	} else {
		format!("WHERE {}", conditions.join(" AND "))
	};
	let base_params = params.clone();

	if let Some((cursor_cond, cursor_params)) = &pagination.cursor_condition {
		conditions.push(cursor_cond.clone());
		params.extend(cursor_params.clone());
	}

	// ── DISTINCT ON ───────────────────────────────────────────────────────────
	let distinct_cols = parse_distinct(distinct_gql.as_ref());

	let where_clause = if conditions.is_empty() {
		String::new()
	} else {
		format!("WHERE {}", conditions.join(" AND "))
	};

	let distinct_clause = if distinct_cols.is_empty() {
		String::new()
	} else {
		format!(
			"DISTINCT ON ({}) ",
			distinct_cols.iter().map(|c| format!("t.{c}")).collect::<Vec<_>>().join(", ")
		)
	};

	let nulls_suffix = match order_by_null.as_deref() {
		Some("NULLS_FIRST") => " NULLS FIRST",
		Some("NULLS_LAST") => " NULLS LAST",
		_ => "",
	};

	let forward_order_clause = {
		let mut clauses: Vec<String> = if order_clauses.is_empty() {
			vec![format!("t.id ASC{nulls_suffix}")]
		} else {
			order_clauses.iter().map(|c| format!("{c}{nulls_suffix}")).collect()
		};
		// Append the unique-key tiebreaker(s) so the ORDER BY is a total order
		// (mirrors the keyset columns appended to `order_cols` above).
		push_tiebreaker_clauses(&mut clauses, &tiebreak_cols);
		// PostgreSQL requires DISTINCT ON columns to be leading ORDER BY columns.
		if !distinct_cols.is_empty() {
			let leading: Vec<String> = distinct_cols
				.iter()
				.filter(|dc| !clauses.iter().any(|c| c.starts_with(&format!("t.{dc} "))))
				.map(|dc| format!("t.{dc} ASC{nulls_suffix}"))
				.collect();
			if !leading.is_empty() {
				clauses.splice(0..0, leading);
			}
		}
		format!("ORDER BY {}", clauses.join(", "))
	};

	// For backward pagination (`last`), reverse each ORDER BY direction so the
	// database returns the last N rows of the logical set; we un-reverse them below.
	let order_clause = if pagination.is_backwards {
		reverse_order_clause(&forward_order_clause)
	} else {
		forward_order_clause
	};

	// totalCount must reflect ALL matching rows regardless of cursor position,
	// so its count query uses base_where_clause (without cursor condition).
	let count_sql =
		format!(r#"SELECT COUNT(*) AS total FROM "{schema}"."{table}" AS t {base_where_clause}"#);

	// Cursor-filtered count: includes the cursor condition for hasNextPage detection.
	let filtered_count_sql =
		format!(r#"SELECT COUNT(*) AS total FROM "{schema}"."{table}" AS t {where_clause}"#);

	let has_cursor = pagination.cursor_condition.is_some();

	// ── Execute ───────────────────────────────────────────────────────────────
	let req_client = ctx
		.data::<std::sync::Arc<crate::db::RequestClient>>()
		.map_err(|_| async_graphql::Error::new("Missing RequestClient in context"))?
		.clone();

	let pg_params = json_to_pg_params(&params);
	let pg_refs: Vec<&(dyn ToSql + Sync)> =
		pg_params.iter().map(|p| p.as_ref() as &(dyn ToSql + Sync)).collect();
	let base_pg_params = json_to_pg_params(&base_params);
	let base_pg_refs: Vec<&(dyn ToSql + Sync)> =
		base_pg_params.iter().map(|p| p.as_ref() as &(dyn ToSql + Sync)).collect();

	// If the client only requested totalCount/pageInfo with no node fields,
	// skip fetching rows entirely and run only the count query.
	let needs_rows = has_node_selection(ctx);
	let needs_total = has_total_count_selection(ctx);

	// `total` = true total count (no cursor filter) for the totalCount field.
	// `filtered_total` = rows matching the cursor-filtered WHERE, for hasNextPage.
	let (rows, total, filtered_total) = if !needs_rows {
		if !needs_total {
			// Neither rows nor totalCount requested — nothing to fetch.
			(vec![], 0i64, 0i64)
		} else {
			trace!(count_sql = %count_sql, "Executing count-only query");
			let row = req_client.query_one(&count_sql, &base_pg_refs).await.map_err(|e| {
				let detail = pg_error_detail(&e);
				tracing::error!(sql = %count_sql, error = %detail, "Count query failed");
				async_graphql::Error::new(format!("db error: {detail}"))
			})?;
			let t: i64 = row.get("total");
			(vec![], t, t)
		}
	} else {
		// Build a selective column list from the GraphQL lookahead.
		let select_cols = build_select_cols(
			ctx,
			table_info(ctx, table)?,
			columns,
			&order_cols,
			&distinct_cols,
			fk_field_to_col,
		);

		let limit_clause = match limit {
			Some(n) => format!("LIMIT {n}"),
			None => String::new(),
		};

		// Never embed COUNT(*) OVER() in the row-fetch query — it forces
		// PostgreSQL to scan ALL matching rows before applying LIMIT, defeating
		// index-driven early exit.  Instead, run the count as a separate query
		// in parallel (only when totalCount is actually requested).
		let sql = if distinct_cols.is_empty() {
			format!(
				r#"SELECT {select_cols} FROM "{schema}"."{table}" AS t {where_clause} {order_clause} {limit_clause} OFFSET {}"#,
				pagination.offset
			)
		} else if !has_cursor {
			// Lateral-join strategy: instead of sorting the entire matched set
			// for DISTINCT ON deduplication, first collect the distinct key
			// values and then fetch the top-1 row per key.  This turns an
			// O(N log N) sort into O(K × index-lookup) where K = distinct keys.
			let distinct_select = distinct_cols
				.iter()
				.map(|dc| format!(r#"t."{dc}""#))
				.collect::<Vec<_>>()
				.join(", ");
			let distinct_equalities = distinct_cols
				.iter()
				.map(|dc| format!(r#"t."{dc}" = _keys."{dc}""#))
				.collect::<Vec<_>>()
				.join(" AND ");
			let lateral_where = if where_clause.is_empty() {
				format!("WHERE {distinct_equalities}")
			} else {
				format!("{where_clause} AND {distinct_equalities}")
			};
			// Inner ORDER BY: user's order + historical tiebreaker, without
			// the prepended distinct columns (not needed inside a per-key lookup).
			let inner_order = {
				let mut clauses: Vec<String> = if order_clauses.is_empty() {
					vec![format!("t.id ASC{nulls_suffix}")]
				} else {
					order_clauses.iter().map(|c| format!("{c}{nulls_suffix}")).collect()
				};
				push_tiebreaker_clauses(&mut clauses, &tiebreak_cols);
				format!("ORDER BY {}", clauses.join(", "))
			};
			// Outer ORDER BY: deterministic ordering by distinct columns.
			let outer_order = {
				let dir = if pagination.is_backwards { "DESC" } else { "ASC" };
				let cols = distinct_cols
					.iter()
					.map(|dc| format!(r#"_row."{dc}" {dir}"#))
					.collect::<Vec<_>>()
					.join(", ");
				format!("ORDER BY {cols}")
			};
			format!(
				r#"SELECT _row.* FROM (SELECT DISTINCT {distinct_select} FROM "{schema}"."{table}" AS t {where_clause}) AS _keys CROSS JOIN LATERAL (SELECT {select_cols} FROM "{schema}"."{table}" AS t {lateral_where} {inner_order} LIMIT 1) AS _row {outer_order} {limit_clause} OFFSET {}"#,
				pagination.offset
			)
		} else {
			// Cursor pagination with DISTINCT: fall back to DISTINCT ON since
			// the cursor condition filters the sorted+deduplicated result set.
			format!(
				r#"SELECT {distinct_clause}{select_cols} FROM "{schema}"."{table}" AS t {where_clause} {order_clause} {limit_clause} OFFSET {}"#,
				pagination.offset
			)
		};

		if needs_total {
			// Run row fetch and count query in parallel so neither blocks the other.
			// The row fetch benefits from LIMIT early-exit while the count runs
			// concurrently on its own.
			trace!(sql = %sql, "Executing connection query");
			trace!(count_sql = %count_sql, "Executing parallel count query");

			if has_cursor {
				// Cursor pagination: need both a cursor-filtered count (for
				// hasNextPage) and a base count (for totalCount).
				let (rows_res, filtered_count_res, base_count_res) = tokio::join!(
					req_client.query(&sql, &pg_refs),
					req_client.query_one(&filtered_count_sql, &pg_refs),
					req_client.query_one(&count_sql, &base_pg_refs),
				);
				let rows = rows_res.map_err(|e| {
					let detail = pg_error_detail(&e);
					tracing::error!(sql = %sql, error = %detail, "Connection query failed");
					async_graphql::Error::new(format!("db error: {detail}"))
				})?;
				let filtered: i64 = filtered_count_res
					.map_err(|e| {
						let detail = pg_error_detail(&e);
						tracing::error!(sql = %filtered_count_sql, error = %detail, "Filtered count query failed");
						async_graphql::Error::new(format!("db error: {detail}"))
					})?
					.get("total");
				let total: i64 = base_count_res
					.map_err(|e| {
						let detail = pg_error_detail(&e);
						tracing::error!(sql = %count_sql, error = %detail, "Base count query failed");
						async_graphql::Error::new(format!("db error: {detail}"))
					})?
					.get("total");
				(rows, total, filtered)
			} else {
				let (rows_res, count_res) = tokio::join!(
					req_client.query(&sql, &pg_refs),
					req_client.query_one(&count_sql, &base_pg_refs),
				);
				let rows = rows_res.map_err(|e| {
					let detail = pg_error_detail(&e);
					tracing::error!(sql = %sql, error = %detail, "Connection query failed");
					async_graphql::Error::new(format!("db error: {detail}"))
				})?;
				let total: i64 = count_res
					.map_err(|e| {
						let detail = pg_error_detail(&e);
						tracing::error!(sql = %count_sql, error = %detail, "Count query failed");
						async_graphql::Error::new(format!("db error: {detail}"))
					})?
					.get("total");
				(rows, total, total)
			}
		} else {
			// totalCount not requested — skip the count query entirely.
			// PostgreSQL can now use LIMIT early-exit with index scans.
			//
			// To detect hasNextPage without COUNT, fetch one extra row beyond
			// the limit.  If we get limit+1 rows, there are more pages.
			let overfetch_sql = if let Some(l) = limit {
				sql.replace(&format!("LIMIT {l}"), &format!("LIMIT {}", l + 1))
			} else {
				sql.clone()
			};
			trace!(sql = %overfetch_sql, "Executing connection query (no totalCount)");
			let mut rows = req_client.query(&overfetch_sql, &pg_refs).await.map_err(|e| {
				let detail = pg_error_detail(&e);
				tracing::error!(sql = %overfetch_sql, error = %detail, "Connection query failed");
				async_graphql::Error::new(format!("db error: {detail}"))
			})?;
			let has_extra = limit.is_some_and(|l| rows.len() > l);
			if has_extra {
				rows.pop(); // Remove the extra probe row
			}
			let row_count = rows.len() as i64;
			// Synthesise a pseudo-total that makes hasNextPage work correctly:
			// if we got the extra row, pretend there's at least one more page.
			let pseudo_total = if has_extra {
				pagination.offset as i64 + row_count + 1
			} else {
				pagination.offset as i64 + row_count
			};
			(rows, pseudo_total, pseudo_total)
		}
	};

	// ── Build response ────────────────────────────────────────────────────────
	let mut nodes: Vec<Value> = vec![];
	let mut edges: Vec<Value> = vec![];

	for row in &rows {
		let mut node = row_to_json(row);
		if let Value::Object(ref mut map) = node {
			// Embed blockHeight so nested relation resolvers can inherit historical filtering.
			if is_historical {
				if let Some(ref bh) = block_height {
					map.insert("_block_height".to_string(), json!(bh));
				}
			}
		}
		// Encode the actual ORDER BY columns into the cursor so that
		// cursor-based pagination works correctly for any orderBy, not
		// just the default `id ASC`.
		let cursor_fields: Vec<(&str, Value)> = order_cols
			.iter()
			.map(|col| (col.as_str(), node.get(col).cloned().unwrap_or(json!(null))))
			.collect();
		let cursor = encode_cursor(&cursor_fields);
		edges.push(json!({ "cursor": cursor, "node": node }));
		nodes.push(node);
	}

	// Backward pagination: rows were fetched in reversed order — restore logical order.
	if pagination.is_backwards {
		nodes.reverse();
		edges.reverse();
	}

	let _row_count = nodes.len();
	// Use `filtered_total` (cursor-filtered count) for hasNextPage/hasPreviousPage
	// so page boundary detection works correctly with cursor pagination.
	let (has_next, has_prev) = if pagination.is_backwards {
		let has_prev = match limit {
			Some(l) => filtered_total as usize > l || before.is_some(),
			None => before.is_some(),
		};
		let has_next = before.is_some();
		(has_next, has_prev)
	} else {
		let has_next = match limit {
			Some(l) => (pagination.offset + l) < filtered_total as usize,
			None => false, // no limit → all rows fetched
		};
		let has_prev = pagination.offset > 0 || after.is_some();
		(has_next, has_prev)
	};

	let start_cursor = edges.first().and_then(|e| e.get("cursor")).cloned();
	let end_cursor = edges.last().and_then(|e| e.get("cursor")).cloned();

	let result = json!({
		"nodes": nodes,
		"edges": edges,
		"pageInfo": {
			"hasNextPage": has_next,
			"hasPreviousPage": has_prev,
			"startCursor": start_cursor,
			"endCursor": end_cursor,
		},
		"totalCount": total,
		// Aggregate context is embedded so the aggregates field resolver can
		// lazily compute aggregates using the same WHERE clause as the connection.
		"_agg_ctx": {
			"schema": schema,
			"table": table,
			"where_clause": where_clause,
			"params": params,
		},
	});

	Ok(Some(result))
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Returns true if the query requests any node/edge row data.
/// False means the client only wants totalCount/pageInfo — no rows needed.
///
/// Uses `ctx.look_ahead().field("nodes").exists()` which is the correct
/// async-graphql 7.x API for presence checks in dynamic schema — `.exists()`
/// walks into the current field's selection set looking for the named sub-field.
/// Note: `.selection_fields()` returns the *matched field node itself* (name =
/// "nodes"), not its children — use `.exists()` for boolean checks and
/// `ctx.field().selection_set()` to iterate children.
fn has_node_selection(ctx: &ResolverContext<'_>) -> bool {
	ctx.look_ahead().field("nodes").exists() || ctx.look_ahead().field("edges").exists()
}

/// Returns true if the query requests the `totalCount` field on this connection.
/// When false, we can skip the expensive COUNT(*) computation entirely, allowing
/// PostgreSQL to benefit from LIMIT early-exit optimisation.
fn has_total_count_selection(ctx: &ResolverContext<'_>) -> bool {
	ctx.look_ahead().field("totalCount").exists()
}

/// Build a selective `SELECT` column list from the GraphQL selection.
///
/// Uses `ctx.field().selection_set()` to iterate the direct children of the
/// current connection field (e.g. `nodes`, `edges`, `totalCount`), then drills
/// into `nodes { ... }` and `edges { node { ... } }` to collect the entity
/// field names actually requested by the client.
///
/// Always includes `id` (cursor generation) and any orderBy/distinct columns.
fn build_select_cols(
	ctx: &ResolverContext<'_>,
	info: &TableInfo,
	columns: &[String],
	order_cols: &[String],
	distinct_cols: &[String],
	fk_field_to_col: &HashMap<String, String>,
) -> String {
	let mut requested: HashSet<String> = HashSet::new();

	// Iterate the direct children of the connection field (nodes, edges, totalCount …)
	for top in ctx.field().selection_set() {
		match top.name() {
			"nodes" => {
				// nodes { id chain blockNumber … }
				for child in top.selection_set() {
					let name = child.name().to_string();
					// If this field is a forward relation, include the FK column
					// so the relation resolver can read it from the row data.
					if let Some(fk_col) = fk_field_to_col.get(&name) {
						requested.insert(to_camel_case(fk_col));
					}
					requested.insert(name);
				}
			},
			"edges" => {
				// edges { node { id chain … } }
				for node_field in top.selection_set().filter(|f| f.name() == "node") {
					for child in node_field.selection_set() {
						let name = child.name().to_string();
						if let Some(fk_col) = fk_field_to_col.get(&name) {
							requested.insert(to_camel_case(fk_col));
						}
						requested.insert(name);
					}
				}
			},
			_ => {},
		}
	}

	select_list(
		info,
		Some(&filter_columns_by_request(&requested, columns, order_cols, distinct_cols)),
		"t",
	)
}

/// Pure column-selection logic: given a set of requested camelCase GraphQL field
/// names, returns the columns to select, in table order after `id` and `_id`.
///
/// Rules (in priority order):
/// 1. `id` is always included (cursor generation).
/// 2. `_id` is always included when present — needed to encode PostGraphile-compatible nodeIds.
/// 3. Any column whose camelCase name (or raw name) appears in `requested`.
/// 4. All `order_cols` and `distinct_cols` (needed for ORDER BY / DISTINCT ON).
///
/// When `requested` is empty (e.g. only `cursor`/`pageInfo` selected, no node
/// fields) the result is `id` plus any `order_cols`/`distinct_cols` — the latter
/// must always be fetched so the keyset cursor encodes complete ordering values.
pub fn filter_columns_by_request(
	requested: &HashSet<String>,
	columns: &[String],
	order_cols: &[String],
	distinct_cols: &[String],
) -> Vec<String> {
	let has_internal_id = columns.iter().any(|c| c == "_id");

	let mut selected: Vec<String> = Vec::new();
	let mut included: HashSet<String> = HashSet::new();

	let mut add = |col: &str| {
		if included.insert(col.to_string()) {
			selected.push(col.to_string());
		}
	};

	add("id");
	if has_internal_id {
		add("_id");
	}

	for col in columns {
		if col == "id" || col == "_id" {
			continue;
		}
		if requested.contains(&to_camel_case(col)) || requested.contains(col.as_str()) {
			add(col);
		}
	}

	for col in order_cols.iter().chain(distinct_cols.iter()) {
		add(col);
	}

	selected
}

#[cfg(test)]
mod tests {
	use std::collections::HashSet;

	use super::{filter_columns_by_request, push_tiebreaker_clauses, unique_tiebreak_cols};

	fn set(items: &[&str]) -> HashSet<String> {
		items.iter().map(|s| s.to_string()).collect()
	}

	fn cols(items: &[&str]) -> Vec<String> {
		items.iter().map(|s| s.to_string()).collect()
	}

	#[test]
	fn tiebreak_prefers_primary_key() {
		assert_eq!(unique_tiebreak_cols(&cols(&["id"]), false), cols(&["id"]));
		assert_eq!(unique_tiebreak_cols(&cols(&["_id"]), true), cols(&["_id"]));
		// Composite primary key is preserved in order.
		assert_eq!(unique_tiebreak_cols(&cols(&["a", "b"]), false), cols(&["a", "b"]));
	}

	#[test]
	fn tiebreak_falls_back_when_no_pk() {
		assert_eq!(unique_tiebreak_cols(&[], false), cols(&["id"]));
		assert_eq!(unique_tiebreak_cols(&[], true), cols(&["_id"]));
	}

	#[test]
	fn tiebreaker_appends_pk_to_non_unique_order() {
		// Ordering by a non-unique column gains a unique `id` tiebreaker.
		let mut clauses = cols(&["t.chain ASC"]);
		push_tiebreaker_clauses(&mut clauses, &cols(&["id"]));
		assert_eq!(clauses, cols(&["t.chain ASC", "t.id ASC"]));
	}

	#[test]
	fn tiebreaker_skips_column_already_ordered() {
		// `id` already leads the ORDER BY — don't duplicate it.
		let mut clauses = cols(&["t.id DESC"]);
		push_tiebreaker_clauses(&mut clauses, &cols(&["id"]));
		assert_eq!(clauses, cols(&["t.id DESC"]));
	}

	#[test]
	fn tiebreaker_keeps_subquery_order_and_adds_pk() {
		// Correlated-subquery ordering (forward-relation/aggregate) is not unique,
		// so the pk tiebreaker is still appended after it.
		let mut clauses = cols(&["(SELECT ...) ASC"]);
		push_tiebreaker_clauses(&mut clauses, &cols(&["id"]));
		assert_eq!(clauses, cols(&["(SELECT ...) ASC", "t.id ASC"]));
	}

	#[test]
	fn always_includes_id() {
		let result = filter_columns_by_request(&set(&["id"]), &cols(&["id", "name"]), &[], &[]);
		assert_eq!(result.first().map(String::as_str), Some("id"), "id should always be first");
	}

	#[test]
	fn selects_requested_camel_case_columns() {
		// "blockNumber" → column "block_number"
		let result = filter_columns_by_request(
			&set(&["blockNumber"]),
			&cols(&["id", "block_number", "amount"]),
			&[],
			&[],
		);
		assert_eq!(result, cols(&["id", "block_number"]));
	}

	#[test]
	fn does_not_duplicate_id() {
		// id is in both required-always and requested set
		let result =
			filter_columns_by_request(&set(&["id", "amount"]), &cols(&["id", "amount"]), &[], &[]);
		assert_eq!(result, cols(&["id", "amount"]));
	}

	#[test]
	fn includes_order_cols_even_if_not_requested() {
		let result = filter_columns_by_request(
			&set(&["id"]),
			&cols(&["id", "created_at", "amount"]),
			&cols(&["created_at"]),
			&[],
		);
		assert_eq!(result, cols(&["id", "created_at"]));
	}

	#[test]
	fn includes_distinct_cols_even_if_not_requested() {
		let result = filter_columns_by_request(
			&set(&["id"]),
			&cols(&["id", "category", "value"]),
			&[],
			&cols(&["category"]),
		);
		assert_eq!(result, cols(&["id", "category"]));
	}

	#[test]
	fn block_range_not_selected() {
		// _block_range is only used in WHERE, never in SELECT.
		let result = filter_columns_by_request(&set(&["id"]), &cols(&["id", "amount"]), &[], &[]);
		assert!(!result.iter().any(|c| c == "_block_range"), "{result:?}");
	}

	#[test]
	fn empty_requested_returns_id_only() {
		let result =
			filter_columns_by_request(&set(&[]), &cols(&["id", "name", "amount"]), &[], &[]);
		assert_eq!(result, cols(&["id"]));
	}

	#[test]
	fn raw_snake_case_name_also_matches() {
		// If the client sends the raw snake_case name (not camelCase), it should still match.
		let result = filter_columns_by_request(
			&set(&["block_number"]),
			&cols(&["id", "block_number"]),
			&[],
			&[],
		);
		assert_eq!(result, cols(&["id", "block_number"]));
	}
}

/// Reverse every ASC/DESC direction in an `ORDER BY ...` clause string.
/// Used for backward pagination (`last`): we reverse the sort so the DB gives
/// us the last N rows of the logical set, then we un-reverse the result.
pub fn reverse_order_clause(clause: &str) -> String {
	// clause looks like "ORDER BY t.id ASC" or "ORDER BY t.col1 ASC, t.col2 DESC"
	let prefix = "ORDER BY ";
	let terms = clause.trim_start_matches(prefix);
	let reversed = terms
		.split(',')
		.map(|term| {
			let t = term.trim();
			if t.ends_with(" ASC") {
				format!("{} DESC", &t[..t.len() - 4])
			} else if t.ends_with(" DESC") {
				format!("{} ASC", &t[..t.len() - 5])
			} else {
				// No explicit direction — default is ASC, so reverse to DESC
				format!("{t} DESC")
			}
		})
		.collect::<Vec<_>>()
		.join(", ");
	format!("{prefix}{reversed}")
}

pub fn parse_orderby(val: Option<&async_graphql::Value>) -> Vec<String> {
	parse_orderby_with_schema(val, None, None)
}

/// Parse orderBy enum values into SQL ORDER BY clauses.
/// When `schema` is provided, aggregate orderBy values (containing `_BY_`)
/// are expanded into correlated subqueries.
/// When `relations` (those of the table being ordered) is provided,
/// forward-relation scalar ordering (double underscore `__` pattern) is also
/// supported.
pub fn parse_orderby_with_schema(
	val: Option<&async_graphql::Value>,
	schema: Option<&str>,
	relations: Option<&TableFilterInfo>,
) -> Vec<String> {
	let arr: Vec<async_graphql::Value> = match val {
		Some(async_graphql::Value::List(list)) => list.clone(),
		Some(v @ (async_graphql::Value::Enum(_) | async_graphql::Value::String(_))) => {
			vec![v.clone()]
		},
		_ => return vec![],
	};
	arr.iter()
		.filter_map(|v| {
			let s = match v {
				async_graphql::Value::Enum(name) => name.as_str().to_string(),
				async_graphql::Value::String(s) => s.clone(),
				_ => return None,
			};
			if s == "NATURAL" {
				return None;
			}
			let (body, dir) = if s.ends_with("_ASC") {
				(&s[..s.len() - 4], "ASC")
			} else if s.ends_with("_DESC") {
				(&s[..s.len() - 5], "DESC")
			} else {
				return None;
			};

			// ── Relation orderBy: detect _BY_ pattern ────────────────
			if let Some(schema) = schema {
				if let Some(by_idx) = body.find("_BY_") {
					let after_by = &body[by_idx + 4..]; // after "_BY_"

					// Forward relation scalar: double underscore `__` separates
					// FK column from target column on the parent table.
					// Pattern: {TABLE}_BY_{FK_COL}__{TARGET_COL}
					if let Some(dunder_idx) = after_by.find("__") {
						let fk_col = after_by[..dunder_idx].to_lowercase();
						let target_col = after_by[dunder_idx + 2..].to_lowercase();
						if let Some(relations) = relations {
							if let Some(info) =
								relations.forward_relations.values().find(|r| r.fk_column == fk_col)
							{
								let sql = format!(
									"(SELECT _rel.\"{}\" FROM \"{}\".\"{}\" AS _rel WHERE _rel.\"{}\" = t.\"{}\")",
									target_col, schema, info.foreign_table, info.foreign_pk, fk_col
								);
								return Some(format!("{sql} {dir}"));
							}
						}
					}

					// Backward relation aggregate: single underscores with
					// aggregate keywords (COUNT, SUM, AVERAGE, MIN, MAX).
					let child_table = body[..by_idx].to_lowercase();
					if let Some(agg_sql) = parse_aggregate_order(schema, &child_table, after_by) {
						return Some(format!("{agg_sql} {dir}"));
					}
				}
			}

			// ── Plain column orderBy ─────────────────────────────────
			let col = body.to_lowercase();
			Some(format!("t.{col} {dir}"))
		})
		.collect()
}

/// Parse the aggregate part of an orderBy enum value and return a SQL expression.
/// `after_by` is e.g. `"AUTHOR_ID_COUNT"` or `"AUTHOR_ID_SUM_BLOCK_NUMBER"`.
fn parse_aggregate_order(schema: &str, child_table: &str, after_by: &str) -> Option<String> {
	// Split into FK part and aggregate part. The FK column is everything before
	// the aggregate keyword (COUNT, SUM, AVERAGE, MIN, MAX).
	let agg_keywords = ["_COUNT", "_SUM_", "_AVERAGE_", "_MIN_", "_MAX_"];
	for kw in &agg_keywords {
		if let Some(idx) = after_by.find(kw) {
			let fk_col = after_by[..idx].to_lowercase();
			if *kw == "_COUNT" {
				return Some(format!(
					"(SELECT COUNT(*) FROM \"{schema}\".\"{child_table}\" AS _agg WHERE _agg.\"{fk_col}\" = t.\"id\")"
				));
			}
			// Extract agg function and column
			let rest = &after_by[idx + kw.len()..]; // e.g. "BLOCK_NUMBER" for SUM_BLOCK_NUMBER
			let agg_col = rest.to_lowercase();
			let pg_func = match *kw {
				"_SUM_" => "SUM",
				"_AVERAGE_" => "AVG",
				"_MIN_" => "MIN",
				"_MAX_" => "MAX",
				_ => return None,
			};
			return Some(format!(
				"(SELECT {pg_func}(_agg.\"{agg_col}\") FROM \"{schema}\".\"{child_table}\" AS _agg WHERE _agg.\"{fk_col}\" = t.\"id\")"
			));
		}
	}
	None
}

pub fn extract_order_cols(clauses: &[String]) -> Vec<String> {
	clauses
		.iter()
		.filter_map(|c| {
			// Subquery expressions (aggregate / forward-relation ordering) are
			// self-contained and don't require an extra column in the SELECT list.
			if c.starts_with('(') {
				return None;
			}
			c.trim_start_matches("t.").split_whitespace().next().map(str::to_string)
		})
		.collect()
}

/// The column(s) that uniquely identify a row — used as the final ORDER BY
/// tiebreaker and appended to the cursor keyset so pagination is a *total*
/// order. Prefers the declared primary key; falls back to the historical
/// surrogate `_id` or the conventional `id` when no primary key is known.
pub fn unique_tiebreak_cols(primary_keys: &[String], is_historical: bool) -> Vec<String> {
	if !primary_keys.is_empty() {
		primary_keys.to_vec()
	} else if is_historical {
		vec!["_id".to_string()]
	} else {
		vec!["id".to_string()]
	}
}

/// Append unique-key tiebreaker column(s) to an `ORDER BY` clause list so the
/// ordering is total. A tiebreaker is skipped when the column already appears as
/// a leading `t.<col>` term. Tiebreakers are always ascending, matching the
/// keyset cursor comparator in [`crate::sql::pagination`].
pub fn push_tiebreaker_clauses(clauses: &mut Vec<String>, tiebreak_cols: &[String]) {
	for tb in tiebreak_cols {
		let prefix = format!("t.{tb} ");
		if !clauses.iter().any(|c| c.starts_with(&prefix)) {
			clauses.push(format!("t.{tb} ASC"));
		}
	}
}

pub fn parse_distinct(val: Option<&async_graphql::Value>) -> Vec<String> {
	let arr: Vec<async_graphql::Value> = match val {
		Some(async_graphql::Value::List(list)) => list.clone(),
		Some(v @ (async_graphql::Value::Enum(_) | async_graphql::Value::String(_))) => {
			vec![v.clone()]
		},
		_ => return vec![],
	};
	arr.iter()
		.filter_map(|v| {
			let s = match v {
				async_graphql::Value::Enum(name) => name.as_str().to_string(),
				async_graphql::Value::String(s) => s.clone(),
				_ => return None,
			};
			Some(s.to_lowercase())
		})
		.collect()
}
