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

//! Aggregate resolvers — `aggregates` and `groupedAggregates` on a connection.
//!
//! Both build one SQL expression per field the query selects (so `distinctCount { id }`
//! never touches a `json` column), run a single `SELECT … FROM table WHERE …` over the
//! connection's filter, and decode every value from the text PostgreSQL renders. The
//! aggregates themselves are described once, in [`crate::sql::aggregates`].
//!
//! The connection value must carry `_agg_ctx` (`schema`, `table`, `where_clause`, `params`, and
//! `from` when the rows do not come from the table itself):
//! a WHERE clause without cursors and pagination, so the aggregates always cover the whole
//! filtered set. Nothing else is read from the parent.

use async_graphql::{self, Value as GqlValue, context::SelectionField, dynamic::ResolverContext};
use serde_json::{Map, Value};
use tokio_postgres::Row;
use tracing::trace;

use crate::{
	resolvers::{connection::json_to_pg_params, pg_to_gql_error},
	sql::{
		aggregates::{AggColumn, AggregateSpec, AggregateTable, GroupBy},
		quote,
	},
};

/// The table a connection selects from, and the WHERE clause that defines its rows.
struct Source {
	from: String,
	params: Vec<Value>,
}

impl Source {
	fn new(ctx: &ResolverContext<'_>) -> async_graphql::Result<Self> {
		let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
		let agg_ctx = parent.get("_agg_ctx").ok_or_else(|| {
			async_graphql::Error::new("internal: the connection carries no `_agg_ctx`")
		})?;
		let text = |key: &str| agg_ctx.get(key).and_then(Value::as_str).unwrap_or("");
		// The rows of a search connection come from a function, not from the table itself.
		let rows = match agg_ctx.get("from").and_then(Value::as_str) {
			Some(from) => from.to_string(),
			None => format!("{}.{}", quote(text("schema")), quote(text("table"))),
		};
		Ok(Self {
			from: format!("FROM {rows} AS t {}", text("where_clause")),
			params: agg_ctx.get("params").and_then(Value::as_array).cloned().unwrap_or_default(),
		})
	}
}

/// Run `sql` with `params` (JSON values bound as text) and return its rows.
async fn run(
	ctx: &ResolverContext<'_>,
	sql: &str,
	params: &[Value],
) -> async_graphql::Result<Vec<Row>> {
	trace!(sql = %sql, "Executing aggregates query");
	let req_client = ctx
		.data::<std::sync::Arc<crate::db::RequestClient>>()
		.map_err(|_| async_graphql::Error::new("Missing RequestClient in context"))?;
	let pg_params = json_to_pg_params(params);
	let pg_refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
		pg_params.iter().map(|p| p.as_ref() as _).collect();
	req_client.query(sql, &pg_refs).await.map_err(pg_to_gql_error)
}

/// `selection_set` lists every field of a selection, including the ones `@skip` / `@include`
/// leave out. Computing them could fail a query TS answers.
fn is_selected(field: &SelectionField<'_>) -> bool {
	let Ok(directives) = field.directives() else { return true };
	directives.iter().all(|directive| {
		let condition = match directive.get_argument("if").map(|v| &v.node) {
			Some(GqlValue::Boolean(b)) => Some(*b),
			_ => None,
		};
		!matches!(
			(directive.name.node.as_str(), condition),
			("skip", Some(true)) | ("include", Some(false))
		)
	})
}

/// What a selection asks for: the aggregates to compute and nothing else.
struct Plan<'a> {
	count: bool,
	items: Vec<Item<'a>>,
}

/// One aggregate of one column, selected under the alias `_a{n}`.
struct Item<'a> {
	spec: &'a AggregateSpec,
	column: &'a AggColumn,
	alias: String,
}

impl<'a> Plan<'a> {
	/// Read the selection of `aggregates` / `groupedAggregates`: `sum { amount }` asks for
	/// `sum(amount)`; a column or an aggregate selected twice (under aliases) is computed once.
	fn new(at: &'a AggregateTable, field: SelectionField<'_>) -> Self {
		let mut plan = Self { count: false, items: Vec::new() };
		for selected in field.selection_set().filter(is_selected) {
			if selected.name() == "count" && at.specs.is_enabled() {
				plan.count = true;
				continue;
			}
			let Some(spec) = at.specs.aggregates.iter().find(|s| s.id == selected.name()) else {
				continue;
			};
			for leaf in selected.selection_set().filter(is_selected) {
				let Some(column) = at.column(leaf.name()).filter(|c| spec.applies_to(c.kind))
				else {
					continue;
				};
				if !plan.items.iter().any(|i| i.spec.id == spec.id && i.column.name == column.name)
				{
					let alias = format!("_a{}", plan.items.len());
					plan.items.push(Item { spec, column, alias });
				}
			}
		}
		plan
	}

	fn select_list(&self) -> Vec<String> {
		let count = self.count.then(|| "COUNT(*)::text AS \"_count\"".to_string());
		let items = self.items.iter().map(|item| {
			let column = format!("t.{}", quote(&item.column.name));
			format!("{} AS {}", item.spec.select_text(&column), quote(&item.alias))
		});
		count.into_iter().chain(items).collect()
	}

	/// The `count` and one object per aggregate, `{ "sum": { "amount": … } }`, ready for the
	/// field resolvers of the aggregate types.
	fn decode(&self, row: &Row) -> async_graphql::Result<Map<String, Value>> {
		let mut out = Map::new();
		if self.count {
			let count: String = row.try_get("_count").map_err(pg_to_gql_error)?;
			out.insert("count".to_string(), Value::String(count));
		}
		for item in &self.items {
			let text: Option<String> = row.try_get(item.alias.as_str()).map_err(pg_to_gql_error)?;
			let value = item.spec.decode(item.column.kind, text.as_deref());
			if let Value::Object(columns) =
				out.entry(item.spec.id).or_insert_with(|| Value::Object(Map::new()))
			{
				columns.insert(item.column.field.clone(), value);
			}
		}
		Ok(out)
	}
}

/// Resolve `aggregates`: one row of aggregates over every row of the connection.
pub async fn resolve_aggregates(
	ctx: &ResolverContext<'_>,
	at: &AggregateTable,
) -> async_graphql::Result<Value> {
	let source = Source::new(ctx)?;
	let plan = Plan::new(at, ctx.field());
	let select = plan.select_list();
	if select.is_empty() {
		// Only `keys` / `__typename` asked for: nothing to compute.
		return Ok(Value::Object(Map::new()));
	}

	let sql = format!("SELECT {} {}", select.join(", "), source.from);
	let rows = run(ctx, &sql, &source.params).await?;
	let row = rows
		.first()
		.ok_or_else(|| async_graphql::Error::new("aggregates returned no row"))?;
	Ok(Value::Object(plan.decode(row)?))
}

/// Most values `groupBy` takes. Every entry is a `keys` slot in every group, repeats included:
/// PostGraphile gives a column named twice a key for each, and the reply grows with the list
/// times the number of groups. A client application sends one.
const MAX_GROUP_BY: usize = 32;

fn check_group_by_len(len: usize) -> async_graphql::Result<()> {
	if len > MAX_GROUP_BY {
		return Err(async_graphql::Error::new(format!(
			"groupBy takes at most {MAX_GROUP_BY} values, and this one has {len}."
		)));
	}
	Ok(())
}

/// The `groupBy` argument as the values it names. A single value is a list of one.
fn group_by_values<'a>(
	ctx: &ResolverContext<'_>,
	at: &'a AggregateTable,
) -> async_graphql::Result<Vec<&'a GroupBy>> {
	let names = match ctx.args.get("groupBy").map(|v| v.as_value().clone()) {
		Some(GqlValue::List(list)) => list,
		Some(single @ (GqlValue::Enum(_) | GqlValue::String(_))) => vec![single],
		_ => vec![],
	};
	check_group_by_len(names.len())?;
	names
		.iter()
		.map(|name| {
			let name = match name {
				GqlValue::Enum(name) => name.as_str(),
				GqlValue::String(name) => name.as_str(),
				other => return Err(async_graphql::Error::new(format!("Invalid groupBy: {other}"))),
			};
			at.group_by_value(name)
				.ok_or_else(|| async_graphql::Error::new(format!("Unknown groupBy value {name}")))
		})
		.collect()
}

/// Resolve `groupedAggregates`: one object per group, in the order PostgreSQL returns them.
///
/// Every `groupBy` entry is its own `keys` slot, rendered by PostgreSQL as `(expr)::text`, so
/// every type reads as it does in the TS service. With `groupBy: []` the whole set is one group.
pub async fn resolve_grouped_aggregates(
	ctx: &ResolverContext<'_>,
	at: &AggregateTable,
) -> async_graphql::Result<Vec<Value>> {
	let source = Source::new(ctx)?;
	let group_by = group_by_values(ctx, at)?;
	let mut params = source.params.clone();
	let having = match ctx.args.get("having").map(|input| input.as_value()) {
		None | Some(GqlValue::Null) => None,
		Some(input) => at
			.having_sql(input, &mut params, "t")
			.map_err(|e| async_graphql::Error::new(e.to_string()))?,
	};
	// Only a condition that filters something needs a group to filter: `having: {}` is fine.
	if having.is_some() && group_by.is_empty() {
		return Err(async_graphql::Error::new(
			"Must not provide having without also providing groupBy",
		));
	}

	let plan = Plan::new(at, ctx.field());
	let mut select: Vec<String> = group_by
		.iter()
		.enumerate()
		.map(|(i, g)| format!("({})::text AS \"_k{i}\"", g.expression("t")))
		.collect();
	select.extend(plan.select_list());
	// TS always selects `sum(1)` (`__force_aggregate__`). With an aggregate in the select list
	// PostgreSQL plans a hash aggregate, and its group order is the order clients see; without
	// one it sorts, and the groups come back in another order.
	select.push("sum(1) AS \"_force_aggregate\"".to_string());

	let mut sql = format!("SELECT {} {}", select.join(", "), source.from);
	if !group_by.is_empty() {
		let expressions: Vec<_> = group_by.iter().map(|g| g.expression("t")).collect();
		sql.push_str(&format!(" GROUP BY {}", expressions.join(", ")));
	}
	if let Some(having) = having {
		sql.push_str(&format!(" HAVING {having}"));
	}

	run(ctx, &sql, &params)
		.await?
		.iter()
		.map(|row| {
			let mut group = plan.decode(row)?;
			let keys = (0..group_by.len())
				.map(|i| {
					let key: Option<String> =
						row.try_get(format!("_k{i}").as_str()).map_err(pg_to_gql_error)?;
					Ok(key.map_or(Value::Null, Value::String))
				})
				.collect::<async_graphql::Result<Vec<_>>>()?;
			group.insert("keys".to_string(), Value::Array(keys));
			Ok(Value::Object(group))
		})
		.collect()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn group_by_is_bounded() {
		assert!(check_group_by_len(MAX_GROUP_BY).is_ok());
		assert_eq!(
			check_group_by_len(MAX_GROUP_BY + 1).unwrap_err().message,
			format!(
				"groupBy takes at most {MAX_GROUP_BY} values, and this one has {}.",
				MAX_GROUP_BY + 1
			)
		);
	}
}
