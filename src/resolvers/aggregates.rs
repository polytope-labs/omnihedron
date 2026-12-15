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
//! The connection value must carry `_agg_ctx` (`from`, `where_clause`, `params` and
//! `parent_values`): the rows of the connection with a WHERE clause that has no cursors and no
//! pagination, so the aggregates always cover the whole filtered set. Under a parent row the
//! clause reads the values of the parent, and the statement goes through the dataloader, which
//! runs it once for all the parents of a page. Nothing else is read from the parent.

use async_graphql::{self, Value as GqlValue, context::SelectionField, dynamic::ResolverContext};
use serde_json::{Map, Value};
use tokio_postgres::Row;

use crate::{
	resolvers::{connection::run, pg_to_gql_error},
	sql::{
		aggregates::{AggColumn, AggregateSpec, AggregateTable, GroupBy},
		quote,
	},
};

/// The rows of a connection, and the WHERE clause that defines them.
struct Source {
	from: String,
	params: Vec<Value>,
	/// The values of the parent that `from` reads: none for a connection of the query.
	parent_values: Vec<Option<String>>,
}

impl Source {
	fn new(ctx: &ResolverContext<'_>) -> async_graphql::Result<Self> {
		let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
		let agg_ctx = parent.get("_agg_ctx").ok_or_else(|| {
			async_graphql::Error::new("internal: the connection carries no `_agg_ctx`")
		})?;
		let text = |key: &str| agg_ctx.get(key).and_then(Value::as_str).unwrap_or("");
		Ok(Self {
			// The table, or for a search connection the function that returns the rows.
			from: format!("FROM {} AS t {}", text("from"), text("where_clause")),
			params: agg_ctx.get("params").and_then(Value::as_array).cloned().unwrap_or_default(),
			parent_values: agg_ctx
				.get("parent_values")
				.and_then(Value::as_array)
				.map(|values| values.iter().map(|v| v.as_str().map(str::to_string)).collect())
				.unwrap_or_default(),
		})
	}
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
	let rows = run(ctx, &sql, &source.params, &source.parent_values).await?;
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

/// Most groups `groupedAggregates` returns. A client counts the groups it is given, so a list that
/// stops short would be a wrong answer, and a list that never stops is a response of any size:
/// above this the field is an error that says so. A client application counts one group for each
/// filled order (`groupBy: [ORDER_ID]`): production had 1,564 on 2026-12-04, so the bound leaves
/// it room to grow by sixty times.
const MAX_GROUPS: usize = 100_000;

/// Resolve `groupedAggregates`: one object per group, by the values of its `groupBy`, the
/// smallest first and a `NULL` after every other value.
///
/// Every `groupBy` entry is its own `keys` slot, rendered by PostgreSQL as `(expr)::text`, so
/// every type reads as it does in the TS service. With `groupBy: []` the whole set is one group.
/// TS lists the groups as PostgreSQL's hash aggregate produces them, in an order that follows the
/// plan, so a client that draws them as they come can see them in another order after the table
/// has grown; 1.x ordered them by their keys, and so does this.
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
	// Without an aggregate in the select list an empty `groupBy` would be a row for every row, and
	// not one group. TS selects the same `sum(1)` (`__force_aggregate__`).
	select.push("sum(1) AS \"_force_aggregate\"".to_string());

	let mut sql = format!("SELECT {} {}", select.join(", "), source.from);
	if !group_by.is_empty() {
		let expressions: Vec<_> = group_by.iter().map(|g| g.expression("t")).collect();
		sql.push_str(&format!(" GROUP BY {}", expressions.join(", ")));
	}
	if let Some(having) = having {
		sql.push_str(&format!(" HAVING {having}"));
	}
	if !group_by.is_empty() {
		// By the values grouped on, not by their text, and the `NULL`s last, whatever the type.
		let order: Vec<_> = group_by
			.iter()
			.map(|g| format!("{} ASC NULLS LAST", g.expression("t")))
			.collect();
		sql.push_str(&format!(" ORDER BY {}", order.join(", ")));
		// One more than the most there may be says whether there are more, without counting.
		params.push(Value::from(MAX_GROUPS as i64 + 1));
		sql.push_str(&format!(" LIMIT ${}", params.len()));
	}

	let rows = run(ctx, &sql, &params, &source.parent_values).await?;
	if rows.len() > MAX_GROUPS {
		return Err(async_graphql::Error::new(format!(
			"groupedAggregates would return more than {MAX_GROUPS} groups, which is the most it \
			 returns. Narrow the rows with `filter`, group by fewer values, or keep the groups \
			 that matter with `having`."
		)));
	}
	rows.iter()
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

	/// The smallest `id` of each group of `{ items { groupedAggregates(<arguments>) } }`, which
	/// says which group it is. (A `NULL` key is an error in `keys`, in the TypeScript service as
	/// well.)
	async fn groups(
		scratch: &crate::schema::testing::Scratch,
		schema: &(async_graphql::dynamic::Schema, std::sync::Arc<crate::config::Config>),
		arguments: &str,
	) -> Vec<i64> {
		let query = format!("{{ items {{ groupedAggregates({arguments}) {{ min {{ id }} }} }} }}");
		let answer = scratch.query(schema, &query).await;
		assert!(answer["errors"].is_null(), "{query}: {answer}");
		let groups = answer["data"]["items"]["groupedAggregates"].as_array().expect("groups");
		groups.iter().map(|group| group["min"]["id"].as_i64().expect("an id")).collect()
	}

	/// The groups come in the order of their keys, and the same order whatever the plan: by the
	/// values grouped on (`9` before `10`, which their text does not give) with the `NULL`s last.
	/// The TypeScript service lists them as the hash aggregate produces them.
	#[tokio::test]
	async fn the_groups_come_in_the_order_of_their_keys() {
		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}.items (id int PRIMARY KEY, kind text, n int, day date); \
			INSERT INTO {s}.items VALUES (1, 'b', 100, '2026-02-01'), (2, 'a', 9, '2026-10-01'), \
			  (3, NULL, 10, NULL), (4, 'c', 100, '2026-02-01'), (5, 'a', 10, '2026-9-01'), \
			  (6, 'b', NULL, '2026-10-01'), (7, NULL, 9, '2026-02-01'), (8, 'a', 9, '2026-10-01');";
		let Some(scratch) = Scratch::create("grouporder", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		// The groups are `a` (ids 2, 5, 8), `b` (1, 6), `c` (4) and the `NULL`s (3, 7).
		assert_eq!(groups(&scratch, &schema, "groupBy: [KIND]").await, [2, 1, 4, 3]);
		// 9 (2, 7, 8), 10 (3, 5), 100 (1, 4) and `NULL` (6): not "10", "100" and "9".
		assert_eq!(groups(&scratch, &schema, "groupBy: [N]").await, [2, 3, 1, 6]);
		// A later value breaks the tie of an earlier one, and a `NULL` comes last in its place:
		// (a, 9), (a, 10), (b, 100), (b, NULL), (c, 100), (NULL, 9), (NULL, 10).
		assert_eq!(groups(&scratch, &schema, "groupBy: [KIND, N]").await, [2, 5, 1, 6, 4, 7, 3]);
		// A date is ordered as a date: 2026-02-01, 2026-09-01, 2026-10-01 and `NULL`.
		assert_eq!(groups(&scratch, &schema, "groupBy: [DAY]").await, [1, 5, 2, 3]);
		assert_eq!(groups(&scratch, &schema, "groupBy: []").await, [1]);
		scratch.remove().await;
	}

	/// A client counts the groups it reads: past the bound the field is an error that names it, and
	/// the bound itself still answers.
	#[tokio::test]
	async fn the_groups_are_bounded_and_the_bound_is_an_error_not_a_cut() {
		use crate::schema::testing::Scratch;
		let ddl = format!(
			"CREATE TABLE {{s}}.items (id int PRIMARY KEY, k int NOT NULL); \
			 INSERT INTO {{s}}.items SELECT g, g FROM generate_series(1, {}) g;",
			MAX_GROUPS + 1
		);
		let Some(scratch) = Scratch::create("groupbound", &ddl, 2).await else { return };
		let schema = scratch.schema(&["--unsafe"]).await;
		let query = |filter: &str| {
			format!("{{ items{filter} {{ groupedAggregates(groupBy: [K]) {{ keys }} }} }}")
		};
		let exactly = scratch
			.query(
				&schema,
				&query(&format!("(filter: {{ k: {{ lessThanOrEqualTo: {MAX_GROUPS} }} }})")),
			)
			.await;
		assert!(exactly["errors"].is_null(), "{}", exactly["errors"]);
		assert_eq!(
			exactly["data"]["items"]["groupedAggregates"].as_array().map(Vec::len),
			Some(MAX_GROUPS)
		);
		let one_more = scratch.query(&schema, &query("")).await;
		let message = one_more["errors"][0]["message"].as_str().expect("an error");
		assert!(message.contains("more than 100000 groups"), "{message}");
		assert_eq!(
			one_more["data"]["items"],
			serde_json::Value::Null,
			"nothing is cut: {one_more}"
		);
		scratch.remove().await;
	}

	/// The aggregates under each parent of a page are that parent's own, and each field costs one
	/// statement for the whole page: not one for every parent, which a request could multiply with
	/// aliases until it ran out of statements. A parent with no rows is told so (`count` 0).
	#[tokio::test]
	async fn aggregates_under_many_parents_are_their_own_and_cost_one_statement_per_field() {
		use serde_json::json;

		use crate::schema::testing::{Scratch, query_counting};
		let ddl = "CREATE TABLE {s}.owners (id int PRIMARY KEY); \
			CREATE TABLE {s}.pets (id int PRIMARY KEY, owner_id int NOT NULL REFERENCES {s}.owners (id), size int NOT NULL); \
			INSERT INTO {s}.owners SELECT g FROM generate_series(1, 100) g; \
			INSERT INTO {s}.pets SELECT row_number() OVER (ORDER BY o.id, k), o.id, (o.id + k) % 4 \
			FROM {s}.owners o, generate_series(1, 6) k WHERE k <= o.id % 7 ORDER BY o.id, k;";
		let Some(scratch) = Scratch::create("aggparents", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		// Each field of the aggregates, under a few aliases.
		let aliases = 5;
		let fields: String = (0..aliases)
			.map(|i| {
				format!(
					"a{i}: pets {{ aggregates {{ count sum {{ size }} }} }} \
					 g{i}: pets {{ groupedAggregates(groupBy: [SIZE]) {{ keys count }} }} "
				)
			})
			.collect();
		let query = |parents: usize| {
			format!("{{ owners(orderBy: ID_ASC, first: {parents}) {{ nodes {{ id {fields} }} }} }}")
		};

		let mut statements = Vec::new();
		for parents in [1, 100] {
			let (answer, ran) = query_counting(&scratch.pool, &schema, &query(parents)).await;
			assert!(answer["errors"].is_null(), "{answer}");
			let owners = answer["data"]["owners"]["nodes"].as_array().expect("owners");
			assert_eq!(owners.len(), parents);
			for owner in owners {
				let id = owner["id"].as_i64().unwrap();
				// The pets of an owner: `id % 7` of them, of the sizes `(id + k) % 4`.
				let sizes: Vec<i64> = (1..=(id % 7)).map(|k| (id + k) % 4).collect();
				let mut groups: Vec<(i64, usize)> = Vec::new();
				for size in 0..4 {
					let n = sizes.iter().filter(|s| **s == size).count();
					if n > 0 {
						groups.push((size, n));
					}
				}
				for i in 0..aliases {
					assert_eq!(
						owner[format!("a{i}")]["aggregates"],
						json!({ "count": sizes.len().to_string(), "sum": { "size": sizes.iter().sum::<i64>().to_string() } }),
						"owner {id}"
					);
					let grouped: Vec<(String, String)> =
						owner[format!("g{i}")]["groupedAggregates"]
							.as_array()
							.unwrap()
							.iter()
							.map(|group| {
								(
									group["keys"][0].as_str().unwrap().to_string(),
									group["count"].as_str().unwrap().to_string(),
								)
							})
							.collect();
					let expected: Vec<(String, String)> =
						groups.iter().map(|(size, n)| (size.to_string(), n.to_string())).collect();
					assert_eq!(grouped, expected, "owner {id}");
				}
			}
			statements.push(ran);
		}
		// The page of owners, and a statement for each field, for one owner and for a hundred.
		assert_eq!(statements, [1 + 2 * aliases, 1 + 2 * aliases]);
		scratch.remove().await;
	}
}
