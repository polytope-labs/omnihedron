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

//! The values of a table's `orderBy` and `distinct` enums.
//!
//! One list drives both the schema (the enum's values) and the resolvers (what a value
//! means), so a name is never parsed back into SQL. The values and their order follow
//! the PostGraphile plugins that produce them:
//!
//! 1. `NATURAL`;
//! 2. every column, ascending and descending (`PgOrderAllColumnsPlugin`);
//! 3. `PRIMARY_KEY_ASC`/`DESC` (`PgOrderByPrimaryKeyPlugin`);
//! 4. per backward relation, the count and every aggregate of every column of the related table
//!    (`PgOrderByAggregatesPlugin`, `@graphile/pg-aggregates`);
//! 5. per forward relation, the columns of the referenced table, and per backward relation the
//!    count of related rows (or, for a one-to-one relation, its columns)
//!    (`@graphile-contrib/pg-order-by-related`).

use std::collections::{HashMap, HashSet};

use tracing::warn;

use crate::{
	introspection::model::{ForeignKey, TableInfo},
	schema::{
		inflector::{
			backward_relation_connection_name, column_enum_name, constant_case, is_enum_value_name,
			is_graphql_name, related_count_order_prefix, related_order_prefix, to_screaming_snake,
		},
		registry::warn_later,
	},
	sql::{
		aggregates::{PgKind, Specs},
		ordering::{OrderItem, OrderSpec, column_expr, is_wide},
		qualified, quote,
	},
};

/// One value of an `orderBy` enum.
#[derive(Clone, Debug)]
pub struct OrderValue {
	pub name: String,
	pub item: OrderItem,
}

/// What a request needs to know to build the values of one table.
pub struct OrderContext<'a> {
	pub schema: &'a str,
	pub all_tables: &'a [TableInfo],
	/// Relation aggregates (`--aggregate`).
	pub aggregates: bool,
	/// Historical tables are filtered by `_block_range` where the TS plugins do so.
	pub no_historical: bool,
}

/// The `orderBy` values of `table`, in the order PostGraphile lists them.
pub fn order_values(table: &TableInfo, ctx: &OrderContext<'_>) -> Vec<OrderValue> {
	let mut values = vec![OrderValue {
		name: "NATURAL".to_string(),
		item: OrderItem { alias: None, specs: vec![], unique: false },
	}];

	for column in table.columns.iter().filter(|c| !c.omit.order) {
		let base = column_enum_name(&column.name);
		let spec = |ascending| OrderSpec {
			expr: column_expr(&column.name),
			ascending,
			wide: is_wide(column),
			// What the database enforces, not what a client is told: a `@notNull` tag is no
			// guarantee for a cursor.
			nullable: !column.not_null,
		};
		// A unique index allows any number of NULLs, so a column that can hold one does not
		// identify a row: the key is appended, as for a column that is not unique at all.
		let unique = column.is_unique && column.not_null;
		for (suffix, ascending) in [("ASC", true), ("DESC", false)] {
			let name = format!("{base}_{suffix}");
			let item = OrderItem {
				alias: Some(name.to_lowercase()),
				specs: vec![spec(ascending)],
				unique,
			};
			values.push(OrderValue { name, item });
		}
	}

	if !table.primary_keys.is_empty() {
		for (suffix, ascending) in [("ASC", true), ("DESC", false)] {
			values.push(OrderValue {
				name: format!("PRIMARY_KEY_{suffix}"),
				item: OrderItem {
					alias: Some(format!("primary_key_{}", suffix.to_lowercase())),
					specs: table
						.primary_keys
						.iter()
						.map(|key| OrderSpec {
							expr: column_expr(key),
							ascending,
							wide: table.column_even_if_hidden(key).is_some_and(is_wide),
							nullable: table.column_even_if_hidden(key).is_none_or(|c| !c.not_null),
						})
						.collect(),
					unique: true,
				},
			});
		}
	}

	let historical = table.is_historical && !ctx.no_historical;
	for (child, fk) in backward_relations(table, ctx.all_tables) {
		// Ordering by an aggregate of a one-to-one relation makes no sense.
		if child.is_unique_constraint(&[fk.column.as_str()]) {
			continue;
		}
		values.extend(aggregate_values(table, child, fk, ctx, historical));
	}

	for fk in &table.foreign_keys {
		if let Some(parent) = ctx.all_tables.iter().find(|t| t.name == fk.foreign_table) {
			let prefix = related_order_prefix(&parent.name, &fk.column);
			let matches = format!(
				"(t.{} = {}.{})",
				quote(&fk.column),
				qualified(ctx.schema, &parent.name),
				quote(&fk.foreign_column)
			);
			values.extend(related_column_values(&prefix, parent, &matches, ctx.schema));
		}
	}

	for (child, fk) in backward_relations(table, ctx.all_tables) {
		let matches = format!(
			"(t.{} = {}.{})",
			quote(&fk.foreign_column),
			qualified(ctx.schema, &child.name),
			quote(&fk.column)
		);
		if child.is_unique_constraint(&[fk.column.as_str()]) {
			let prefix = related_order_prefix(&child.name, &fk.column);
			values.extend(related_column_values(&prefix, child, &matches, ctx.schema));
		} else {
			let prefix = related_count_order_prefix(&child.name, &fk.column);
			let count = format!(
				"(SELECT count(*) FROM {} WHERE {matches})",
				qualified(ctx.schema, &child.name)
			);
			values.extend(directed(&format!("{prefix}__COUNT"), &count, false, Holds::COUNT));
		}
	}

	// Two values with one name (relations that inflect alike, columns whose enum names are the
	// same) are one value of the enum, and the first is the one that means something: the enum
	// and the resolvers read this list and no other.
	let mut seen = HashSet::new();
	let before = values.len();
	values.retain(|v| seen.insert(v.name.clone()));
	if values.len() < before {
		let (table, dropped) = (table.name.clone(), before - values.len());
		warn_later(move || {
			warn!(
				table = ?table,
				dropped,
				"orderBy values share a name with an earlier one — only the first of each is kept"
			);
		});
	}
	values
}

/// The `distinct` enum of `table`: `COLUMN` for every exposed column whose name does not start
/// with `_` (`PgDistinctPlugin.ts`), upper-cased like the plugin does it. The plugin does not
/// look at `@omit`, so it lists the columns the schema hides; those are left out here. So is a
/// column whose upper-cased name is not a GraphQL name (`my col`): the plugin uses the name as it
/// is in the database, which the other values of the column do not.
pub fn distinct_values(table: &TableInfo) -> Vec<String> {
	let mut seen = HashSet::new();
	table
		.columns
		.iter()
		.filter(|c| !c.name.starts_with('_'))
		.map(|c| to_screaming_snake(&c.name))
		.filter(|name| is_enum_value_name(name) && seen.insert(name.clone()))
		.collect()
}

/// The name of the `distinct` enum of `table`, which PostGraphile makes from the table's name in
/// the database. A table that omits `order` has none (`PgDistinctPlugin.ts`), and neither has one
/// with no column to list (an enum without values is not valid GraphQL) or whose name in the
/// database makes an invalid one (`my-table_distinct_enum`: the reference does not start).
/// Nothing then takes a `distinct` argument.
pub fn distinct_enum(table: &TableInfo) -> Option<String> {
	let name = format!("{}_distinct_enum", table.name);
	(!table.omit.order && is_graphql_name(&name) && !distinct_values(table).is_empty())
		.then_some(name)
}

/// The column a `distinct` value stands for. The plugin lower-cases the value and
/// ignores it when no column has that exact name (a column with capitals, such as
/// `chainId`, can therefore never be distinct).
pub fn distinct_column<'a>(table: &'a TableInfo, value: &str) -> Option<&'a str> {
	let name = value.to_lowercase();
	table.columns.iter().find(|c| c.name == name).map(|c| c.name.as_str())
}

/// Order values by the count or an aggregate of related rows
/// (`PgOrderByAggregatesPlugin.ts`).
fn aggregate_values(
	table: &TableInfo,
	child: &TableInfo,
	fk: &ForeignKey,
	ctx: &OrderContext<'_>,
	historical: bool,
) -> Vec<OrderValue> {
	let relation = backward_relation_connection_name(table, child, fk);
	let from = qualified(ctx.schema, &child.name);
	// The rows counted are those visible at the height of the request. The condition is
	// present when the table that is ordered is historical, as in the plugin.
	let mut conditions = format!("_agg.{} = t.{}", quote(&fk.column), quote(&fk.foreign_column));
	if historical {
		conditions.push_str(" AND _agg._block_range @> {H}");
	}

	let mut values = directed(
		&constant_case(&format!("{relation}-count")),
		&format!("(SELECT count(*) FROM {from} _agg WHERE ({conditions}))"),
		true,
		Holds::COUNT,
	);
	// `--aggregate=false` empties the specs but keeps the count.
	for spec in Specs::new(ctx.aggregates).aggregates {
		for column in &child.columns {
			let aggregate = spec.expression(&format!("_agg.{}", quote(&column.name)));
			let holds = Holds { wide: spec.is_wide(PgKind::of(column)), nullable: !spec.non_null };
			values.extend(directed(
				&constant_case(&format!("{relation}-{}-{}", spec.id, column.name)),
				&format!("(SELECT {aggregate} FROM {from} _agg WHERE ({conditions}))"),
				true,
				holds,
			));
		}
	}
	values
}

/// `{PREFIX}__{COLUMN}_ASC/DESC` for every exposed column of `related` that may be ordered by
/// (`pg-order-by-related`): the value of the column in the one related row.
fn related_column_values(
	prefix: &str,
	related: &TableInfo,
	matches: &str,
	schema: &str,
) -> Vec<OrderValue> {
	let mut values = Vec::new();
	for column in related.columns.iter().filter(|c| !c.omit.order) {
		let expr = format!(
			"(SELECT {} FROM {} WHERE {matches})",
			quote(&column.name),
			qualified(schema, &related.name)
		);
		let name = format!("{prefix}__{}", column_enum_name(&column.name));
		// The related row may be missing, whatever the column says.
		let holds = Holds { wide: is_wide(column), nullable: true };
		values.extend(directed(&name, &expr, false, holds));
	}
	values
}

/// What a value that is ordered by can hold, which its cursor and the condition on it depend on.
#[derive(Clone, Copy)]
struct Holds {
	/// An `int8` or a `numeric`, which a cursor writes exactly.
	wide: bool,
	/// NULL: no related row, no rows to aggregate.
	nullable: bool,
}

impl Holds {
	const COUNT: Holds = Holds { wide: true, nullable: false };
}

/// `{base}_ASC` and `{base}_DESC` for one expression. Aggregate values name their
/// cursors in upper case, the others in lower case, as the plugins do.
fn directed(base: &str, expr: &str, upper_alias: bool, holds: Holds) -> Vec<OrderValue> {
	[("ASC", true), ("DESC", false)]
		.into_iter()
		.map(|(suffix, ascending)| {
			let name = format!("{base}_{suffix}");
			OrderValue {
				item: OrderItem {
					alias: Some(if upper_alias { name.clone() } else { name.to_lowercase() }),
					specs: vec![OrderSpec {
						expr: expr.to_string(),
						ascending,
						wide: holds.wide,
						nullable: holds.nullable,
					}],
					unique: false,
				},
				name,
			}
		})
		.collect()
}

/// The tables that reference `table`, with the foreign key that does.
fn backward_relations<'a>(
	table: &'a TableInfo,
	all_tables: &'a [TableInfo],
) -> impl Iterator<Item = (&'a TableInfo, &'a ForeignKey)> {
	all_tables.iter().flat_map(move |other| {
		other
			.foreign_keys
			.iter()
			.filter(move |fk| fk.foreign_table == table.name)
			.map(move |fk| (other, fk))
	})
}

/// `orderBy` values by name, for the resolvers. [`order_values`] has already left out the repeats.
pub fn order_map(values: Vec<OrderValue>) -> HashMap<String, OrderItem> {
	values.into_iter().map(|v| (v.name, v.item)).collect()
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::introspection::model::{ColumnInfo, ForeignKey, SmartTags};

	fn column(name: &str, udt: &str) -> ColumnInfo {
		ColumnInfo {
			name: name.to_string(),
			pg_type: udt.to_string(),
			udt_name: udt.to_string(),
			is_nullable: true,
			..Default::default()
		}
	}

	fn table(name: &str, columns: &[(&str, &str)], pk: &str, fks: Vec<ForeignKey>) -> TableInfo {
		let mut table = TableInfo::new(name, columns.iter().map(|(n, t)| column(n, t)).collect());
		table.primary_keys = vec![pk.to_string()];
		table.foreign_keys = fks;
		table.is_historical = true;
		table
	}

	fn fk(column: &str, foreign_table: &str, tag: Option<&str>) -> ForeignKey {
		ForeignKey {
			constraint_name: String::new(),
			column: column.to_string(),
			foreign_table: foreign_table.to_string(),
			foreign_column: "id".to_string(),
			smart_tags: SmartTags {
				foreign_field_name: tag.map(str::to_string),
				..Default::default()
			},
		}
	}

	fn tables() -> Vec<TableInfo> {
		vec![
			table(
				"test_authors",
				&[("id", "text"), ("name", "text"), ("_id", "uuid"), ("_block_range", "int8range")],
				"_id",
				vec![],
			),
			table(
				"test_books",
				&[
					("id", "text"),
					("creator_id", "text"),
					("pages", "int8"),
					("_id", "uuid"),
					("_block_range", "int8range"),
				],
				"_id",
				vec![fk("creator_id", "test_authors", Some("books"))],
			),
		]
	}

	fn names(values: &[OrderValue]) -> Vec<&str> {
		values.iter().map(|v| v.name.as_str()).collect()
	}

	#[test]
	fn plain_columns_then_primary_key() {
		let all = tables();
		let ctx = OrderContext {
			schema: "app",
			all_tables: &all,
			aggregates: false,
			no_historical: false,
		};
		let values = order_values(&all[1], &ctx);
		let names = names(&values);
		assert_eq!(
			&names[..8],
			[
				"NATURAL",
				"ID_ASC",
				"ID_DESC",
				"CREATOR_ID_ASC",
				"CREATOR_ID_DESC",
				"PAGES_ASC",
				"PAGES_DESC",
				"PRIMARY_KEY_ASC"
			]
		);
		let pk = values.iter().find(|v| v.name == "PRIMARY_KEY_DESC").unwrap();
		assert!(pk.item.unique);
		assert_eq!(pk.item.alias.as_deref(), Some("primary_key_desc"));
		assert_eq!(pk.item.specs[0].expr, "t.\"_id\"");
		assert!(!pk.item.specs[0].ascending);
	}

	#[test]
	fn parent_columns_are_ordering_values_of_the_child() {
		let all = tables();
		let ctx = OrderContext {
			schema: "app",
			all_tables: &all,
			aggregates: true,
			no_historical: false,
		};
		let values = order_values(&all[1], &ctx);
		let name = values
			.iter()
			.find(|v| v.name == "TEST_AUTHOR_BY_CREATOR_ID__NAME_DESC")
			.unwrap();
		assert_eq!(name.item.alias.as_deref(), Some("test_author_by_creator_id__name_desc"));
		assert_eq!(
			name.item.specs[0].expr,
			"(SELECT \"name\" FROM \"app\".\"test_authors\" WHERE (t.\"creator_id\" = \"app\".\"test_authors\".\"id\"))"
		);
	}

	#[test]
	fn children_are_counted_and_aggregated_under_the_relation_name() {
		let all = tables();
		let ctx = OrderContext {
			schema: "app",
			all_tables: &all,
			aggregates: true,
			no_historical: false,
		};
		let values = order_values(&all[0], &ctx);
		let names = names(&values);
		assert!(names.contains(&"BOOKS_COUNT_ASC"), "{names:?}");
		assert!(names.contains(&"BOOKS_DISTINCT_COUNT_CREATOR_ID_DESC"));
		assert!(names.contains(&"BOOKS_STDDEV_SAMPLE_PAGES_ASC"));
		// The reference also orders by an aggregate of `_block_range`, and of a column tagged
		// `@omit`: what is hidden is not offered.
		assert!(!names.iter().any(|n| n.contains("BLOCK_RANGE")), "{names:?}");
		assert!(names.contains(&"TEST_BOOKS_BY_CREATOR_ID__COUNT_DESC"));
		assert!(!names.contains(&"BOOKS_SUM__ID_ASC"));
		let count = values.iter().find(|v| v.name == "BOOKS_COUNT_ASC").unwrap();
		// Aggregate values name their cursors in upper case; they count the rows visible
		// at the requested height.
		assert_eq!(count.item.alias.as_deref(), Some("BOOKS_COUNT_ASC"));
		assert!(
			count.item.specs[0].expr.ends_with("_agg._block_range @> {H}))"),
			"{}",
			count.item.specs[0].expr
		);
	}

	#[test]
	fn only_the_count_remains_without_the_flag() {
		let all = tables();
		let ctx = OrderContext {
			schema: "app",
			all_tables: &all,
			aggregates: false,
			no_historical: false,
		};
		let values = order_values(&all[0], &ctx);
		let books: Vec<&str> =
			names(&values).into_iter().filter(|n| n.starts_with("BOOKS_")).collect();
		assert_eq!(books, ["BOOKS_COUNT_ASC", "BOOKS_COUNT_DESC"]);
		assert!(names(&values).contains(&"TEST_BOOKS_BY_CREATOR_ID__COUNT_ASC"));
	}

	#[test]
	fn distinct_skips_underscore_columns_and_keeps_capitals_inert() {
		let t = table("t", &[("id", "text"), ("chainId", "text"), ("_id", "uuid")], "_id", vec![]);
		assert_eq!(distinct_values(&t), ["ID", "CHAINID"]);
		assert_eq!(distinct_column(&t, "ID"), Some("id"));
		assert_eq!(distinct_column(&t, "CHAINID"), None);
	}

	/// Whether every `"` of `sql` is a quoted identifier that is closed, with a `"` inside one
	/// written twice.
	fn quotes_balance(sql: &str) -> bool {
		let (mut inside, mut chars) = (false, sql.chars().peekable());
		while let Some(c) = chars.next() {
			match (c, inside) {
				('"', false) => inside = true,
				('"', true) if chars.peek() == Some(&'"') => {
					chars.next();
				},
				('"', true) => inside = false,
				_ => {},
			}
		}
		!inside
	}

	/// A schema, a table and a column may have a `"` in their names, and nothing about them may end
	/// the identifier a statement has them in: the `orderBy` expressions of every kind quote them.
	#[test]
	fn the_names_in_order_expressions_are_quoted_with_the_quote_doubled() {
		let mut parent = table(
			"par\"ents",
			&[("id", "text"), ("na\"me", "int8"), ("_id", "uuid"), ("_block_range", "int8range")],
			"_id",
			vec![],
		);
		parent.is_historical = true;
		let mut child = table(
			"chi\"ldren",
			&[("id", "text"), ("par\"ent_id", "text"), ("we\"ight", "int8")],
			"id",
			vec![ForeignKey {
				constraint_name: String::new(),
				column: "par\"ent_id".to_string(),
				foreign_table: "par\"ents".to_string(),
				foreign_column: "id".to_string(),
				smart_tags: SmartTags::default(),
			}],
		);
		child.is_historical = false;
		let all = [parent, child];
		let ctx = OrderContext {
			schema: "sch\"ema",
			all_tables: &all,
			aggregates: true,
			no_historical: false,
		};
		let mut expressions = 0;
		for table in &all {
			for value in order_values(table, &ctx) {
				for spec in &value.item.specs {
					expressions += 1;
					assert!(quotes_balance(&spec.expr), "{}: {}", value.name, spec.expr);
				}
			}
		}
		assert!(expressions > 40, "{expressions}");
		// What names the related rows is quoted as one identifier each: the schema, the table, the
		// key and the column.
		let by_parent = order_values(&all[1], &ctx);
		let name = by_parent
			.iter()
			.find(|v| v.name.ends_with("__NA_ME_ASC") || v.name.contains("NA_ME"))
			.expect("a value that orders by the column of the parent");
		assert!(
			name.item.specs[0]
				.expr
				.contains(r#"SELECT "na""me" FROM "sch""ema"."par""ents""#),
			"{}",
			name.item.specs[0].expr
		);
		let by_children = order_values(&all[0], &ctx);
		let weight = by_children
			.iter()
			.find(|v| v.name.contains("MAX_WE_IGHT") || v.name.contains("MAX_WEIGHT"));
		assert!(
			weight.is_some_and(|v| v.item.specs[0].expr.contains(r#"max(_agg."we""ight")"#)),
			"{:?}",
			by_children.iter().map(|v| &v.name).collect::<Vec<_>>()
		);
	}
}
