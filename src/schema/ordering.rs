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

use crate::{
	introspection::model::{ColumnInfo, ForeignKey, TableInfo},
	schema::inflector::{
		backward_relation_connection_name, column_enum_name, constant_case,
		table_to_connection_field, table_to_single_field, to_screaming_snake,
	},
	sql::ordering::{OrderItem, OrderSpec, column_expr},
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

	for column in table.public_columns() {
		let base = column_enum_name(&column.name);
		let spec = |ascending| OrderSpec {
			expr: column_expr(&column.name),
			ascending,
			wide: is_wide(column),
		};
		let unique = column.is_unique;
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
							wide: table.column(key).is_some_and(is_wide),
						})
						.collect(),
					unique: true,
				},
			});
		}
	}

	let historical = table.is_historical && !ctx.no_historical;
	if ctx.aggregates {
		for (child, fk) in backward_relations(table, ctx.all_tables) {
			// Ordering by an aggregate of a one-to-one relation makes no sense.
			if child.is_unique_constraint(&[fk.column.as_str()]) {
				continue;
			}
			values.extend(aggregate_values(table, child, fk, ctx, historical));
		}
	}

	for fk in &table.foreign_keys {
		if let Some(parent) = ctx.all_tables.iter().find(|t| t.name == fk.foreign_table) {
			let prefix =
				constant_case(&format!("{}-by-{}", table_to_single_field(&parent.name), fk.column));
			let matches = format!(
				"(t.\"{}\" = {}.\"{}\")",
				fk.column,
				qualified(ctx.schema, &parent.name),
				fk.foreign_column
			);
			values.extend(related_column_values(&prefix, parent, &matches, ctx.schema));
		}
	}

	for (child, fk) in backward_relations(table, ctx.all_tables) {
		let matches = format!(
			"(t.\"{}\" = {}.\"{}\")",
			fk.foreign_column,
			qualified(ctx.schema, &child.name),
			fk.column
		);
		if child.is_unique_constraint(&[fk.column.as_str()]) {
			let prefix =
				constant_case(&format!("{}-by-{}", table_to_single_field(&child.name), fk.column));
			values.extend(related_column_values(&prefix, child, &matches, ctx.schema));
		} else {
			let prefix = constant_case(&format!(
				"{}-by-{}",
				table_to_connection_field(&child.name),
				fk.column
			));
			let count = format!(
				"(SELECT count(*) FROM {} WHERE {matches})",
				qualified(ctx.schema, &child.name)
			);
			values.extend(directed(&format!("{prefix}__COUNT"), &count, false, true));
		}
	}

	values
}

/// The `distinct` enum of `table`: `COLUMN` for every column whose name does not start
/// with `_` (`PgDistinctPlugin.ts`), upper-cased like the plugin does it.
pub fn distinct_values(table: &TableInfo) -> Vec<String> {
	let mut seen = HashSet::new();
	table
		.columns
		.iter()
		.filter(|c| !c.name.starts_with('_'))
		.map(|c| to_screaming_snake(&c.name))
		.filter(|name| seen.insert(name.clone()))
		.collect()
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
	let mut conditions = format!("_agg.\"{}\" = t.\"{}\"", fk.column, fk.foreign_column);
	if historical {
		conditions.push_str(" AND _agg._block_range @> {H}");
	}

	let mut values = directed(
		&constant_case(&format!("{relation}-count")),
		&format!("(SELECT count(*) FROM {from} _agg WHERE ({conditions}))"),
		true,
		false,
	);
	for (id, wrap) in AGGREGATES {
		for column in child.columns.iter().filter(|c| c.name != "_id") {
			let aggregate = wrap.replace("{x}", &format!("_agg.\"{}\"", column.name));
			values.extend(directed(
				&constant_case(&format!("{relation}-{id}-{}", column.name)),
				&format!("(SELECT {aggregate} FROM {from} _agg WHERE ({conditions}))"),
				true,
				false,
			));
		}
	}
	values
}

/// The aggregates of `@graphile/pg-aggregates`: the id used in the name and the SQL
/// that wraps a column.
const AGGREGATES: [(&str, &str); 9] = [
	("sum", "coalesce(sum({x}), 0)::text"),
	("distinctCount", "count(distinct {x})"),
	("min", "min({x})::text"),
	("max", "max({x})::text"),
	("average", "avg({x})::text"),
	("stddevSample", "stddev_samp({x})"),
	("stddevPopulation", "stddev_pop({x})"),
	("varianceSample", "var_samp({x})"),
	("variancePopulation", "var_pop({x})"),
];

/// `{PREFIX}__{COLUMN}_ASC/DESC` for every public column of `related`
/// (`pg-order-by-related`): the value of the column in the one related row.
fn related_column_values(
	prefix: &str,
	related: &TableInfo,
	matches: &str,
	schema: &str,
) -> Vec<OrderValue> {
	let mut values = Vec::new();
	for column in related.public_columns() {
		let expr = format!(
			"(SELECT \"{}\" FROM {} WHERE {matches})",
			column.name,
			qualified(schema, &related.name)
		);
		let name = format!("{prefix}__{}", column_enum_name(&column.name));
		values.extend(directed(&name, &expr, false, is_wide(column)));
	}
	values
}

/// `{base}_ASC` and `{base}_DESC` for one expression. Aggregate values name their
/// cursors in upper case, the others in lower case, as the plugins do.
fn directed(base: &str, expr: &str, upper_alias: bool, wide: bool) -> Vec<OrderValue> {
	[("ASC", true), ("DESC", false)]
		.into_iter()
		.map(|(suffix, ascending)| {
			let name = format!("{base}_{suffix}");
			OrderValue {
				item: OrderItem {
					alias: Some(if upper_alias { name.clone() } else { name.to_lowercase() }),
					specs: vec![OrderSpec { expr: expr.to_string(), ascending, wide }],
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

/// A column whose values may not survive a round trip through a double.
fn is_wide(column: &ColumnInfo) -> bool {
	matches!(column.udt_name.as_str(), "int8" | "numeric")
}

fn qualified(schema: &str, table: &str) -> String {
	format!("\"{}\".\"{}\"", schema.replace('"', "\"\""), table.replace('"', "\"\""))
}

/// `orderBy` values by name, for the resolvers.
pub fn order_map(values: Vec<OrderValue>) -> HashMap<String, OrderItem> {
	values.into_iter().map(|v| (v.name, v.item)).collect()
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::introspection::model::{ForeignKey, SmartTags};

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
		TableInfo {
			name: name.to_string(),
			columns: columns.iter().map(|(n, t)| column(n, t)).collect(),
			primary_keys: vec![pk.to_string()],
			foreign_keys: fks,
			is_historical: true,
			..Default::default()
		}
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
		assert!(names.contains(&"BOOKS_SUM_BLOCK_RANGE_ASC"));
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
	fn no_aggregates_without_the_flag() {
		let all = tables();
		let ctx = OrderContext {
			schema: "app",
			all_tables: &all,
			aggregates: false,
			no_historical: false,
		};
		let values = order_values(&all[0], &ctx);
		assert!(!names(&values).iter().any(|n| n.starts_with("BOOKS_")));
		assert!(names(&values).contains(&"TEST_BOOKS_BY_CREATOR_ID__COUNT_ASC"));
	}

	#[test]
	fn distinct_skips_underscore_columns_and_keeps_capitals_inert() {
		let t = table("t", &[("id", "text"), ("chainId", "text"), ("_id", "uuid")], "_id", vec![]);
		assert_eq!(distinct_values(&t), ["ID", "CHAINID"]);
		assert_eq!(distinct_column(&t, "ID"), Some("id"));
		assert_eq!(distinct_column(&t, "CHAINID"), None);
	}
}
