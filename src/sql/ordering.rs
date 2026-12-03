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

//! The ordering of a connection: the terms of its `ORDER BY` and the prefix of its
//! cursors.
//!
//! Every `orderBy` enum value is an [`OrderItem`]: an optional alias (the cursor prefix),
//! a list of directed SQL expressions and whether those expressions identify a row.
//! [`build_ordering`] ports the way PostGraphile combines the items of a request:
//!
//! - the items' terms come first, in order;
//! - the primary key is appended unless an item is already unique (`PgAllRows.js`,
//!   `PgBackwardRelationPlugin.ts`), and then names the cursors `primary_key_asc`;
//! - `distinct` columns lead the `ORDER BY`, with the direction the request gave them
//!   (`QueryBuilder.js`), because `DISTINCT ON` demands it.

use crate::introspection::model::ColumnInfo;

/// One directed expression of an `orderBy` enum value.
#[derive(Clone, Debug, PartialEq)]
pub struct OrderSpec {
	/// SQL over the row alias `t`. `{H}` stands for the request's historical value
	/// (`$1::bigint`); the connection resolver fills it in with the placeholder it binds the
	/// value to.
	pub expr: String,
	pub ascending: bool,
	/// The value is an `int8`/`numeric`: its cursor value is read as text and written exactly,
	/// instead of through a double, which would lose digits.
	pub wide: bool,
	/// The expression can be NULL, so a cursor condition has to place the rows that hold NULL.
	/// Leaving it out for a key keeps the condition a plain range an index can serve.
	pub nullable: bool,
}

/// One value of an `orderBy` enum.
#[derive(Clone, Debug, PartialEq)]
pub struct OrderItem {
	/// What names a cursor made under this item; `None` for `NATURAL`.
	pub alias: Option<String>,
	pub specs: Vec<OrderSpec>,
	/// The specs identify a row, so no primary key needs to be appended.
	pub unique: bool,
}

/// A term of the final `ORDER BY`.
#[derive(Clone, Debug, PartialEq)]
pub struct OrderTerm {
	pub expr: String,
	pub ascending: bool,
	/// `orderByNull`: `Some(true)` is `NULLS FIRST`, `Some(false)` is `NULLS LAST`.
	pub nulls_first: Option<bool>,
	pub wide: bool,
	pub nullable: bool,
}

impl OrderTerm {
	/// Whether the rows that hold NULL come before the others, as PostgreSQL places them: last
	/// when ascending and first when descending, unless `orderByNull` says otherwise.
	pub fn places_nulls_first(&self) -> bool {
		self.nulls_first.unwrap_or(!self.ascending)
	}

	/// `expr ASC|DESC [NULLS …]`. Flipping (for `last`) reverses the order: the direction and
	/// the place of the NULLs. PostGraphile keeps an explicit `NULLS` clause as written, so that
	/// the last rows of a column that holds NULLs are not the rows `last` returns.
	pub fn sql(&self, flip: bool) -> String {
		let direction = if self.ascending != flip { "ASC" } else { "DESC" };
		let nulls = match self.nulls_first.map(|first| first != flip) {
			Some(true) => " NULLS FIRST",
			Some(false) => " NULLS LAST",
			None => "",
		};
		format!("{} {direction}{nulls}", self.expr)
	}
}

/// The complete ordering of one connection request.
#[derive(Clone, Debug, PartialEq)]
pub struct Ordering {
	/// Names the ordering in cursors.
	pub prefix: Vec<String>,
	pub terms: Vec<OrderTerm>,
	/// The terms identify a row, so a cursor can be applied as a keyset condition.
	pub unique: bool,
}

/// A column of the table that an ordering adds on its own: one of the primary key, or a
/// `distinct` one.
#[derive(Clone, Debug, PartialEq)]
pub struct KeyColumn {
	/// The column's name, unquoted.
	pub name: String,
	pub wide: bool,
	pub nullable: bool,
}

impl KeyColumn {
	pub fn of(column: &ColumnInfo) -> Self {
		KeyColumn { name: column.name.clone(), wide: is_wide(column), nullable: column.is_nullable }
	}

	fn term(&self, ascending: bool) -> OrderTerm {
		OrderTerm {
			expr: column_expr(&self.name),
			ascending,
			nulls_first: None,
			wide: self.wide,
			nullable: self.nullable,
		}
	}
}

/// A column whose values may not survive a round trip through a double.
pub fn is_wide(column: &ColumnInfo) -> bool {
	matches!(column.udt_name.as_str(), "int8" | "numeric")
}

/// What [`build_ordering`] needs to know about a request.
pub struct OrderingInput<'a> {
	/// The `orderBy` items, `NATURAL` included.
	pub items: Vec<&'a OrderItem>,
	/// `orderByNull`.
	pub nulls_first: Option<bool>,
	/// The `distinct` columns.
	pub distinct: &'a [KeyColumn],
	/// The primary key of the table, appended when the items do not identify a row.
	pub primary_keys: &'a [KeyColumn],
	/// `--dictionary-optimisation`: any `orderBy` is taken to identify a row.
	pub assume_unique: bool,
}

/// `t."column"`, the expression that orders or compares by a column.
pub fn column_expr(column: &str) -> String {
	format!("t.{}", crate::sql::quote(column))
}

/// Combine the items of a request into the final ordering.
pub fn build_ordering(input: &OrderingInput<'_>) -> Ordering {
	let mut prefix: Vec<String> = Vec::new();
	let mut terms: Vec<OrderTerm> = Vec::new();
	let mut unique = false;

	for item in &input.items {
		if let Some(alias) = &item.alias {
			prefix.push(alias.clone());
		}
		for spec in &item.specs {
			terms.push(OrderTerm {
				expr: spec.expr.clone(),
				ascending: spec.ascending,
				nulls_first: input.nulls_first,
				wide: spec.wide,
				nullable: spec.nullable,
			});
		}
		unique |= item.unique || input.assume_unique;
	}

	// Without a primary key (a view) nothing identifies a row, so the cursor falls back to
	// the row number: `natural`.
	let mut default_prefix = "natural";
	if !unique && !input.primary_keys.is_empty() {
		default_prefix = "primary_key_asc";
		terms.extend(input.primary_keys.iter().map(|key| key.term(true)));
		unique = true;
	}
	if prefix.is_empty() {
		prefix.push(default_prefix.to_string());
	}

	let terms = lead_with_distinct(terms, input.distinct);
	Ordering { prefix, terms, unique }
}

/// `SELECT DISTINCT ON (…)` needs the distinct expressions to lead the `ORDER BY`. A
/// column the request also orders by keeps that term (so the user's direction wins);
/// any other is added ascending. A repeated column that is not ordered by stays
/// repeated, which PostgreSQL accepts.
fn lead_with_distinct(terms: Vec<OrderTerm>, distinct: &[KeyColumn]) -> Vec<OrderTerm> {
	if distinct.is_empty() {
		return terms;
	}
	let mut used = vec![false; terms.len()];
	let mut ordered: Vec<OrderTerm> = Vec::new();
	for column in distinct {
		let expr = column_expr(&column.name);
		match terms.iter().position(|t| t.expr == expr) {
			Some(i) =>
				if !used[i] {
					used[i] = true;
					ordered.push(terms[i].clone());
				},
			None => ordered.push(column.term(true)),
		}
	}
	ordered.extend(terms.into_iter().enumerate().filter(|(i, _)| !used[*i]).map(|(_, t)| t));
	ordered
}

#[cfg(test)]
mod tests {
	use super::*;

	fn item(alias: &str, column: &str, ascending: bool, unique: bool) -> OrderItem {
		OrderItem {
			alias: Some(alias.to_string()),
			specs: vec![OrderSpec {
				expr: column_expr(column),
				ascending,
				wide: false,
				nullable: false,
			}],
			unique,
		}
	}

	fn keys(names: &[&str]) -> Vec<KeyColumn> {
		names
			.iter()
			.map(|name| KeyColumn { name: name.to_string(), wide: false, nullable: false })
			.collect()
	}

	fn build<'a>(
		items: Vec<&'a OrderItem>,
		distinct: &'a [KeyColumn],
		pk: &'a [KeyColumn],
	) -> Ordering {
		build_ordering(&OrderingInput {
			items,
			nulls_first: None,
			distinct,
			primary_keys: pk,
			assume_unique: false,
		})
	}

	#[test]
	fn no_order_by_uses_the_primary_key() {
		let pk = keys(&["_id"]);
		let ordering = build(vec![], &[], &pk);
		assert_eq!(ordering.prefix, ["primary_key_asc"]);
		assert_eq!(ordering.terms.len(), 1);
		assert_eq!(ordering.terms[0].sql(false), "t.\"_id\" ASC");
		assert!(ordering.unique);
	}

	#[test]
	fn non_unique_item_gets_the_primary_key_after_it() {
		let pk = keys(&["_id"]);
		let chain = item("chain_desc", "chain", false, false);
		let ordering = build(vec![&chain], &[], &pk);
		assert_eq!(ordering.prefix, ["chain_desc"]);
		let sql: Vec<String> = ordering.terms.iter().map(|t| t.sql(false)).collect();
		assert_eq!(sql, ["t.\"chain\" DESC", "t.\"_id\" ASC"]);
	}

	#[test]
	fn unique_item_gets_no_primary_key() {
		let pk = keys(&["id"]);
		let id = item("id_desc", "id", false, true);
		let ordering = build(vec![&id], &[], &pk);
		assert_eq!(ordering.terms.len(), 1);
		assert!(ordering.unique);
	}

	#[test]
	fn every_item_names_the_cursor() {
		let pk = keys(&["_id"]);
		let (a, b) =
			(item("chain_asc", "chain", true, false), item("amount_desc", "amount", false, false));
		let ordering = build(vec![&a, &b], &[], &pk);
		assert_eq!(ordering.prefix, ["chain_asc", "amount_desc"]);
	}

	#[test]
	fn flipping_reverses_the_directions_and_the_place_of_nulls() {
		let term = |nulls_first| OrderTerm {
			expr: "t.\"a\"".into(),
			ascending: true,
			nulls_first,
			wide: false,
			nullable: true,
		};
		// The reverse of an order places the NULLs at the other end too: `last` returns the last
		// rows, whatever `orderByNull` said.
		assert_eq!(term(Some(false)).sql(false), "t.\"a\" ASC NULLS LAST");
		assert_eq!(term(Some(false)).sql(true), "t.\"a\" DESC NULLS FIRST");
		assert_eq!(term(Some(true)).sql(false), "t.\"a\" ASC NULLS FIRST");
		assert_eq!(term(Some(true)).sql(true), "t.\"a\" DESC NULLS LAST");
		// Without `orderByNull` PostgreSQL's defaults are already each other's reverse.
		assert_eq!(term(None).sql(true), "t.\"a\" DESC");
	}

	#[test]
	fn nulls_come_where_postgresql_puts_them_unless_told() {
		let term = |ascending, nulls_first| OrderTerm {
			expr: String::new(),
			ascending,
			nulls_first,
			wide: false,
			nullable: true,
		};
		assert!(!term(true, None).places_nulls_first());
		assert!(term(false, None).places_nulls_first());
		assert!(term(true, Some(true)).places_nulls_first());
		assert!(!term(false, Some(false)).places_nulls_first());
	}

	#[test]
	fn distinct_columns_lead_with_the_requested_direction() {
		let pk = keys(&["_id"]);
		let amount = item("amount_desc", "amount", false, false);
		let distinct = keys(&["amount", "chain"]);
		let ordering = build(vec![&amount], &distinct, &pk);
		let sql: Vec<String> = ordering.terms.iter().map(|t| t.sql(false)).collect();
		// `amount` keeps DESC, `chain` is added ascending, the primary key follows.
		assert_eq!(sql, ["t.\"amount\" DESC", "t.\"chain\" ASC", "t.\"_id\" ASC"]);
	}

	#[test]
	fn repeated_distinct_column_is_not_dropped() {
		let pk = keys(&["_id"]);
		let distinct = keys(&["a", "a"]);
		let ordering = build(vec![], &distinct, &pk);
		let sql: Vec<String> = ordering.terms.iter().map(|t| t.sql(false)).collect();
		assert_eq!(sql, ["t.\"a\" ASC", "t.\"a\" ASC", "t.\"_id\" ASC"]);
	}

	#[test]
	fn dictionary_optimisation_trusts_the_order_by() {
		let pk = keys(&["_id"]);
		let block = item("block_number_asc", "block_number", true, false);
		let ordering = build_ordering(&OrderingInput {
			items: vec![&block],
			nulls_first: None,
			distinct: &[],
			primary_keys: &pk,
			assume_unique: true,
		});
		assert_eq!(ordering.terms.len(), 1);
		assert!(ordering.unique);
	}
}
