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

/// One directed expression of an `orderBy` enum value.
#[derive(Clone, Debug, PartialEq)]
pub struct OrderSpec {
	/// SQL over the row alias `t`. `{H}` stands for the request's historical value
	/// (`$1::bigint`) and is filled in by [`OrderTerm::sql`] callers.
	pub expr: String,
	pub ascending: bool,
	/// The value is an `int8`/`numeric`: its cursor value is written exactly instead of
	/// through a double, which would lose digits above 2^53.
	pub wide: bool,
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
}

impl OrderTerm {
	/// `expr ASC|DESC [NULLS …]`. Flipping (for `last`) reverses the direction and keeps
	/// the `NULLS` clause as written, as PostGraphile does.
	pub fn sql(&self, flip: bool) -> String {
		let direction = if self.ascending != flip { "ASC" } else { "DESC" };
		let nulls = match self.nulls_first {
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

/// What [`build_ordering`] needs to know about a request.
pub struct OrderingInput<'a> {
	/// The `orderBy` items, `NATURAL` included.
	pub items: Vec<&'a OrderItem>,
	/// `orderByNull`.
	pub nulls_first: Option<bool>,
	/// `distinct` columns, unquoted.
	pub distinct: &'a [String],
	/// The primary key of the table, appended when the items do not identify a row.
	pub primary_keys: &'a [String],
	/// `--dictionary-optimisation`: any `orderBy` is taken to identify a row.
	pub assume_unique: bool,
}

/// `t."column"`, the expression that orders or compares by a column.
pub fn column_expr(column: &str) -> String {
	format!("t.\"{}\"", column.replace('"', "\"\""))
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
			});
		}
		unique |= item.unique || input.assume_unique;
	}

	// Without a primary key (a view) nothing identifies a row, so the cursor falls back to
	// the row number: `natural`.
	let mut default_prefix = "natural";
	if !unique && !input.primary_keys.is_empty() {
		default_prefix = "primary_key_asc";
		for key in input.primary_keys {
			terms.push(OrderTerm {
				expr: column_expr(key),
				ascending: true,
				nulls_first: None,
				wide: false,
			});
		}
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
fn lead_with_distinct(terms: Vec<OrderTerm>, distinct: &[String]) -> Vec<OrderTerm> {
	if distinct.is_empty() {
		return terms;
	}
	let mut used = vec![false; terms.len()];
	let mut ordered: Vec<OrderTerm> = Vec::new();
	for column in distinct {
		let expr = column_expr(column);
		match terms.iter().position(|t| t.expr == expr) {
			Some(i) =>
				if !used[i] {
					used[i] = true;
					ordered.push(terms[i].clone());
				},
			None => ordered.push(OrderTerm { expr, ascending: true, nulls_first: None, wide: false }),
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
			specs: vec![OrderSpec { expr: column_expr(column), ascending, wide: false }],
			unique,
		}
	}

	fn keys(names: &[&str]) -> Vec<String> {
		names.iter().map(|s| s.to_string()).collect()
	}

	fn build<'a>(
		items: Vec<&'a OrderItem>,
		distinct: &'a [String],
		pk: &'a [String],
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
		let (a, b) = (item("chain_asc", "chain", true, false), item("amount_desc", "amount", false, false));
		let ordering = build(vec![&a, &b], &[], &pk);
		assert_eq!(ordering.prefix, ["chain_asc", "amount_desc"]);
	}

	#[test]
	fn flipping_reverses_directions_and_keeps_nulls() {
		let term = OrderTerm {
			expr: "t.\"a\"".into(),
			ascending: true,
			nulls_first: Some(false),
			wide: false,
		};
		assert_eq!(term.sql(false), "t.\"a\" ASC NULLS LAST");
		assert_eq!(term.sql(true), "t.\"a\" DESC NULLS LAST");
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
