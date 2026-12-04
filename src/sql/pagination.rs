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

//! Connection arguments: `first`, `last`, `offset`, `after`, `before`.
//!
//! Port of `PgConnectionArgFirstLastBeforeAfter.ts` (argument rules) and of the keyset
//! comparator in `queryFromResolveDataFactory.js` (cursor conditions). One implementation
//! serves every kind of connection: root, nested, many-to-many and search.

use anyhow::{Result, anyhow, bail};
use serde_json::Value;

use crate::{
	schema::cursor::{INVALID_CURSOR, decode_cursor},
	sql::{
		builder::{Params, cursor_param},
		ordering::Ordering,
	},
};

/// The arguments as the client sent them.
#[derive(Debug, Default)]
pub struct RawArgs {
	pub first: Option<i64>,
	pub last: Option<i64>,
	pub offset: Option<i64>,
	pub after: Option<String>,
	pub before: Option<String>,
}

/// The arguments after PostGraphile's rules were applied.
#[derive(Debug, PartialEq)]
pub struct Page {
	/// `first`, clamped to the query limit; the query limit when neither `first` nor `last` was
	/// given, unless the connection is unbounded (see [`Page::new`]).
	pub first: Option<i64>,
	/// `last`, clamped to the query limit.
	pub last: Option<i64>,
	pub offset: i64,
	/// The decoded cursors: always JSON arrays.
	pub after: Option<Value>,
	pub before: Option<Value>,
}

/// The `LIMIT`/`OFFSET` a [`Page`] asks for.
#[derive(Debug, PartialEq)]
pub struct Window {
	pub limit: Option<i64>,
	pub offset: i64,
	/// `last` was given: fetch in reverse order and reverse the rows back.
	pub flip: bool,
}

impl Window {
	/// The `OFFSET` that skips the offset and then `rows` more.
	pub fn skip(&self, rows: i64) -> Result<i64> {
		self.offset.checked_add(rows).ok_or_else(too_large)
	}
}

/// Page arguments are a client's numbers, and a sum of them can be larger than a `bigint`.
fn too_large() -> anyhow::Error {
	anyhow!("The page arguments are too large to be added.")
}

impl Page {
	/// Apply the rules of `PgConnectionArgFirstLastBeforeAfter.ts`, in its order.
	///
	/// `0` and `""` count as "not given" (they are falsy in JavaScript). Negative
	/// `first`/`last` are kept: PostgreSQL rejects them in `LIMIT` with the error
	/// PostGraphile returns.
	///
	/// A request that gives neither `first` nor `last` has the query limit as its page size, unless
	/// the connection is `unbounded`: a connection of the query in `--unsafe` mode, which is how
	/// PostGraphile reads it. The connections under a parent row are never unbounded, because there
	/// is one for each parent and the rows of all of them are held at once.
	pub fn new(args: RawArgs, unbounded: bool, query_limit: i64) -> Result<Page> {
		let first = args.first.filter(|&n| n != 0);
		let last = args.last.filter(|&n| n != 0);
		let offset = args.offset.filter(|&n| n != 0);

		// An unbounded request is limited unless the connection may be unbounded; an explicit one
		// is clamped to the limit whatever the connection is.
		let first_limit = match first {
			Some(n) => Some(n.min(query_limit)),
			None if last.is_none() && !unbounded => Some(query_limit),
			None => None,
		};

		let after = parse_cursor(args.after)?;
		let before = parse_cursor(args.before)?;

		let last_limit = match last {
			Some(n) => {
				if first.is_some() {
					bail!("We don't support setting both first and last");
				}
				if offset.is_some() {
					bail!("We don't support setting both offset and last");
				}
				Some(n.min(query_limit))
			},
			None => None,
		};

		// `queryFromResolveDataFactory.js` asserts this while it writes the `hasPreviousPage`
		// SQL, which it does for every connection whatever is selected. The message is Node's.
		if offset.is_some_and(|n| n < 0) {
			bail!("The expression evaluated to a falsy value:\n\n  (offset > 0)\n");
		}

		Ok(Page {
			first: first_limit,
			last: last_limit,
			offset: offset.unwrap_or(0),
			after,
			before,
		})
	}

	/// `getFinalLimitAndOffset` of `QueryBuilder.js`.
	///
	/// Without an order to compare cursors by (a set with no unique key, such as the result
	/// of a search function) a cursor is a row number — `["natural", n]` — and `after` and
	/// `before` become part of the offset and the limit.
	pub fn window(&self, ordering: &Ordering) -> Result<Window> {
		let natural = ordering.terms.is_empty();
		let mut offset = self.offset;
		let mut limit: Option<i64> = None;
		if natural {
			if let Some(after) = &self.after {
				offset = offset.checked_add(natural_position(after)?).ok_or_else(too_large)?;
			}
			if let Some(before) = &self.before {
				limit =
					Some(natural_position(before)?.saturating_sub(offset).saturating_sub(1).max(0));
			}
		}
		if let Some(first) = self.first {
			limit = Some(limit.map_or(first, |l| l.min(first)));
		}

		let mut flip = false;
		if let Some(last) = self.last {
			match limit {
				Some(_) if offset > 0 =>
					bail!("Issue within pagination, please report your query to graphile-build"),
				Some(l) =>
					if last < l {
						offset = l.checked_sub(last).ok_or_else(too_large)?;
						limit = Some(last);
					},
				None if offset > 0 => bail!("Cannot combine 'last' and 'offset'"),
				None if natural => bail!("Cannot do last of an unordered set"),
				None => {
					flip = true;
					limit = Some(last);
				},
			}
		}
		Ok(Window { limit, offset, flip })
	}
}

/// The row number a `["natural", n]` cursor stands for.
fn natural_position(cursor: &Value) -> Result<i64> {
	cursor
		.as_array()
		.filter(|parts| parts.first().and_then(Value::as_str) == Some("natural"))
		.and_then(|parts| parts.get(1))
		.and_then(Value::as_i64)
		.filter(|n| (0..=9_007_199_254_740_991).contains(n))
		.ok_or_else(|| anyhow::anyhow!("Cannot use 'before'/'after' without unique 'orderBy'"))
}

fn parse_cursor(cursor: Option<String>) -> Result<Option<Value>> {
	let Some(cursor) = cursor.filter(|c| !c.is_empty()) else { return Ok(None) };
	let value = decode_cursor(&cursor)?;
	// `cursorValue.slice` is called on it later; anything but an array fails there.
	if !value.is_array() {
		bail!(INVALID_CURSOR);
	}
	Ok(Some(value))
}

/// The condition that keeps the rows after (`is_after`) or before a cursor, in
/// `ordering`.
///
/// For terms `a, b` and an `after` cursor:
/// `a > $1 OR (a = $1 AND (b > $2 OR (b = $2 AND false)))`, with `>` or `<` chosen per
/// term from its direction. The cursor must have been made under the same ordering:
/// the condition starts with a comparison of the cursor prefixes, so a foreign cursor
/// matches nothing instead of the wrong rows.
///
/// A term that can be NULL is placed as the `ORDER BY` places it. PostGraphile compares with
/// `NULL`, which is never true: the page after a row whose value is NULL is empty, and a client
/// that pages by such a column loses every row after the first NULL. Here, where the ordering puts
/// the NULLs after a value, `OR a IS NULL` is part of the comparison, and a cursor that holds NULL
/// stands where the NULLs are: the rows that are not NULL come after it if NULLs are first,
/// before it if they are last, and a tie is decided by the next term.
pub fn cursor_condition(
	ordering: &Ordering,
	cursor: &Value,
	is_after: bool,
	params: &mut Params,
) -> Result<String> {
	let Some(cursor) = ParsedCursor::new(ordering, cursor, params)? else {
		return Ok("false".to_string());
	};
	let filter = cursor.beyond(ordering, is_after, false);
	Ok(format!("(({}) AND ({filter}))", cursor.same_ordering))
}

/// The rows [`cursor_condition`] does not keep: those at the cursor, and those beyond it in the
/// other direction. For a page flag, which asks whether there is such a row.
///
/// `NOT` of the condition would do for a term that cannot be NULL, and PostgreSQL turns it into a
/// range. For a term that can be, the condition is NULL for a row whose value is NULL, and `NOT`
/// of it is not true; `IS NOT TRUE` keeps those rows but gives the planner nothing to find them
/// by. So this is its own condition, the cursor read the other way and a tie included, with the
/// NULLs placed as the `ORDER BY` places them.
pub fn cursor_complement(
	ordering: &Ordering,
	cursor: &Value,
	is_after: bool,
	params: &mut Params,
) -> Result<String> {
	// A cursor that keeps no row has every row on its other side.
	let Some(cursor) = ParsedCursor::new(ordering, cursor, params)? else {
		return Ok("true".to_string());
	};
	let filter = cursor.beyond(ordering, !is_after, true);
	// The prefixes may hold NULL, which `<>` would not tell from a match.
	Ok(format!("(({}) OR ({filter}))", cursor.other_ordering))
}

/// A cursor read against an ordering: what is bound, and how to say the cursor was made under
/// another ordering.
struct ParsedCursor {
	/// One placeholder for each term; `None` for a NULL, which is written into the condition.
	placeholders: Vec<Option<String>>,
	/// `(prefix) = (the cursor's prefix)`: true for a cursor made under this ordering.
	same_ordering: String,
	/// `(prefix) IS DISTINCT FROM (the cursor's prefix)`: its negation, that holds for a NULL too.
	other_ordering: String,
}

impl ParsedCursor {
	/// `None` for a cursor that matches nothing: one that is not an array of an ordering's
	/// prefixes and values, or that holds fewer values than the ordering has terms. Values past
	/// the last term are ignored, and only referenced ones are bound.
	fn new(ordering: &Ordering, cursor: &Value, params: &mut Params) -> Result<Option<Self>> {
		if !ordering.unique {
			bail!(
				"The order supplied is not unique, so before/after cursors cannot be used. Please \
				 ensure the supplied order includes all the columns from the primary key or a \
				 unique constraint."
			);
		}

		let Value::Array(parts) = cursor else { bail!(INVALID_CURSOR) };
		let Some((values, prefixes)) = parts.split_last() else { return Ok(None) };
		let Value::Array(values) = values else { return Ok(None) };
		if prefixes.len() != ordering.prefix.len() || values.len() < ordering.terms.len() {
			return Ok(None);
		}

		// A `null` is not bound: a bound null has the type of text, which no other type accepts,
		// and the condition is written for it.
		let placeholders = values
			.iter()
			.take(ordering.terms.len())
			.map(|v| match cursor_param(v) {
				Value::Null => None,
				param => Some(params.push(param)),
			})
			.collect();

		let own: Vec<String> =
			ordering.prefix.iter().map(|p| format!("'{}'", p.replace('\'', "''"))).collect();
		let theirs: Vec<String> = prefixes
			.iter()
			.map(|p| match cursor_param(p) {
				Value::Null => "NULL".to_string(),
				param => params.push(param),
			})
			.collect();
		let (own, theirs) = (own.join(", "), theirs.join(", "));
		Ok(Some(ParsedCursor {
			placeholders,
			same_ordering: format!("({own}) = ({theirs})"),
			other_ordering: format!("({own}) IS DISTINCT FROM ({theirs})"),
		}))
	}

	/// The rows beyond the cursor when it looks after (`is_after`) or before; with `at`, the row
	/// the cursor stands on is one of them.
	fn beyond(&self, ordering: &Ordering, is_after: bool, at: bool) -> String {
		let mut filter = at.to_string();
		for (term, placeholder) in ordering.terms.iter().zip(&self.placeholders).rev() {
			let expr = &term.expr;
			// The NULLs lie beyond the other values, in the direction the cursor looks, when the
			// ordering puts them last and the cursor looks forward, or first and it looks back.
			let nulls_beyond = term.places_nulls_first() != is_after;
			let (beyond, tie) = match placeholder {
				Some(value) => {
					let op = if term.ascending == is_after { ">" } else { "<" };
					let nulls = if term.nullable && nulls_beyond {
						format!(" OR {expr} IS NULL")
					} else {
						String::new()
					};
					(format!("{expr} {op} {value}{nulls}"), format!("{expr} = {value}"))
				},
				// From a NULL, the rows that are not NULL lie beyond when the NULLs do not.
				None => (
					if nulls_beyond { "false".to_string() } else { format!("{expr} IS NOT NULL") },
					format!("{expr} IS NULL"),
				),
			};
			filter = format!("(({beyond}) OR ({tie} AND {filter}))");
		}
		filter
	}
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;
	use crate::sql::ordering::{OrderTerm, Ordering};

	fn raw(first: Option<i64>, last: Option<i64>, offset: Option<i64>) -> RawArgs {
		RawArgs { first, last, offset, after: None, before: None }
	}

	fn ord(terms: &[(&str, bool)]) -> Ordering {
		Ordering {
			prefix: vec!["x_asc".to_string()],
			terms: terms
				.iter()
				.map(|(expr, ascending)| OrderTerm {
					expr: expr.to_string(),
					ascending: *ascending,
					nulls_first: None,
					wide: false,
					nullable: false,
				})
				.collect(),
			unique: true,
		}
	}

	/// `ord` with terms that can be NULL, placed as `nulls_first` says.
	fn nullable(terms: &[(&str, bool)], nulls_first: Option<bool>) -> Ordering {
		let mut ordering = ord(terms);
		for term in &mut ordering.terms {
			term.nullable = true;
			term.nulls_first = nulls_first;
		}
		ordering
	}

	#[test]
	fn a_request_with_no_page_size_has_the_limit_unless_the_connection_is_unbounded() {
		let page = Page::new(raw(None, None, None), false, 100).unwrap();
		assert_eq!(page.first, Some(100));
		let page = Page::new(raw(None, None, None), true, 100).unwrap();
		assert_eq!(page.first, None);
		// `last` is a page size of its own, and `first: 0` is none.
		assert_eq!(Page::new(raw(None, Some(5), None), false, 100).unwrap().first, None);
		assert_eq!(Page::new(raw(Some(0), None, None), false, 100).unwrap().first, Some(100));
	}

	#[test]
	fn explicit_limits_are_clamped_in_both_modes() {
		for unsafe_mode in [false, true] {
			assert_eq!(
				Page::new(raw(Some(500), None, None), unsafe_mode, 100).unwrap().first,
				Some(100)
			);
			assert_eq!(
				Page::new(raw(None, Some(500), None), unsafe_mode, 100).unwrap().last,
				Some(100)
			);
		}
	}

	#[test]
	fn zero_means_not_given() {
		let page = Page::new(raw(Some(0), Some(0), Some(0)), true, 100).unwrap();
		assert_eq!((page.first, page.last, page.offset), (None, None, 0));
		// `last` with `offset: 0` is fine, and `first: 0` next to `last` is too.
		assert!(Page::new(raw(None, Some(2), Some(0)), true, 100).is_ok());
		assert!(Page::new(raw(Some(0), Some(2), None), true, 100).is_ok());
	}

	#[test]
	fn conflicting_arguments_are_rejected() {
		assert!(Page::new(raw(Some(1), Some(1), None), true, 100).is_err());
		assert!(Page::new(raw(None, Some(1), Some(1)), true, 100).is_err());
	}

	#[test]
	fn a_negative_limit_reaches_postgres_and_a_negative_offset_does_not() {
		let page = Page::new(raw(Some(-1), None, None), true, 100).unwrap();
		assert_eq!(page.first, Some(-1));
		let error = Page::new(raw(Some(1), None, Some(-2)), true, 100).unwrap_err();
		assert!(error.to_string().contains("(offset > 0)"), "{error}");
		// The rule about `last` is checked first, as in PostGraphile.
		let error = Page::new(raw(None, Some(1), Some(-2)), true, 100).unwrap_err();
		assert_eq!(error.to_string(), "We don't support setting both offset and last");
	}

	#[test]
	fn last_flips_the_window() {
		let page = Page::new(raw(None, Some(3), None), true, 100).unwrap();
		let ordering = ord(&[("t.a", true)]);
		assert_eq!(
			page.window(&ordering).unwrap(),
			Window { limit: Some(3), offset: 0, flip: true }
		);
	}

	#[test]
	fn empty_and_invalid_cursors() {
		let mut args = raw(None, None, None);
		args.after = Some(String::new());
		assert_eq!(Page::new(args, true, 100).unwrap().after, None);

		for bad in ["garbage", "e30="] {
			let mut args = raw(None, None, None);
			args.before = Some(bad.to_string());
			assert!(Page::new(args, true, 100).is_err(), "{bad}");
		}
	}

	#[test]
	fn keyset_follows_each_terms_direction() {
		let ordering = ord(&[("t.a", true), ("t.b", false)]);
		let cursor = json!(["x_asc", [1, 2]]);
		let mut params = Params::default();
		let sql = cursor_condition(&ordering, &cursor, true, &mut params).unwrap();
		assert_eq!(
			sql,
			"((('x_asc') = ($3)) AND (((t.a > $1) OR (t.a = $1 AND ((t.b < $2) OR (t.b = $2 AND false))))))"
		);
		assert_eq!(params.into_vec(), vec![json!("1"), json!("2"), json!("x_asc")]);
	}

	#[test]
	fn before_flips_every_comparison() {
		let ordering = ord(&[("t.a", true)]);
		let mut params = Params::default();
		let sql = cursor_condition(&ordering, &json!(["x_asc", [1]]), false, &mut params).unwrap();
		assert!(sql.contains("t.a < $1"), "{sql}");
		let mut params = Params::default();
		let desc = ord(&[("t.a", false)]);
		let sql = cursor_condition(&desc, &json!(["x_asc", [1]]), false, &mut params).unwrap();
		assert!(sql.contains("t.a > $1"), "{sql}");
	}

	#[test]
	fn a_cursor_of_another_shape_matches_nothing() {
		let ordering = ord(&[("t.a", true)]);
		let mut params = Params::default();
		for cursor in [json!(["a", "b", [1]]), json!(["x_asc"]), json!(["x_asc", 5])] {
			let sql = cursor_condition(&ordering, &cursor, true, &mut params).unwrap();
			assert_eq!(sql, "false", "{cursor}");
		}
	}

	#[test]
	fn a_cursor_with_fewer_values_than_terms_matches_nothing() {
		let ordering = ord(&[("t.a", true), ("t.b", true)]);
		let mut params = Params::default();
		for cursor in [json!(["x_asc", [1]]), json!(["x_asc", []])] {
			let sql = cursor_condition(&ordering, &cursor, true, &mut params).unwrap();
			assert_eq!(sql, "false", "{cursor}");
		}
	}

	#[test]
	fn a_null_in_the_cursor_is_not_bound() {
		let ordering = nullable(&[("t.a", true), ("t.b", true)], None);
		let mut params = Params::default();
		let sql =
			cursor_condition(&ordering, &json!(["x_asc", [null, 2]]), true, &mut params).unwrap();
		assert!(sql.contains("((false) OR (t.a IS NULL AND "), "{sql}");
		assert_eq!(params.into_vec(), vec![json!("2"), json!("x_asc")]);
	}

	/// What a cursor condition says of the rows around a NULL, for every direction and place of
	/// the NULLs, as the part that follows the comparison of the cursor prefixes.
	#[test]
	fn nulls_are_placed_as_the_order_by_places_them() {
		let condition = |ascending, nulls_first, is_after, value: Value| {
			let ordering = nullable(&[("t.a", ascending)], nulls_first);
			let mut params = Params::default();
			let cursor = json!(["x_asc", [value]]);
			let sql = cursor_condition(&ordering, &cursor, is_after, &mut params).unwrap();
			let (_, filter) = sql.split_once(" AND (").unwrap();
			filter.strip_suffix("))").unwrap().to_string()
		};

		// Ascending puts the NULLs last. After a value come the greater values and the NULLs; after
		// a NULL come the other NULLs, which the next term orders.
		assert_eq!(
			condition(true, None, true, json!(5)),
			"((t.a > $1 OR t.a IS NULL) OR (t.a = $1 AND false))"
		);
		assert_eq!(
			condition(true, None, true, Value::Null),
			"((false) OR (t.a IS NULL AND false))"
		);
		// Before a value come the smaller values only; before a NULL, every value that is not NULL.
		assert_eq!(condition(true, None, false, json!(5)), "((t.a < $1) OR (t.a = $1 AND false))");
		assert_eq!(
			condition(true, None, false, Value::Null),
			"((t.a IS NOT NULL) OR (t.a IS NULL AND false))"
		);
		// Descending puts them first: the mirror image.
		assert_eq!(condition(false, None, true, json!(5)), "((t.a < $1) OR (t.a = $1 AND false))");
		assert_eq!(
			condition(false, None, true, Value::Null),
			"((t.a IS NOT NULL) OR (t.a IS NULL AND false))"
		);
		assert_eq!(
			condition(false, None, false, json!(5)),
			"((t.a > $1 OR t.a IS NULL) OR (t.a = $1 AND false))"
		);
		// `orderByNull` moves them whatever the direction is.
		assert_eq!(
			condition(true, Some(true), true, json!(5)),
			"((t.a > $1) OR (t.a = $1 AND false))"
		);
		assert_eq!(
			condition(false, Some(false), true, json!(5)),
			"((t.a < $1 OR t.a IS NULL) OR (t.a = $1 AND false))"
		);
	}

	/// The rows a cursor does not keep, written out: the other direction with the tie included, and
	/// the NULLs where the ordering puts them. No `NOT`, which an index cannot serve for a term
	/// that can be NULL.
	#[test]
	fn the_complement_of_a_cursor_is_written_out() {
		let complement = |ordering: &Ordering, cursor: Value, is_after: bool| {
			let mut params = Params::default();
			cursor_complement(ordering, &cursor, is_after, &mut params).unwrap()
		};
		let ascending = nullable(&[("t.a", true)], None);
		// NULLs last: not after 5 is the smaller values, 5 itself, and no NULL.
		assert_eq!(
			complement(&ascending, json!(["x_asc", [5]]), true),
			"((('x_asc') IS DISTINCT FROM ($2)) OR (((t.a < $1) OR (t.a = $1 AND true))))"
		);
		// Not before 5 is the greater values and the NULLs, and 5.
		assert_eq!(
			complement(&ascending, json!(["x_asc", [5]]), false),
			"((('x_asc') IS DISTINCT FROM ($2)) OR (((t.a > $1 OR t.a IS NULL) OR (t.a = $1 AND true))))"
		);
		// Every value is before a NULL, which the other NULLs tie with.
		assert_eq!(
			complement(&ascending, json!(["x_asc", [null]]), true),
			"((('x_asc') IS DISTINCT FROM ($1)) OR (((t.a IS NOT NULL) OR (t.a IS NULL AND true))))"
		);
		// A cursor that keeps no row (one with no prefix, or too few values) has every row on its
		// other side.
		assert_eq!(complement(&ascending, json!([[5]]), true), "true");
		assert_eq!(complement(&ascending, json!(["x_asc", []]), true), "true");
	}

	/// A term that cannot be NULL keeps the plain range a key is served by an index with.
	#[test]
	fn a_term_that_is_never_null_has_no_null_branch() {
		let ordering = ord(&[("t.id", true)]);
		let mut params = Params::default();
		let sql = cursor_condition(&ordering, &json!(["x_asc", ["a"]]), true, &mut params).unwrap();
		assert!(!sql.contains("IS NULL"), "{sql}");
	}

	fn unordered() -> Ordering {
		let mut unordered = ord(&[("t.a", true)]);
		unordered.terms.clear();
		unordered
	}

	fn page_with(first: Option<i64>, after: Option<Value>, before: Option<Value>) -> Page {
		Page { first, last: None, offset: 0, after, before }
	}

	#[test]
	fn natural_cursors_move_the_window() {
		let unordered = unordered();
		let window = page_with(Some(5), Some(json!(["natural", 3])), None)
			.window(&unordered)
			.unwrap();
		assert_eq!(window, Window { limit: Some(5), offset: 3, flip: false });
		// `before` ends the page before the row it names.
		let window = page_with(None, Some(json!(["natural", 2])), Some(json!(["natural", 9])))
			.window(&unordered)
			.unwrap();
		assert_eq!(window, Window { limit: Some(6), offset: 2, flip: false });
		let window = page_with(Some(3), None, Some(json!(["natural", 9])))
			.window(&unordered)
			.unwrap();
		assert_eq!(window.limit, Some(3));
	}

	#[test]
	fn a_natural_cursor_must_be_a_row_number() {
		let unordered = unordered();
		for cursor in [json!(["id_asc", [1]]), json!(["natural", -1]), json!(["natural"])] {
			let page = page_with(None, Some(cursor), None);
			assert!(page.window(&unordered).is_err());
		}
	}

	#[test]
	fn last_needs_an_order() {
		let page = Page { first: None, last: Some(2), offset: 0, after: None, before: None };
		assert!(page.window(&unordered()).is_err());
		let page = Page {
			first: None,
			last: Some(2),
			offset: 0,
			after: Some(json!(["natural", 1])),
			before: None,
		};
		assert!(page.window(&unordered()).is_err());
	}
}
