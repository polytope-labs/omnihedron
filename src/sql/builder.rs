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

//! The SQL of a connection.
//!
//! [`ConnectionQuery`] holds what every connection has in common — a row source, the
//! conditions that select its rows, an ordering, `distinct` columns and the validated
//! page arguments — and writes the statements that answer a request: the page of rows,
//! the total count and the two page-info flags. It is the one implementation behind root,
//! nested, many-to-many and search connections, and it ports the SQL of PostGraphile's
//! `queryFromResolveDataFactory.js` and `QueryBuilder.js`.
//!
//! Column and table names come from introspection and are quoted; every client value is
//! bound as a parameter, the numbers of a page (`LIMIT`, `OFFSET`, the base of a row number)
//! included: a statement's text is the same for every `first` and `offset`, so one prepared
//! statement serves them all.

use anyhow::Result;
use serde_json::Value;

use crate::{
	schema::cursor::encode_value,
	sql::{
		ordering::{OrderTerm, Ordering},
		pagination::{Page, Window, cursor_complement, cursor_condition},
	},
};

/// The bound parameters of one statement, in `$n` order.
#[derive(Debug, Default)]
pub struct Params(Vec<Value>);

impl Params {
	pub fn from_values(values: Vec<Value>) -> Self {
		Self(values)
	}

	/// Bind `value` and return its placeholder.
	pub fn push(&mut self, value: Value) -> String {
		self.0.push(value);
		format!("${}", self.0.len())
	}

	pub fn len(&self) -> usize {
		self.0.len()
	}

	pub fn into_vec(self) -> Vec<Value> {
		self.0
	}
}

/// How a value of a cursor is bound: as `node-postgres` binds it, because that is what
/// the TypeScript service does with the same cursor. Strings, numbers and booleans are
/// text; an array is a PostgreSQL array literal; any other object is JSON text.
pub fn cursor_param(value: &Value) -> Value {
	match value {
		Value::Null => Value::Null,
		Value::String(_) => value.clone(),
		Value::Number(n) => Value::String(n.to_string()),
		Value::Bool(b) => Value::String(b.to_string()),
		Value::Array(items) => Value::String(array_literal(items)),
		Value::Object(_) => Value::String(value.to_string()),
	}
}

/// `arrayString` of `node-postgres`: `{"a","b",NULL,{"c"}}`.
pub(crate) fn array_literal(items: &[Value]) -> String {
	let elements: Vec<String> = items
		.iter()
		.map(|item| match item {
			Value::Null => "NULL".to_string(),
			Value::Array(inner) => array_literal(inner),
			other => {
				let text = match other {
					Value::String(s) => s.clone(),
					Value::Number(n) => n.to_string(),
					Value::Bool(b) => b.to_string(),
					object => object.to_string(),
				};
				format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
			},
		})
		.collect();
	format!("{{{}}}", elements.join(","))
}

/// The statement for a page-info flag.
#[derive(Debug)]
pub enum Flag {
	/// The answer does not depend on the data.
	Known(bool),
	/// A statement returning one boolean.
	Query(String, Vec<Value>),
}

/// How many rows the page returned, which the page-info flags count from.
#[derive(Clone, Copy, Debug)]
pub enum PageLen<'a> {
	/// The number, for a statement that answers one connection.
	Rows(usize),
	/// The SQL that reads it, for a statement that answers the connection of every parent of a
	/// page at once: each parent's page has a length of its own.
	Sql(&'a str),
}

/// Name of the cursor column in the rows statement.
pub const CURSOR_COLUMN: &str = "__cursor";

/// Everything needed to write the statements of one connection request.
pub struct ConnectionQuery {
	/// `LIMIT`, `OFFSET` and the direction, from the page arguments.
	window: Window,
	/// Row source without alias: `"schema"."table"` or `"schema"."function"($1)`.
	from: String,
	/// Conditions that select the connection's rows, with `$n` placeholders numbered from
	/// 1 in `base_params`. They exclude cursors and pagination.
	base: Vec<String>,
	base_params: Vec<Value>,
	/// The columns to read, as `t."a", t."b"`.
	select: String,
	ordering: Ordering,
	/// `distinct` columns, unquoted.
	distinct: Vec<String>,
	page: Page,
}

impl ConnectionQuery {
	pub fn new(
		from: String,
		base: Vec<String>,
		base_params: Vec<Value>,
		select: String,
		ordering: Ordering,
		distinct: Vec<String>,
		page: Page,
	) -> Result<Self> {
		let window = page.window(&ordering)?;
		Ok(Self { window, from, base, base_params, select, ordering, distinct, page })
	}

	/// The rows come back in the opposite order of the connection's (`last`).
	pub fn flipped(&self) -> bool {
		self.window.flip
	}

	/// The `WHERE` of the rows, without cursors: what `totalCount` and the aggregates
	/// count.
	pub fn base_where(&self) -> String {
		where_sql(&self.base)
	}

	pub fn base_params(&self) -> &[Value] {
		&self.base_params
	}

	/// Cursors compare the values of a unique ordering. Without one they are row numbers.
	fn keyset(&self) -> bool {
		!self.ordering.terms.is_empty() && self.ordering.unique
	}

	/// `WHERE …` over the base conditions and, optionally, the `after` (`lower`) and
	/// `before` (`upper`) cursor conditions. Parameters continue the base numbering.
	fn where_clause(&self, lower: bool, upper: bool) -> Result<(String, Params)> {
		let mut params = Params::from_values(self.base_params.clone());
		let mut conditions = self.base.clone();
		if !self.ordering.terms.is_empty() {
			if lower && let Some(cursor) = &self.page.after {
				conditions.push(cursor_condition(&self.ordering, cursor, true, &mut params)?);
			}
			if upper && let Some(cursor) = &self.page.before {
				conditions.push(cursor_condition(&self.ordering, cursor, false, &mut params)?);
			}
		}
		Ok((where_sql(&conditions), params))
	}

	/// The rows one cursor does not keep: those at it and beyond it in the other direction, for
	/// the "is there anything there" checks. The plain `NOT` of the condition of a key lets
	/// PostgreSQL turn it into a range; a term that can be `NULL` needs a condition of its own.
	fn beyond(&self, is_after: bool) -> Result<(String, Params)> {
		let cursor = if is_after { &self.page.after } else { &self.page.before };
		let mut params = Params::from_values(self.base_params.clone());
		let condition = match cursor {
			None => "false".to_string(),
			Some(cursor) if self.ordering.terms.iter().any(|term| term.nullable) =>
				cursor_complement(&self.ordering, cursor, is_after, &mut params)?,
			Some(cursor) => format!(
				"NOT ({})",
				cursor_condition(&self.ordering, cursor, is_after, &mut params)?
			),
		};
		Ok((condition, params))
	}

	/// The expression PostGraphile selects as `__cursor`:
	/// `json_build_array('prefix', json_build_array(expr, …))`, or, when the order does not
	/// identify a row, the row's number: `json_build_array('prefix', n)`.
	fn cursor_expression(&self) -> String {
		let prefix: Vec<String> = self
			.ordering
			.prefix
			.iter()
			.map(|p| format!("'{}'", p.replace('\'', "''")))
			.collect();
		if !self.keyset() {
			// A window function is computed before `OFFSET` skips rows, so the number of a row is
			// its place in the whole set: what the cursors of the reference service say too.
			return format!(
				"json_build_array({}, row_number() OVER (PARTITION BY 1))::text",
				prefix.join(", ")
			);
		}
		let values: Vec<String> = self.ordering.terms.iter().map(cursor_value).collect();
		format!(
			"json_build_array({}, json_build_array({}))::text",
			prefix.join(", "),
			values.join(", ")
		)
	}

	/// The cursor of a row, from the JSON that PostgreSQL built for it with
	/// [`Self::cursor_expression`]. The values of `bigint` and `numeric` terms come as text, and
	/// every number is written as `JSON.stringify` would write it, so the cursor is byte for byte
	/// the one PostGraphile gives for the same row, unless that would round a value.
	pub fn cursor_of(&self, raw: &str) -> String {
		let mut cursor: Value = serde_json::from_str(raw).unwrap_or(Value::Null);
		if self.keyset() &&
			let Some(Value::Array(values)) =
				cursor.as_array_mut().and_then(|parts| parts.last_mut())
		{
			for (value, term) in values.iter_mut().zip(&self.ordering.terms) {
				if term.wide &&
					let Value::String(text) = value
				{
					*value = exact_number(text);
				}
			}
		}
		normalise_numbers(&mut cursor);
		encode_value(&cursor)
	}

	/// The page of rows. With `cursors`, each row also carries its cursor in
	/// [`CURSOR_COLUMN`]. A `last` request is returned in reverse order.
	pub fn rows(&self, cursors: bool) -> Result<(String, Vec<Value>)> {
		let window = &self.window;
		let (where_clause, mut params) = self.where_clause(true, true)?;

		let distinct = if self.distinct.is_empty() {
			String::new()
		} else {
			let columns: Vec<String> =
				self.distinct.iter().map(|c| crate::sql::ordering::column_expr(c)).collect();
			format!("DISTINCT ON ({}) ", columns.join(", "))
		};
		let cursor = if cursors {
			format!(", {} AS \"{CURSOR_COLUMN}\"", self.cursor_expression())
		} else {
			String::new()
		};
		let order = if self.ordering.terms.is_empty() {
			String::new()
		} else {
			let terms: Vec<String> =
				self.ordering.terms.iter().map(|t| t.sql(window.flip)).collect();
			format!("ORDER BY {}", terms.join(", "))
		};
		let limit = window
			.limit
			.map(|n| format!("LIMIT {}", params.push(Value::from(n))))
			.unwrap_or_default();
		let offset = if window.offset != 0 {
			format!("OFFSET {}", params.push(Value::from(window.offset)))
		} else {
			String::new()
		};

		let sql = format!(
			"SELECT {distinct}{select}{cursor} FROM {from} AS t {where_clause} {order} {limit} {offset}",
			select = self.select,
			from = self.from,
		);
		Ok((sql, params.into_vec()))
	}

	/// `totalCount`: every row of the connection, without cursors, pagination and
	/// `distinct`.
	pub fn count(&self) -> (String, Vec<Value>) {
		let sql = format!("SELECT COUNT(*) FROM {} AS t {}", self.from, where_sql(&self.base));
		(sql, self.base_params.clone())
	}

	/// `pageInfo.hasNextPage`, given the number of rows the page returned.
	///
	/// Port of `generateNextPrevPageSql`: a `before` cursor without `first` asks whether
	/// any row lies at or beyond it; with `first` (explicit, or the default in safe mode)
	/// it asks whether more rows follow the page — counted from `after`, and not bounded
	/// by `before`, exactly as PostGraphile does. Without a unique order it asks whether
	/// the set is longer than the window.
	pub fn has_next_page(&self, page_len: PageLen<'_>) -> Result<Flag> {
		if self.window.limit == Some(0) {
			return Ok(Flag::Known(false));
		}
		if !self.keyset() {
			let Some(limit) = self.window.limit else { return Ok(Flag::Known(false)) };
			let mut params = Params::from_values(self.base_params.clone());
			let skip = params.push(Value::from(self.window.skip(limit)?));
			let sql = format!(
				"SELECT EXISTS (SELECT 1 FROM {} AS t {} OFFSET {skip})",
				self.from,
				where_sql(&self.base)
			);
			return Ok(Flag::Query(sql, params.into_vec()));
		}
		let (has_first, has_before) = (self.page.first.is_some(), self.page.before.is_some());
		if !has_before && !has_first {
			return Ok(Flag::Known(false));
		}
		if has_before && !has_first {
			let (beyond, params) = self.beyond(false)?;
			let sql = format!(
				"SELECT EXISTS (SELECT 1 FROM {} AS t {} AND {beyond})",
				self.from,
				where_prefix(&self.base)
			);
			return Ok(Flag::Query(sql, params.into_vec()));
		}
		let (where_clause, mut params) = self.where_clause(true, false)?;
		let skip = match page_len {
			PageLen::Rows(rows) => params.push(Value::from(self.window.skip(rows as i64)?)),
			PageLen::Sql(rows) => {
				// A page is no longer than its limit: a sum that fits for the limit fits for the
				// page of every parent.
				self.window.skip(self.window.limit.unwrap_or_default())?;
				match self.window.offset {
					0 => rows.to_string(),
					offset => format!("{}::bigint + {rows}", params.push(Value::from(offset))),
				}
			},
		};
		let sql = format!(
			"SELECT EXISTS (SELECT 1 FROM {} AS t {where_clause} OFFSET {skip})",
			self.from
		);
		Ok(Flag::Query(sql, params.into_vec()))
	}

	/// `pageInfo.hasPreviousPage`, the mirror image of [`Self::has_next_page`]. An
	/// `offset` always means there is something before the page.
	pub fn has_previous_page(&self, page_len: PageLen<'_>) -> Result<Flag> {
		if self.window.limit == Some(0) {
			return Ok(Flag::Known(false));
		}
		if self.window.offset > 0 {
			return Ok(Flag::Known(true));
		}
		if !self.keyset() {
			return Ok(Flag::Known(false));
		}
		let (has_last, has_after) = (self.page.last.is_some(), self.page.after.is_some());
		if !has_after && !has_last {
			return Ok(Flag::Known(false));
		}
		if has_after && !has_last {
			let (beyond, params) = self.beyond(true)?;
			let sql = format!(
				"SELECT EXISTS (SELECT 1 FROM {} AS t {} AND {beyond})",
				self.from,
				where_prefix(&self.base)
			);
			return Ok(Flag::Query(sql, params.into_vec()));
		}
		let (where_clause, mut params) = self.where_clause(false, true)?;
		let skip = match page_len {
			PageLen::Rows(rows) => params.push(Value::from(rows)),
			PageLen::Sql(rows) => rows.to_string(),
		};
		let sql = format!(
			"SELECT EXISTS (SELECT 1 FROM {} AS t {where_clause} OFFSET {skip})",
			self.from
		);
		Ok(Flag::Query(sql, params.into_vec()))
	}
}

/// `WHERE a AND b`, or nothing.
pub fn where_sql(conditions: &[String]) -> String {
	if conditions.is_empty() {
		String::new()
	} else {
		format!("WHERE {}", conditions.join(" AND "))
	}
}

/// `WHERE a AND b` followed by something that continues with `AND`: with no conditions
/// the `WHERE` is `WHERE true`.
fn where_prefix(conditions: &[String]) -> String {
	if conditions.is_empty() { "WHERE true".to_string() } else { where_sql(conditions) }
}

/// The JSON value of one `ORDER BY` expression in a cursor. A `bigint` or a `numeric` is read as
/// its text: as a JSON number it would be read back as a double, which rounds it
/// ([`exact_number`]).
fn cursor_value(term: &OrderTerm) -> String {
	if term.wide { format!("({})::text", term.expr) } else { term.expr.clone() }
}

/// The largest integer a double (a JavaScript number) holds exactly.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// The value of a `bigint` or `numeric` term, read as text, as it goes into a cursor: the number
/// PostGraphile writes when a double holds the value exactly, so that both services write the same
/// cursor for an ordinary value, and the text itself when it does not. PostGraphile rounds such a
/// value, and a walk that follows its cursors repeats rows or skips them.
fn exact_number(text: &str) -> Value {
	let held = text
		.parse::<f64>()
		.ok()
		.filter(|f| f.abs() <= MAX_SAFE_INTEGER && same_decimal(text, &f.to_string()));
	match held {
		Some(f) if f.fract() == 0.0 => Value::from(f as i64),
		Some(f) => Value::from(f),
		None => Value::String(text.to_string()),
	}
}

/// Whether two decimal numbers written without an exponent (`-12.50`, `0.3`) are one number.
fn same_decimal(a: &str, b: &str) -> bool {
	fn parts(text: &str) -> (bool, &str, &str) {
		let (negative, digits) = text.strip_prefix('-').map_or((false, text), |rest| (true, rest));
		let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
		let (whole, fraction) = (whole.trim_start_matches('0'), fraction.trim_end_matches('0'));
		(negative && !(whole.is_empty() && fraction.is_empty()), whole, fraction)
	}
	parts(a) == parts(b)
}

/// A number that is a whole value below 2^53 is an integer for JavaScript (`5.0` is written `5`).
fn normalise_numbers(value: &mut Value) {
	match value {
		Value::Number(n) =>
			if let Some(f) = n
				.as_f64()
				.filter(|f| n.is_f64() && f.fract() == 0.0 && f.abs() < 9_007_199_254_740_992.0)
			{
				*value = Value::from(f as i64);
			},
		Value::Array(items) => items.iter_mut().for_each(normalise_numbers),
		Value::Object(map) => map.values_mut().for_each(normalise_numbers),
		_ => {},
	}
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;
	use crate::{
		schema::cursor::{encode_cursor, encode_value},
		sql::{
			ordering::{OrderTerm, Ordering},
			pagination::{Page, RawArgs},
		},
	};

	fn ordering() -> Ordering {
		Ordering {
			prefix: vec!["primary_key_asc".to_string()],
			terms: vec![OrderTerm {
				expr: "t.\"_id\"".to_string(),
				ascending: true,
				nulls_first: None,
				wide: false,
				nullable: false,
			}],
			unique: true,
		}
	}

	fn query(args: RawArgs) -> ConnectionQuery {
		query_over(args, ordering())
	}

	fn query_over(args: RawArgs, ordering: Ordering) -> ConnectionQuery {
		ConnectionQuery::new(
			"\"app\".\"books\"".to_string(),
			vec!["t._block_range @> $1::bigint".to_string()],
			vec![json!("9223372036854775807")],
			"t.\"id\"".to_string(),
			ordering,
			vec![],
			Page::new(args, true, 100).unwrap(),
		)
		.unwrap()
	}

	fn args() -> RawArgs {
		RawArgs::default()
	}

	fn cursor(id: &str) -> String {
		encode_cursor(&["primary_key_asc".to_string()], &[json!(id)])
	}

	#[test]
	fn node_postgres_array_literals() {
		assert_eq!(cursor_param(&json!([10, 20])), json!("{\"10\",\"20\"}"));
		assert_eq!(cursor_param(&json!(["a\"b", null, ["c"]])), json!("{\"a\\\"b\",NULL,{\"c\"}}"));
		assert_eq!(cursor_param(&json!(true)), json!("true"));
		assert_eq!(cursor_param(&json!(null)), json!(null));
	}

	#[test]
	fn rows_page() {
		let mut a = args();
		a.first = Some(3);
		a.offset = Some(2);
		let (sql, params) = query(a).rows(true).unwrap();
		assert_eq!(
			sql,
			"SELECT t.\"id\", json_build_array('primary_key_asc', json_build_array(t.\"_id\"))::text AS \"__cursor\" FROM \"app\".\"books\" AS t WHERE t._block_range @> $1::bigint ORDER BY t.\"_id\" ASC LIMIT $2 OFFSET $3"
		);
		assert_eq!(params[1..], [json!(3), json!(2)]);
	}

	#[test]
	fn last_flips_the_order() {
		let mut a = args();
		a.last = Some(2);
		let (sql, params) = query(a).rows(false).unwrap();
		assert!(sql.contains("ORDER BY t.\"_id\" DESC LIMIT $2"), "{sql}");
		assert_eq!(params[1], json!(2));
	}

	#[test]
	fn both_cursors_are_applied() {
		let mut a = args();
		a.after = Some(cursor("a"));
		a.before = Some(cursor("b"));
		let (sql, params) = query(a).rows(false).unwrap();
		assert!(sql.contains("t.\"_id\" > $2"), "{sql}");
		assert!(sql.contains("t.\"_id\" < $4"), "{sql}");
		assert_eq!(params.len(), 5);
	}

	#[test]
	fn count_ignores_cursors_and_pagination() {
		let mut a = args();
		a.first = Some(1);
		a.after = Some(cursor("a"));
		let (sql, params) = query(a).count();
		assert_eq!(
			sql,
			"SELECT COUNT(*) FROM \"app\".\"books\" AS t WHERE t._block_range @> $1::bigint"
		);
		assert_eq!(params.len(), 1);
	}

	#[test]
	fn unbounded_forward_page_has_no_next_page() {
		assert!(matches!(
			query(args()).has_next_page(PageLen::Rows(5)).unwrap(),
			Flag::Known(false)
		));
		assert!(matches!(
			query(args()).has_previous_page(PageLen::Rows(5)).unwrap(),
			Flag::Known(false)
		));
	}

	#[test]
	fn offset_means_a_previous_page() {
		let mut a = args();
		a.first = Some(2);
		a.offset = Some(1);
		assert!(matches!(query(a).has_previous_page(PageLen::Rows(2)).unwrap(), Flag::Known(true)));
	}

	#[test]
	fn next_page_counts_past_the_page() {
		let mut a = args();
		a.first = Some(2);
		a.offset = Some(1);
		let Flag::Query(sql, params) = query(a).has_next_page(PageLen::Rows(2)).unwrap() else {
			panic!()
		};
		assert!(sql.ends_with("OFFSET $2)"), "{sql}");
		assert_eq!(params[1], json!(3));
	}

	/// The statement of every parent of a page reads the length of that parent's page from SQL, and
	/// its text does not change with it.
	#[test]
	fn a_page_length_can_be_read_by_the_statement() {
		let rows = "__parent.v2::bigint";
		let mut a = args();
		a.first = Some(2);
		let Flag::Query(sql, params) = query(a).has_next_page(PageLen::Sql(rows)).unwrap() else {
			panic!()
		};
		assert!(sql.ends_with(&format!("OFFSET {rows})")), "{sql}");
		assert_eq!(params.len(), 1);
		// The offset of the window comes before it.
		let mut a = args();
		a.first = Some(2);
		a.offset = Some(1);
		let Flag::Query(sql, params) = query(a).has_next_page(PageLen::Sql(rows)).unwrap() else {
			panic!()
		};
		assert!(sql.ends_with(&format!("OFFSET $2::bigint + {rows})")), "{sql}");
		assert_eq!(params[1], json!(1));
		let mut a = args();
		a.last = Some(2);
		a.before = Some(cursor("b"));
		let Flag::Query(sql, params) = query(a).has_previous_page(PageLen::Sql(rows)).unwrap()
		else {
			panic!()
		};
		assert!(sql.ends_with(&format!("OFFSET {rows})")), "{sql}");
		assert_eq!(params.len(), 3);
		// An offset that cannot be added to a page is refused, whatever the length of the page.
		let huge = RawArgs { first: Some(2), offset: Some(i64::MAX), ..args() };
		assert!(query(huge).has_next_page(PageLen::Sql(rows)).is_err());
	}

	#[test]
	fn before_without_first_looks_at_rows_beyond_the_cursor() {
		let mut a = args();
		a.before = Some(cursor("b"));
		let Flag::Query(sql, params) = query(a).has_next_page(PageLen::Rows(2)).unwrap() else {
			panic!()
		};
		assert!(sql.contains("AND NOT ((("), "{sql}");
		assert_eq!(params.len(), 3);
	}

	fn wide_ordering() -> Ordering {
		let mut ordering = ordering();
		ordering.terms[0].expr = "t.\"amount\"".to_string();
		ordering.terms[0].wide = true;
		ordering
	}

	/// What lies beyond a cursor includes the rows it cannot tell about, when a term can be `NULL`:
	/// the condition says where the NULLs are, so that an index can serve it, and is not the
	/// negation of the other one.
	#[test]
	fn the_rows_beyond_a_cursor_say_where_the_nulls_are() {
		let mut ordering = ordering();
		ordering.terms[0].nullable = true;
		let mut a = args();
		a.before = Some(cursor("b"));
		let Flag::Query(sql, params) =
			query_over(a, ordering).has_next_page(PageLen::Rows(2)).unwrap()
		else {
			panic!()
		};
		assert!(!sql.contains("NOT TRUE") && !sql.contains("AND NOT ("), "{sql}");
		// At the cursor, or after it, and the NULLs come after every value.
		assert!(
			sql.ends_with(
				r#"AND ((('primary_key_asc') IS DISTINCT FROM ($3)) OR (((t."_id" > $2 OR t."_id" IS NULL) OR (t."_id" = $2 AND true)))))"#
			),
			"{sql}"
		);
		assert_eq!(params.len(), 3);
	}

	#[test]
	fn wide_numbers_come_out_of_the_database_as_text() {
		let (sql, _) = query_over(args(), wide_ordering()).rows(true).unwrap();
		assert!(sql.contains("json_build_array((t.\"amount\")::text)"), "{sql}");
	}

	/// A double that holds a value exactly is a number, as PostGraphile writes it; anything it
	/// would round is the value's text.
	#[test]
	fn a_wide_value_is_a_number_only_when_a_double_holds_it() {
		for (text, number) in [
			("5", json!(5)),
			("-5", json!(-5)),
			("1.50", json!(1.5)),
			("0.1", json!(0.1)),
			("9007199254740991", json!(9007199254740991_i64)),
			("-9007199254740991", json!(-9007199254740991_i64)),
		] {
			assert_eq!(exact_number(text), number, "{text}");
		}
		for text in [
			"9007199254740992",
			"9223372036854775807",
			"123456789012345678901234567890",
			// The double nearest to 0.1 is not 0.1, so this is not held by one.
			"0.1000000000000000055511151231257827",
			"0.00073046018989344991234",
			"123456789.123456789",
			"3.46410161513775458705",
			"NaN",
			"Infinity",
		] {
			assert_eq!(exact_number(text), json!(text), "{text}");
		}
	}

	#[test]
	fn decimals_are_compared_as_numbers() {
		assert!(same_decimal("1.50", "1.5"));
		assert!(same_decimal("007", "7"));
		assert!(same_decimal("-0", "0"));
		assert!(!same_decimal("-1", "1"));
		assert!(!same_decimal("0.1", "0.10000000000000002"));
	}

	/// The cursor of a row is what PostgreSQL built, with the text of a wide term turned back into
	/// a number where a double holds it, and a whole number written as JavaScript writes it.
	#[test]
	fn the_cursor_of_a_row_is_written_as_javascript_writes_it() {
		let ordering = Ordering {
			prefix: vec!["x_asc".to_string()],
			terms: ["t.a", "t.b", "t.c", "t.d"]
				.iter()
				.enumerate()
				.map(|(i, expr)| OrderTerm {
					expr: expr.to_string(),
					ascending: true,
					nulls_first: None,
					// `d` is a `numeric` and so are the two before it; `a` is a float.
					wide: i > 0,
					nullable: true,
				})
				.collect(),
			unique: true,
		};
		let query = query_over(args(), ordering);
		let cursor =
			|raw: &str| crate::schema::cursor::decode_cursor(&query.cursor_of(raw)).unwrap();
		assert_eq!(
			cursor(r#"["x_asc", [5.0, "5.0", "0.00073046018989344991234", null]]"#),
			json!(["x_asc", [5, 5, "0.00073046018989344991234", null]])
		);
		// A text that looks like a number is only read as one at a wide term.
		assert_eq!(cursor(r#"["x_asc", ["5", "5", "9007199254740993", "x"]]"#)[1][0], json!("5"));
		// Something that is not a cursor stays as it is, and is not a panic.
		assert_eq!(query.cursor_of("not json"), crate::schema::cursor::encode_value(&Value::Null));
	}

	fn unordered() -> Ordering {
		Ordering { prefix: vec!["natural".to_string()], terms: vec![], unique: false }
	}

	#[test]
	fn an_unordered_set_numbers_its_rows() {
		let mut a = args();
		a.first = Some(2);
		a.offset = Some(1);
		let (sql, params) = query_over(a, unordered()).rows(true).unwrap();
		// The number of a row is its place in the whole set, not in the page: the window is
		// computed before the offset skips rows.
		assert!(
			sql.contains("json_build_array('natural', row_number() OVER (PARTITION BY 1))::text"),
			"{sql}"
		);
		assert!(sql.ends_with("LIMIT $2 OFFSET $3"), "{sql}");
		assert!(!sql.contains("ORDER BY"), "{sql}");
		// The limit and the offset.
		assert_eq!(params[1..], [json!(2), json!(1)]);
	}

	#[test]
	fn natural_cursors_become_offset_and_limit() {
		let mut a = args();
		a.after = Some(encode_value(&json!(["natural", 3])));
		a.before = Some(encode_value(&json!(["natural", 7])));
		let (sql, params) = query_over(a, unordered()).rows(false).unwrap();
		assert!(sql.ends_with("LIMIT $2 OFFSET $3"), "{sql}");
		assert_eq!(params[1..], [json!(3), json!(3)]);
	}

	#[test]
	fn an_unordered_set_has_a_next_page_when_it_is_longer_than_the_window() {
		let mut a = args();
		a.first = Some(2);
		let Flag::Query(sql, params) =
			query_over(a, unordered()).has_next_page(PageLen::Rows(2)).unwrap()
		else {
			panic!()
		};
		assert!(sql.ends_with("OFFSET $2)"), "{sql}");
		assert_eq!(params[1], json!(2));
		let mut a = args();
		a.first = Some(2);
		a.offset = Some(1);
		let query = query_over(a, unordered());
		assert!(matches!(query.has_previous_page(PageLen::Rows(2)).unwrap(), Flag::Known(true)));
	}

	/// A default of `Int` used to take any size, and the sum of the arguments overflowed.
	#[test]
	fn page_arguments_too_large_to_add_are_an_error() {
		let huge = || RawArgs { first: Some(2), offset: Some(i64::MAX), ..args() };
		// Past the page, from the offset.
		assert!(query(huge()).has_next_page(PageLen::Rows(2)).is_err());
		// Past the window of a set without a key.
		assert!(query_over(huge(), unordered()).has_next_page(PageLen::Rows(2)).is_err());
		// A row number cursor adds to the offset.
		let natural = RawArgs {
			offset: Some(i64::MAX),
			after: Some(encode_value(&json!(["natural", 3]))),
			..args()
		};
		let page = Page::new(natural, true, 100).unwrap();
		assert!(
			ConnectionQuery::new(
				"\"app\".\"books\"".to_string(),
				vec![],
				vec![],
				"t.\"id\"".to_string(),
				unordered(),
				vec![],
				page,
			)
			.is_err()
		);
		// What fits is still added.
		let fits = RawArgs { first: Some(2), offset: Some(i64::MAX - 2), ..args() };
		let Flag::Query(sql, params) = query(fits).has_next_page(PageLen::Rows(2)).unwrap() else {
			panic!()
		};
		assert!(sql.ends_with("OFFSET $2)"), "{sql}");
		assert_eq!(params[1], json!(i64::MAX));
	}

	/// Every number of a page is a parameter. A statement that wrote them into its text would be
	/// prepared again for every `first` and `offset` a client sends, and each stays on the server.
	#[test]
	fn the_text_of_a_statement_does_not_depend_on_the_page() {
		let page = |first: i64, offset: i64, ordering: fn() -> Ordering| {
			let mut a = args();
			a.first = Some(first);
			a.offset = Some(offset);
			let query = query_over(a, ordering());
			let rows = query.rows(true).unwrap().0;
			let Flag::Query(next, _) = query.has_next_page(PageLen::Rows(first as usize)).unwrap()
			else {
				panic!()
			};
			(rows, next)
		};
		for ordering in [ordering, unordered] {
			let first = page(1, 1, ordering);
			for (n, offset) in [(2, 5), (10, 100), (100, 9_999), (1_000, 123_456_789)] {
				assert_eq!(page(n, offset, ordering), first, "first {n} offset {offset}");
			}
			assert!(!first.0.contains("123456789"));
		}
		// And the flag of the page before.
		let before = |last: i64| {
			let mut a = args();
			a.last = Some(last);
			a.before = Some(cursor("b"));
			let Flag::Query(sql, params) =
				query(a).has_previous_page(PageLen::Rows(last as usize)).unwrap()
			else {
				panic!()
			};
			(sql, params.last().cloned())
		};
		let (sql, offset) = before(2);
		assert!(sql.ends_with("OFFSET $4)"), "{sql}");
		assert_eq!(offset, Some(json!(2)));
		assert_eq!(before(50).0, sql);
	}

	#[test]
	fn cursors_need_a_unique_order() {
		let mut ordering = ordering();
		ordering.unique = false;
		let mut a = args();
		a.after = Some(cursor("a"));
		assert!(query_over(a, ordering).rows(false).is_err());
	}
}
