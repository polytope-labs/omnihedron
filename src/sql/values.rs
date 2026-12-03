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

//! Row values: how PostgreSQL hands a column back, how the row is read, and how
//! parameters are sent.
//!
//! PostGraphile never formats a value itself. It asks PostgreSQL to render each
//! column (`to_json`, `::text`, a `json_agg` over `unnest` for arrays) and reads the
//! result back, so the output is PostgreSQL's own text for the type. This module is
//! that rule set, ported from `pgTweakFragmentForTypeAndModifier` in
//! `x-graphile-build-pg`'s `PgTypesPlugin`:
//!
//! - [`select_list`] — the one way to build a row `SELECT` list. Filters, `ORDER BY` and cursors
//!   keep using the raw column; only what is *returned* goes through the tweak.
//! - [`row_to_json`] — reads a row of such a `SELECT` back into JSON.
//! - [`output_value`] — PostGraphile's `pg2gql` step: the last conversion of a value into the
//!   GraphQL scalar (`interval` text → `Interval`, `point` text → `Point`, JS number rules for
//!   `Int`/`Float`).
//! - [`json_to_pg_params`] — the other direction: query parameters.

use std::{
	collections::HashSet,
	sync::{Arc, LazyLock, Mutex, PoisonError},
};

use async_graphql::{Name, Value as GqlValue, dynamic::ResolverContext};
use bytes::BytesMut;
use regex::Regex;
use serde_json::{Map, Number, Value};
use tokio_postgres::types::{Format, FromSql, IsNull, ToSql, Type};

use crate::{
	introspection::{
		TableInfo,
		model::{BLOCK_RANGE, ColumnInfo},
		types::{RANGE_TYPES, column_shape},
	},
	sql::{filter::FilterContext, quote},
};

// ── SELECT list ──────────────────────────────────────────────────────────────

/// How PostgreSQL returns a column, and so which arm of [`row_to_json`] reads it.
enum Rendering {
	/// The column itself. Its wire type already is the JSON type.
	Native,
	/// A `::text` cast, so no digit is lost (`bigint`, `numeric`) or so the text can be
	/// parsed (`interval`).
	Text,
	/// `to_json(…)`: PostgreSQL's own JSON text for the type.
	Json,
}

fn rendering(udt_name: &str) -> Rendering {
	match udt_name {
		"bool" | "int2" | "int4" | "text" | "varchar" | "bpchar" | "name" | "json" | "jsonb" =>
			Rendering::Native,
		"int8" | "numeric" | "oid" | "money" | "interval" => Rendering::Text,
		_ => Rendering::Json,
	}
}

/// `pgTweakFragmentForTypeAndModifier`: the expression that gives the value of `fragment`,
/// a scalar of type `udt_name`, to the JSON builder.
fn tweak(udt_name: &str, fragment: &str) -> String {
	match udt_name {
		// Too wide for a JavaScript number, or text that is parsed later.
		"int8" | "numeric" | "oid" | "interval" => format!("({fragment})::text"),
		"money" => format!("({fragment})::numeric::text"),
		_ => match RANGE_TYPES.iter().find(|(range, ..)| *range == udt_name) {
			Some((_, _, subtype)) => range_tweak(fragment, subtype),
			// Everything else is rendered by `to_json`: dates and times as ISO 8601 in the
			// session time zone, `bytea` as `\x…`, `inet` with its netmask, and so on.
			None => fragment.to_string(),
		},
	}
}

/// A range as `{start: {value, inclusive}, end: {value, inclusive}}`, each bound `null` when
/// the range is open on that side.
fn range_tweak(fragment: &str, subtype: &str) -> String {
	let bound = |side: &str| {
		let value = tweak(subtype, &format!("{side}({fragment})"));
		format!(
			"CASE WHEN {side}({fragment}) IS NULL THEN NULL ELSE json_build_object('value', \
			 {value}, 'inclusive', {side}_inc({fragment})) END"
		)
	};
	format!(
		"CASE WHEN ({fragment}) IS NULL THEN NULL ELSE json_build_object('start', {}, 'end', {}) \
		 END",
		bound("lower"),
		bound("upper")
	)
}

/// The SQL that returns `col` of the table aliased `alias`, named after the column.
fn column_expr(col: &ColumnInfo, alias: &str) -> String {
	let name = quote(&col.name);
	let fragment = format!("{alias}.{name}");
	let (udt_name, is_array) = column_shape(&col.pg_type, &col.udt_name);

	if is_array {
		// `unnest` flattens a multi-dimensional array and `json_agg` keeps NULL elements,
		// exactly as PostGraphile reads arrays.
		let element = tweak(udt_name, "_v");
		return format!(
			"(CASE WHEN {fragment} IS NULL THEN NULL WHEN coalesce(array_length({fragment}, 1), \
			 0) = 0 THEN '[]'::json ELSE (SELECT json_agg({element}) FROM unnest({fragment}) AS \
			 _u(_v)) END) AS {name}"
		);
	}

	match rendering(udt_name) {
		Rendering::Native => fragment,
		Rendering::Text => format!("{} AS {name}", tweak(udt_name, &fragment)),
		Rendering::Json => format!("to_json({}) AS {name}", tweak(udt_name, &fragment)),
	}
}

/// The `SELECT` list that returns the rows of `table` (aliased `alias`) the way PostGraphile
/// does: one expression per column, named after the column.
///
/// `columns` limits and orders the list; `None` returns what a whole row is read with
/// ([`TableInfo::row_columns`]). A name the table does not have is passed through untouched so
/// the database reports it.
///
/// A name in `columns` is read even when the schema hides its column: the callers ask for what
/// they need (the key of a row), and no field can show a hidden column.
pub fn select_list(table: &TableInfo, columns: Option<&[String]>, alias: &str) -> String {
	let expr = |name: &String| match table.column_even_if_hidden(name) {
		Some(col) => column_expr(col, alias),
		None => format!("{alias}.{}", quote(name)),
	};
	let exprs: Vec<String> = match columns {
		Some(names) => names.iter().filter(|name| *name != BLOCK_RANGE).map(expr).collect(),
		None => table
			.row_columns()
			.filter(|col| col.name != BLOCK_RANGE)
			.map(|col| column_expr(col, alias))
			.collect(),
	};
	exprs.join(", ")
}

/// The introspected table behind a resolver, for building its [`select_list`].
pub fn table_info<'a>(
	ctx: &ResolverContext<'a>,
	table: &str,
) -> async_graphql::Result<&'a TableInfo> {
	ctx.data::<Arc<FilterContext>>()?
		.infos
		.get(table)
		.map(|info| &**info)
		.ok_or_else(|| async_graphql::Error::new(format!("Unknown table: {table}")))
}

// ── Reading rows ─────────────────────────────────────────────────────────────

/// The key of a row, beside its columns, that says which of them could not be read, and why (an
/// object of column → reason). Such a column is NULL in the row, and the field that reads it is an
/// error: a value the service cannot read is not a value that is not there.
pub const UNREADABLE: &str = "__unreadable";

/// Read a row returned by a [`select_list`] query into JSON, one key per column.
///
/// Only the wire types [`select_list`] produces occur: `json`/`jsonb` (read as JSON),
/// `text` (a `::text` cast or a text column), `bool`, `int2` and `int4`. A `bigint` is only ever
/// a counter such as `COUNT(*) OVER()`, which is not part of an entity.
pub fn row_to_json(row: &tokio_postgres::Row) -> Value {
	let mut map = Map::with_capacity(row.len());
	let mut unreadable = Map::new();
	for (idx, col) in row.columns().iter().enumerate() {
		let value = decode(row, idx, col.type_()).unwrap_or_else(|reason| {
			report_once(col.name(), col.type_(), &reason);
			unreadable.insert(col.name().to_string(), Value::String(reason));
			Value::Null
		});
		map.insert(col.name().to_string(), value);
	}
	if !unreadable.is_empty() {
		map.insert(UNREADABLE.to_string(), Value::Object(unreadable));
	}
	Value::Object(map)
}

/// The error of the field that reads the column `column` of `row`, when the row could not read it.
pub fn unreadable(row: &Value, column: &str) -> Option<async_graphql::Error> {
	let reason = row.get(UNREADABLE)?.get(column)?.as_str()?;
	Some(async_graphql::Error::new(format!(
		"The value of column \"{column}\" cannot be read: {reason}"
	)))
}

/// Say that a column of this type cannot be read, the first time it happens: the same column
/// fails in every row that holds such a value, and in every request that reads one.
fn report_once(column: &str, ty: &Type, reason: &str) {
	static REPORTED: LazyLock<Mutex<HashSet<(String, String)>>> = LazyLock::new(Mutex::default);
	let first = REPORTED
		.lock()
		.unwrap_or_else(PoisonError::into_inner)
		.insert((column.to_string(), ty.to_string()));
	if first {
		// What the database holds is not written as it is: it may have a line break in it.
		tracing::warn!(
			column = ?column,
			pg_type = %ty,
			reason = ?reason,
			"A value cannot be read: the field that reads it is an error (said once for each column and type)"
		);
	}
}

fn get<'a, T: FromSql<'a>>(row: &'a tokio_postgres::Row, idx: usize) -> Result<Option<T>, String> {
	row.try_get::<_, Option<T>>(idx).map_err(|error| {
		std::error::Error::source(&error).map_or_else(|| error.to_string(), ToString::to_string)
	})
}

fn decode(row: &tokio_postgres::Row, idx: usize, ty: &Type) -> Result<Value, String> {
	Ok(match *ty {
		Type::BOOL => get::<bool>(row, idx)?.map_or(Value::Null, Value::Bool),
		Type::INT2 => get::<i16>(row, idx)?.map_or(Value::Null, Value::from),
		Type::INT4 => get::<i32>(row, idx)?.map_or(Value::Null, Value::from),
		Type::INT8 => get::<i64>(row, idx)?.map_or(Value::Null, |n| Value::String(n.to_string())),
		Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME =>
			get::<String>(row, idx)?.map_or(Value::Null, Value::String),
		Type::JSON | Type::JSONB => get::<Value>(row, idx)?.map_or(Value::Null, js_json),
		_ => return Err(format!("the service does not read the type {ty}")),
	})
}

/// A JavaScript number as JSON prints it: a whole number below 1e21 is its digits, with no
/// fraction and no exponent (`1.0` is `1`, `9.223372036854776e16` is `92233720368547760`).
pub fn js_number(n: f64) -> Value {
	if n.fract() == 0.0 && n.abs() < 1e21 {
		// The shortest digits that identify the double, then zeros, as JavaScript prints it.
		let text = format!("{n:e}");
		if let Some((mantissa, exponent)) = text.split_once('e') {
			let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
			let width = exponent.parse::<usize>().map_or(1, |exponent| exponent + 1);
			let sign = if n.is_sign_negative() && n != 0.0 { "-" } else { "" };
			let whole = format!("{sign}{digits:0<width$}");
			if let Ok(whole) = whole.parse::<i64>() {
				return Value::from(whole);
			}
			if let Ok(whole) = whole.parse::<u64>() {
				return Value::from(whole);
			}
		}
	}
	Number::from_f64(n).map_or(Value::Null, Value::Number)
}

/// A JSON value as PostGraphile returns it: it is parsed by JavaScript, so a whole number
/// loses its fraction (`1.0` → `1`) and an object lists the keys that look like array indexes
/// first, in ascending order, before the rest in the order they were written.
///
/// Integers up to 2^64 are kept exactly, though beyond 2^53 JavaScript rounds them to the nearest
/// double, which loses data. A larger number is a double here too.
fn js_json(value: Value) -> Value {
	match value {
		Value::Number(n) if n.is_f64() => n.as_f64().map_or(Value::Number(n), js_number),
		Value::Array(items) => Value::Array(items.into_iter().map(js_json).collect()),
		Value::Object(map) => {
			let mut entries: Vec<(String, Value)> =
				map.into_iter().map(|(key, value)| (key, js_json(value))).collect();
			if entries.iter().any(|(key, _)| array_index(key).is_some()) {
				// Stable, so the non-index keys keep their order.
				entries.sort_by_key(|(key, _)| array_index(key).map_or((1, 0), |i| (0, i)));
			}
			Value::Object(entries.into_iter().collect())
		},
		other => other,
	}
}

/// The index a JavaScript engine orders an object key by, if it is a canonical array index.
fn array_index(key: &str) -> Option<u32> {
	let canonical =
		key.bytes().all(|b| b.is_ascii_digit()) && (key == "0" || !key.starts_with('0'));
	key.parse::<u32>().ok().filter(|&i| canonical && i != u32::MAX)
}

// ── GraphQL output ───────────────────────────────────────────────────────────

static INTERVAL: LazyLock<Regex> = LazyLock::new(|| {
	// PostGraphile's `parseInterval`: every part is optional, and PostgreSQL's `postgres` style
	// always prints the time as `[-]H:MM:SS[.ffffff]`.
	Regex::new(
		r"^(?:([+-]?[0-9]+)\s+years?)?\s*(?:([+-]?[0-9]+)\s+mons?)?\s*(?:([+-]?[0-9]+)\s+days?)?\s*(?:([+-])?([0-9]+):([0-9][0-9]):([0-9][0-9](?:\.[0-9]{1,6})?))?$",
	)
	.expect("interval regex is valid")
});

/// PostgreSQL's text for an `interval` as the `Interval` object. Text that is not an interval
/// is all zeros, as in PostGraphile.
fn parse_interval(text: &str) -> Value {
	let caps = INTERVAL.captures(text);
	let part = |i: usize| caps.as_ref().and_then(|c| c.get(i)).map(|m| m.as_str());
	let whole = |i: usize| part(i).and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
	// The sign of the time part applies to all of hours, minutes and seconds.
	let sign = if part(4) == Some("-") { -1 } else { 1 };
	let seconds = part(7).and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);

	let mut interval = Map::new();
	interval.insert("seconds".into(), js_number(sign as f64 * seconds));
	interval.insert("minutes".into(), Value::from(sign * whole(6)));
	interval.insert("hours".into(), Value::from(sign * whole(5)));
	interval.insert("days".into(), Value::from(whole(3)));
	interval.insert("months".into(), Value::from(whole(2)));
	interval.insert("years".into(), Value::from(whole(1)));
	Value::Object(interval)
}

/// PostgreSQL's text for a `point`, `(x,y)`, as the `Point` object, or `None` when it is not one.
fn parse_point(text: &str) -> Option<Value> {
	let (x, y) = text.strip_prefix('(')?.strip_suffix(')')?.split_once(',')?;
	let mut point = Map::new();
	point.insert("x".into(), js_number(x.trim().parse().ok()?));
	point.insert("y".into(), js_number(y.trim().parse().ok()?));
	Some(Value::Object(point))
}

/// How graphql-js prints a value in an error message.
fn inspect(value: &Value) -> String {
	value.to_string()
}

/// `GraphQLInt.serialize`: a whole number in 32 bits, given as a number or numeric text.
pub fn serialize_int(value: &Value) -> async_graphql::Result<GqlValue> {
	let number = match value {
		Value::Bool(b) => f64::from(u8::from(*b)),
		Value::Number(n) => n.as_f64().unwrap_or(f64::NAN),
		Value::String(s) if !s.is_empty() => s.trim().parse().unwrap_or(f64::NAN),
		_ => f64::NAN,
	};
	if !number.is_finite() || number.fract() != 0.0 {
		return Err(format!("Int cannot represent non-integer value: {}", inspect(value)).into());
	}
	if number > f64::from(i32::MAX) || number < f64::from(i32::MIN) {
		return Err(format!(
			"Int cannot represent non 32-bit signed integer value: {}",
			inspect(value)
		)
		.into());
	}
	Ok(GqlValue::Number((number as i64).into()))
}

/// `GraphQLFloat.serialize`: a finite number, given as a number or numeric text (`money` and
/// `NaN`/`Infinity` arrive as text).
pub fn serialize_float(value: &Value) -> async_graphql::Result<GqlValue> {
	let number = match value {
		Value::Bool(b) => f64::from(u8::from(*b)),
		Value::Number(n) => n.as_f64().unwrap_or(f64::NAN),
		Value::String(s) if !s.is_empty() => s.trim().parse().unwrap_or(f64::NAN),
		_ => f64::NAN,
	};
	if !number.is_finite() {
		return Err(format!("Float cannot represent non numeric value: {}", inspect(value)).into());
	}
	GqlValue::from_json(js_number(number)).map_err(Into::into)
}

/// One non-null value of the GraphQL type `type_name`. An unlisted type is a scalar that
/// prints its value as text, or an object type whose value is already the JSON object.
fn element_value(
	type_name: &str,
	is_enum: bool,
	value: &Value,
) -> async_graphql::Result<Option<GqlValue>> {
	if is_enum {
		return Ok(value.as_str().map(|label| GqlValue::Enum(Name::new(label))));
	}
	match (type_name, value) {
		("Int", _) => serialize_int(value).map(Some),
		("Float", _) => serialize_float(value).map(Some),
		("Interval", Value::String(text)) => Ok(GqlValue::from_json(parse_interval(text)).ok()),
		("Point", Value::String(text)) =>
			Ok(parse_point(text).and_then(|point| GqlValue::from_json(point).ok())),
		(_, Value::Number(n)) if !matches!(type_name, "JSON") => Ok(Some(GqlValue::String(
			// `String(value)` of a number, for a scalar such as `Date` or `BigInt`.
			n.to_string(),
		))),
		_ => Ok(GqlValue::from_json(value.clone()).ok()),
	}
}

/// PostGraphile's `pg2gql` for a column value of the GraphQL type `type_name`: `is_enum` is
/// set for enum columns and `is_list` for arrays, whose elements are converted one by one.
/// SQL `NULL` is `None`, never an object of nulls.
pub fn output_value(
	type_name: &str,
	is_enum: bool,
	is_list: bool,
	value: &Value,
) -> async_graphql::Result<Option<GqlValue>> {
	match value {
		Value::Null => Ok(None),
		Value::Array(items) if is_list => items
			.iter()
			.map(|item| match item {
				Value::Null => Ok(GqlValue::Null),
				item =>
					element_value(type_name, is_enum, item).map(|v| v.unwrap_or(GqlValue::Null)),
			})
			.collect::<async_graphql::Result<Vec<_>>>()
			.map(|items| Some(GqlValue::List(items))),
		value => element_value(type_name, is_enum, value),
	}
}

/// What a field returns when converting its value failed. graphql-js turns the error of a nullable
/// field into `null` plus an error that carries the field's path; a non-null field keeps the error,
/// which then nulls its parent.
pub fn null_on_error<T>(
	ctx: &ResolverContext<'_>,
	nullable: bool,
	result: async_graphql::Result<Option<T>>,
) -> async_graphql::Result<Option<T>> {
	match result {
		Err(error) if nullable => {
			ctx.add_error(ctx.set_error_path(error.into_server_error(ctx.item.pos)));
			Ok(None)
		},
		result => result,
	}
}

// ── Parameters ───────────────────────────────────────────────────────────────

/// A PostgreSQL parameter that sends its value as a text-encoded string and
/// accepts any server type.  PostgreSQL will apply its text input function to
/// coerce the value to whatever the column / expression expects (INT4, NUMERIC,
/// BIGINT, etc.).  This avoids the OID mismatch that occurs when the driver
/// sends a binary-encoded i64 for a column the server typed as INT4.
#[derive(Debug)]
struct TextParam(String);

impl ToSql for TextParam {
	fn to_sql(
		&self,
		_ty: &Type,
		buf: &mut BytesMut,
	) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
		buf.extend_from_slice(self.0.as_bytes());
		Ok(IsNull::No)
	}

	fn accepts(_ty: &Type) -> bool {
		true
	}

	fn encode_format(&self, _ty: &Type) -> Format {
		Format::Text
	}

	tokio_postgres::types::to_sql_checked!();
}

pub fn json_to_pg_params(params: &[Value]) -> Vec<Box<dyn ToSql + Sync + Send>> {
	params
		.iter()
		.map(|v| -> Box<dyn ToSql + Sync + Send> {
			match v {
				Value::Null => Box::new(Option::<String>::None),
				Value::Bool(b) => Box::new(*b),
				// Send numbers as text so PostgreSQL can coerce to any column type
				// (INT4, NUMERIC, BIGINT, etc.) without OID mismatch errors.
				Value::Number(n) => Box::new(TextParam(n.to_string())),
				// Send strings as text-encoded parameters so PostgreSQL can coerce
				// to the target column type (e.g. NUMERIC, BIGINT).  BigFloat/BigInt
				// values arrive as JSON strings from GraphQL; a native Rust String
				// binds as PG `text` which fails binary-protocol comparison against
				// numeric columns.  TextParam sends in text format, letting PG's
				// text input function handle the conversion.
				Value::String(s) => Box::new(TextParam(s.clone())),
				// Arrays / objects are serialised to JSON text.  TextParam accepts any
				// server type (including JSONB) and sends bytes in text format.
				Value::Array(_) | Value::Object(_) => Box::new(TextParam(v.to_string())),
			}
		})
		.collect()
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;

	fn col(name: &str, pg_type: &str, udt_name: &str) -> ColumnInfo {
		ColumnInfo {
			name: name.to_string(),
			pg_type: pg_type.to_string(),
			udt_name: udt_name.to_string(),
			is_nullable: true,
			ordinal_position: 1,
			..Default::default()
		}
	}

	fn expr(pg_type: &str, udt_name: &str) -> String {
		column_expr(&col("c", pg_type, udt_name), "t")
	}

	#[test]
	fn plain_types_are_read_as_they_are() {
		for (pg_type, udt) in [
			("boolean", "bool"),
			("smallint", "int2"),
			("integer", "int4"),
			("text", "text"),
			("character varying", "varchar"),
			("character", "bpchar"),
			("json", "json"),
			("jsonb", "jsonb"),
		] {
			assert_eq!(expr(pg_type, udt), "t.\"c\"", "{udt}");
		}
	}

	#[test]
	fn wide_numbers_are_text() {
		assert_eq!(expr("bigint", "int8"), "(t.\"c\")::text AS \"c\"");
		assert_eq!(expr("numeric", "numeric"), "(t.\"c\")::text AS \"c\"");
		assert_eq!(expr("oid", "oid"), "(t.\"c\")::text AS \"c\"");
		assert_eq!(expr("money", "money"), "(t.\"c\")::numeric::text AS \"c\"");
		assert_eq!(expr("interval", "interval"), "(t.\"c\")::text AS \"c\"");
	}

	#[test]
	fn everything_else_is_to_json() {
		for (pg_type, udt) in [
			("timestamp with time zone", "timestamptz"),
			("timestamp without time zone", "timestamp"),
			("date", "date"),
			("time with time zone", "timetz"),
			("bytea", "bytea"),
			("inet", "inet"),
			("cidr", "cidr"),
			("uuid", "uuid"),
			("real", "float4"),
			("double precision", "float8"),
			("tsvector", "tsvector"),
			("point", "point"),
			("USER-DEFINED", "some_enum"),
		] {
			assert_eq!(expr(pg_type, udt), "to_json(t.\"c\") AS \"c\"", "{udt}");
		}
	}

	#[test]
	fn arrays_aggregate_their_tweaked_elements() {
		let sql = expr("ARRAY", "_int8");
		assert!(sql.contains("json_agg((_v)::text) FROM unnest(t.\"c\") AS _u(_v)"), "{sql}");
		assert!(sql.contains("WHEN t.\"c\" IS NULL THEN NULL"), "{sql}");
		assert!(sql.contains("'[]'::json"), "{sql}");
		assert!(sql.ends_with("AS \"c\""), "{sql}");

		// An element that needs no tweak is aggregated as it is; `json_agg` renders it.
		assert!(expr("ARRAY", "_timestamptz").contains("json_agg(_v)"));
		assert!(expr("ARRAY", "_numeric").contains("json_agg((_v)::text)"));
		assert!(expr("ARRAY", "_money").contains("json_agg((_v)::numeric::text)"));
	}

	#[test]
	fn ranges_become_bound_objects() {
		let sql = expr("int8range", "int8range");
		assert!(sql.starts_with("to_json(CASE WHEN (t.\"c\") IS NULL THEN NULL"), "{sql}");
		assert!(sql.contains("'start', CASE WHEN lower(t.\"c\") IS NULL"), "{sql}");
		// The bound's value takes the subtype's tweak: `int8` is text.
		assert!(
			sql.contains(
				"json_build_object('value', (lower(t.\"c\"))::text, 'inclusive', lower_inc(t.\"c\"))"
			),
			"{sql}"
		);
		assert!(sql.contains("upper_inc(t.\"c\")"), "{sql}");
		// `int4` needs none.
		assert!(expr("int4range", "int4range").contains("'value', lower(t.\"c\"), "));
	}

	#[test]
	fn select_list_covers_the_requested_columns_in_order() {
		let table = TableInfo::new(
			"t",
			vec![
				col("id", "text", "text"),
				col("amount", "numeric", "numeric"),
				col("_block_range", "int8range", "int8range"),
			],
		);
		assert_eq!(select_list(&table, None, "t"), "t.\"id\", (t.\"amount\")::text AS \"amount\"");
		let wanted = vec!["amount".to_string(), "id".to_string(), "_block_range".to_string()];
		assert_eq!(
			select_list(&table, Some(&wanted), "x"),
			"(x.\"amount\")::text AS \"amount\", x.\"id\""
		);
		// A column the table does not have is left for the database to report.
		let unknown = vec!["nope".to_string()];
		assert_eq!(select_list(&table, Some(&unknown), "t"), "t.\"nope\"");
	}

	/// A whole row is its exposed columns and its key. The key may be a column the schema hides
	/// (`_id` is the key of a historical table, and `nodeId` is made of it); a column tagged
	/// `@omit` that is not the key is not read at all.
	#[test]
	fn a_whole_row_has_no_hidden_column_but_its_key() {
		let omitted = ColumnInfo {
			omit: crate::introspection::model::Omit { read: true, ..Default::default() },
			..col("secret", "text", "text")
		};
		let mut table = TableInfo::new(
			"t",
			vec![col("_id", "uuid", "uuid"), col("id", "text", "text"), omitted],
		);
		table.primary_keys = vec!["_id".to_string()];
		let list = select_list(&table, None, "t");
		assert!(list.contains("\"_id\"") && list.contains("\"id\""), "{list}");
		assert!(!list.contains("secret"), "{list}");
		// Asked for by name, a hidden column is still rendered the way its type needs.
		let wanted = vec!["_id".to_string()];
		assert_eq!(select_list(&table, Some(&wanted), "t"), "to_json(t.\"_id\") AS \"_id\"");
	}

	#[test]
	fn whole_numbers_print_without_a_fraction() {
		assert_eq!(js_number(5.0), json!(5));
		assert!(js_number(5.0).is_u64());
		assert_eq!(js_number(-0.0), json!(0));
		assert_eq!(js_number(-5.0), json!(-5));
		assert_eq!(js_number(100.0), json!(100));
		// Beyond 2^53 JavaScript prints the shortest digits, then zeros.
		assert_eq!(js_number(-9.223372036854776e16).to_string(), "-92233720368547760");
		assert_eq!(js_number(1.2345678901234567e19).to_string(), "12345678901234567000");
		assert_eq!(js_number(1e20), json!(1e20));
		assert_eq!(js_number(0.30000000000000004), json!(0.30000000000000004));
		assert_eq!(js_number(1e21), json!(1e21));
		assert_eq!(js_number(f64::NAN), Value::Null);
	}

	#[test]
	fn json_follows_javascript() {
		let parsed: Value = serde_json::from_str(
			r#"{"b": 1, "10": 1.0, "a": {"e": 1e3, "f": [1.0, 2.5]}, "9": 2}"#,
		)
		.unwrap();
		let value = js_json(parsed);
		let keys: Vec<&String> = value.as_object().unwrap().keys().collect();
		assert_eq!(keys, ["9", "10", "b", "a"]);
		assert_eq!(value["10"], json!(1));
		assert!(value["10"].is_u64());
		assert_eq!(value["a"]["e"], json!(1000));
		assert!(value["a"]["e"].is_u64());
		assert_eq!(value["a"]["f"], json!([1, 2.5]));
		// Beyond 2^53 the digits are kept.
		let big: Value = serde_json::from_str("12345678901234567890").unwrap();
		assert_eq!(js_json(big.clone()), big);
	}

	#[test]
	fn array_index_keys_are_canonical() {
		assert_eq!(array_index("0"), Some(0));
		assert_eq!(array_index("42"), Some(42));
		assert_eq!(array_index("042"), None);
		assert_eq!(array_index("-1"), None);
		assert_eq!(array_index("+1"), None);
		assert_eq!(array_index("a"), None);
		assert_eq!(array_index("4294967295"), None);
	}

	#[test]
	fn interval_text_is_parsed_like_postgraphile() {
		assert_eq!(
			parse_interval("1 year 2 mons 3 days 04:05:06"),
			json!({"seconds": 6, "minutes": 5, "hours": 4, "days": 3, "months": 2, "years": 1})
		);
		assert_eq!(
			parse_interval("-1 days -02:03:04.5"),
			json!({"seconds": -4.5, "minutes": -3, "hours": -2, "days": -1, "months": 0, "years": 0})
		);
		assert_eq!(
			parse_interval("00:00:00.5"),
			json!({"seconds": 0.5, "minutes": 0, "hours": 0, "days": 0, "months": 0, "years": 0})
		);
		assert_eq!(
			parse_interval("-4 years +5 days 100:00:00"),
			json!({"seconds": 0, "minutes": 0, "hours": 100, "days": 5, "months": 0, "years": -4})
		);
		// Not an interval: all zeros.
		assert_eq!(parse_interval("PT1H")["hours"], json!(0));
		assert!(parse_interval("1 day")["seconds"].is_u64());
	}

	#[test]
	fn point_text_is_parsed() {
		assert_eq!(parse_point("(1,2)"), Some(json!({"x": 1, "y": 2})));
		assert_eq!(parse_point("(1.5,-2e3)"), Some(json!({"x": 1.5, "y": -2000})));
		assert_eq!(parse_point("1,2"), None);
		assert_eq!(parse_point("(1)"), None);
	}

	#[test]
	fn int_and_float_follow_graphql_js() {
		assert_eq!(serialize_int(&json!(7)).unwrap(), GqlValue::from(7));
		assert_eq!(serialize_int(&json!("7")).unwrap(), GqlValue::from(7));
		assert!(serialize_int(&json!(1.5)).is_err());
		assert!(serialize_int(&json!(2147483648_i64)).is_err());
		assert!(serialize_int(&json!("x")).is_err());

		assert_eq!(serialize_float(&json!("12.34")).unwrap(), GqlValue::from(12.34));
		assert_eq!(serialize_float(&json!("5.00")).unwrap(), GqlValue::from(5));
		assert_eq!(serialize_float(&json!(0.5)).unwrap(), GqlValue::from(0.5));
		for text in ["NaN", "Infinity", "-Infinity", ""] {
			let err = serialize_float(&json!(text)).unwrap_err();
			assert_eq!(
				err.message,
				format!("Float cannot represent non numeric value: \"{text}\"")
			);
		}
	}

	#[test]
	fn output_values_follow_the_column_type() {
		let some = |v: Value| Some(GqlValue::from_json(v).unwrap());
		// SQL NULL is null, also for an object type.
		assert_eq!(output_value("Interval", false, false, &Value::Null).unwrap(), None);
		assert_eq!(output_value("Point", false, false, &Value::Null).unwrap(), None);
		assert_eq!(
			output_value("Point", false, false, &json!("(1,2)")).unwrap(),
			some(json!({"x": 1, "y": 2}))
		);
		assert_eq!(
			output_value("Interval", false, false, &json!("1 day")).unwrap(),
			some(
				json!({"seconds": 0, "minutes": 0, "hours": 0, "days": 1, "months": 0, "years": 0})
			)
		);
		assert_eq!(
			output_value("BigInt", false, true, &json!(["1", null])).unwrap(),
			some(json!(["1", null]))
		);
		assert_eq!(
			output_value("Status", true, true, &json!(["OPEN", null])).unwrap(),
			Some(GqlValue::List(vec![GqlValue::Enum(Name::new("OPEN")), GqlValue::Null]))
		);
		// A number printed by a scalar that is a string in GraphQL.
		assert_eq!(
			output_value("Date", false, false, &json!(1772737041639_i64)).unwrap(),
			some(json!("1772737041639"))
		);
		// JSON is never turned into text.
		assert_eq!(output_value("JSON", false, false, &json!(5)).unwrap(), some(json!(5)));
		assert!(output_value("Float", false, true, &json!(["NaN"])).is_err());
	}
}
