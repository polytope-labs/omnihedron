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

//! The aggregate specs, as data.
//!
//! This is the one definition of what `@subql/query` serves for `aggregates` and
//! `groupedAggregates` (its `PgAggregateSpecsPlugin.ts`, on top of `@graphile/pg-aggregates`).
//! The schema registers its types from it, the resolvers build their SQL from it and decode
//! the rows with it, so a rule is written once:
//!
//!   - which columns an aggregate applies to,
//!   - the SQL expression, and whether PostgreSQL renders it as `text`,
//!   - the GraphQL type of the result and whether it can be NULL,
//!   - the `groupBy` values a table gets, and how `having` turns into SQL.

use std::collections::HashSet;

use anyhow::bail;
use async_graphql::{Name, Value as GqlValue, indexmap::IndexMap};
use serde_json::Value;

use crate::{
	introspection::{
		model::{ColumnInfo, TableInfo},
		types::pg_type_to_graphql,
	},
	schema::inflector::{column_enum_name, column_field_name},
	sql::quote,
};

// ── Column types ─────────────────────────────────────────────────────────────

/// The PostgreSQL types the specs tell apart (`pg_type.oid` in `PgAggregateSpecsPlugin.ts`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PgKind {
	Int2,
	Int4,
	Int8,
	Float4,
	Float8,
	Numeric,
	Oid,
	Money,
	/// `regclass`, `regtype`, …: the GraphQL scalar the column itself has.
	Reg(&'static str),
	Date,
	Timestamp,
	Timestamptz,
	Other,
}

/// The object-identifier types besides `oid`, all of `pg_type.typcategory = 'N'`.
const REG_TYPES: [&str; 11] = [
	"regproc",
	"regprocedure",
	"regoper",
	"regoperator",
	"regclass",
	"regtype",
	"regconfig",
	"regdictionary",
	"regnamespace",
	"regrole",
	"regcollation",
];

impl PgKind {
	pub fn of(column: &ColumnInfo) -> Self {
		match column.udt_name.as_str() {
			"int2" => Self::Int2,
			"int4" => Self::Int4,
			"int8" => Self::Int8,
			"float4" => Self::Float4,
			"float8" => Self::Float8,
			"numeric" => Self::Numeric,
			"oid" => Self::Oid,
			"money" => Self::Money,
			reg if REG_TYPES.contains(&reg) => Self::Reg(pg_type_to_graphql("", reg)),
			"date" => Self::Date,
			"timestamp" => Self::Timestamp,
			"timestamptz" => Self::Timestamptz,
			_ => Self::Other,
		}
	}

	/// `pg_type.typcategory = 'N'` — what the TS service calls `isNumberLike`.
	fn is_number_like(self) -> bool {
		matches!(
			self,
			Self::Int2 |
				Self::Int4 |
				Self::Int8 |
				Self::Float4 |
				Self::Float8 |
				Self::Numeric |
				Self::Oid |
				Self::Money |
				Self::Reg(_)
		)
	}

	fn is_float(self) -> bool {
		matches!(self, Self::Float4 | Self::Float8)
	}
}

/// The GraphQL type of an aggregate's value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Out {
	Int,
	BigInt,
	Float,
	BigFloat,
	/// Another scalar, printed as the text PostgreSQL rendered (`RegClass`).
	Scalar(&'static str),
}

impl Out {
	pub fn type_name(self) -> &'static str {
		match self {
			Self::Int => "Int",
			Self::BigInt => "BigInt",
			Self::Float => "Float",
			Self::BigFloat => "BigFloat",
			Self::Scalar(name) => name,
		}
	}
}

// ── The specs ────────────────────────────────────────────────────────────────

/// One aggregate (`sum`, `min`, …), as `PgAggregateSpecsPlugin.ts` defines it.
pub struct AggregateSpec {
	/// The field name on `{Entity}Aggregates`. Its type is `{Entity}{Id}Aggregates`.
	pub id: &'static str,
	/// The SQL aggregate; `{}` stands for the column.
	sql: &'static str,
	/// TS casts the aggregate to `text`: clients then get PostgreSQL's exact digits. The
	/// statistical aggregates are not cast, so their value travels as a JSON number.
	text: bool,
	pub non_null: bool,
	/// `isSuitableType`: `false` means every column.
	numeric_only: bool,
	result: fn(PgKind) -> Out,
}

impl AggregateSpec {
	pub fn applies_to(&self, kind: PgKind) -> bool {
		!self.numeric_only || kind.is_number_like()
	}

	/// The type of the value for a column of type `kind` (`pgTypeAndModifierModifier`).
	pub fn result(&self, kind: PgKind) -> Out {
		(self.result)(kind)
	}

	/// The expression ([`Self::expression`]) is an `int8` or a `numeric`, which an ordering writes
	/// to a cursor exactly. A spec that casts to `text` orders by that text and writes it as it is.
	pub fn is_wide(&self, kind: PgKind) -> bool {
		!self.text && matches!(self.result(kind), Out::BigInt | Out::BigFloat)
	}

	/// The `{Id}` in `{Entity}{Id}Aggregates` and `Having{Id}Input`.
	pub fn type_suffix(&self) -> String {
		let mut chars = self.id.chars();
		chars
			.next()
			.map(|c| c.to_uppercase().chain(chars).collect())
			.unwrap_or_default()
	}

	/// The aggregate exactly as TS writes it, `::text` included.
	pub fn expression(&self, column: &str) -> String {
		let aggregate = self.compared(column);
		if self.text { format!("{aggregate}::text") } else { aggregate }
	}

	/// The aggregate with the type PostgreSQL gives it, which `having` compares. TS compares the
	/// text it selects, so `"9" > "10"`; a sum of 10 is not above 2.
	pub fn compared(&self, column: &str) -> String {
		self.sql.replace("{}", column)
	}

	/// The aggregate as `text`, for the select list: [`Self::decode`] reads it back.
	pub fn select_text(&self, column: &str) -> String {
		if self.text {
			self.expression(column)
		} else {
			format!("({})::text", self.expression(column))
		}
	}

	/// The value of the GraphQL field for the text PostgreSQL rendered for
	/// [`Self::select_text`]. An `Int` or `Float` stays text: the field serializes it with
	/// `GraphQLInt` / `GraphQLFloat` ([`crate::sql::values::serialize_int`] and
	/// [`crate::sql::values::serialize_float`]), as TS does, so `NaN` fails the field there.
	pub fn decode(&self, kind: PgKind, text: Option<&str>) -> Value {
		let Some(text) = text else { return Value::Null };
		match self.result(kind) {
			// A `BigFloat` that was not cast to text came out of PostgreSQL as a JSON number,
			// which JavaScript read as a double and printed again.
			Out::BigFloat if !self.text => Value::String(js_number_string(text)),
			_ => Value::String(text.to_string()),
		}
	}
}

/// What each field of a numeric column is, in `@graphile/pg-aggregates` order.
pub const SPECS: [AggregateSpec; 9] = [
	AggregateSpec {
		id: "sum",
		sql: "coalesce(sum({}), 0)",
		text: true,
		non_null: true,
		numeric_only: true,
		// `sum` widens: smallint and integer to bigint, bigint to numeric. A float and `money`
		// keep their type; everything else falls back to numeric.
		result: |kind| match kind {
			PgKind::Int2 | PgKind::Int4 => Out::BigInt,
			PgKind::Money => Out::Float,
			kind if kind.is_float() => Out::Float,
			_ => Out::BigFloat,
		},
	},
	AggregateSpec {
		id: "distinctCount",
		sql: "count(distinct {})",
		text: false,
		non_null: false,
		numeric_only: false,
		result: |_| Out::BigInt,
	},
	AggregateSpec {
		id: "min",
		sql: "min({})",
		text: true,
		non_null: false,
		numeric_only: true,
		result: own_type,
	},
	AggregateSpec {
		id: "max",
		sql: "max({})",
		text: true,
		non_null: false,
		numeric_only: true,
		result: own_type,
	},
	AggregateSpec {
		id: "average",
		sql: "avg({})",
		text: true,
		non_null: false,
		numeric_only: true,
		result: float_or_numeric,
	},
	AggregateSpec {
		id: "stddevSample",
		sql: "stddev_samp({})",
		text: false,
		non_null: false,
		numeric_only: true,
		result: float_or_numeric,
	},
	AggregateSpec {
		id: "stddevPopulation",
		sql: "stddev_pop({})",
		text: false,
		non_null: false,
		numeric_only: true,
		result: float_or_numeric,
	},
	AggregateSpec {
		id: "varianceSample",
		sql: "var_samp({})",
		text: false,
		non_null: false,
		numeric_only: true,
		result: float_or_numeric,
	},
	AggregateSpec {
		id: "variancePopulation",
		sql: "var_pop({})",
		text: false,
		non_null: false,
		numeric_only: true,
		result: float_or_numeric,
	},
];

/// `min` and `max` keep the column's own type.
fn own_type(kind: PgKind) -> Out {
	match kind {
		PgKind::Int2 | PgKind::Int4 => Out::Int,
		PgKind::Int8 => Out::BigInt,
		PgKind::Money => Out::Float,
		PgKind::Reg(name) => Out::Scalar(name),
		kind if kind.is_float() => Out::Float,
		_ => Out::BigFloat,
	}
}

/// Floating point columns stay floating point; everything else becomes `numeric`.
fn float_or_numeric(kind: PgKind) -> Out {
	if kind.is_float() { Out::Float } else { Out::BigFloat }
}

/// `pgAggregateGroupBySpecs`: a `groupBy` value that truncates a timestamp.
pub struct Truncation {
	/// Appended to the column's enum name, e.g. `CREATED_AT_TRUNCATED_TO_HOUR`.
	pub suffix: &'static str,
	sql: &'static str,
}

const TRUNCATIONS: [Truncation; 2] = [
	Truncation { suffix: "TRUNCATED_TO_HOUR", sql: "date_trunc('hour', {})" },
	Truncation { suffix: "TRUNCATED_TO_DAY", sql: "date_trunc('day', {})" },
];

/// The specs a schema is built from. With `--aggregate=false` TS empties both lists but keeps
/// every other aggregate plugin, so `aggregates { keys }` and `groupedAggregates { keys }`
/// stay.
pub struct Specs {
	pub aggregates: &'static [AggregateSpec],
	pub truncations: &'static [Truncation],
}

const ENABLED: Specs = Specs { aggregates: &SPECS, truncations: &TRUNCATIONS };
const DISABLED: Specs = Specs { aggregates: &[], truncations: &[] };

impl Specs {
	pub fn new(enabled: bool) -> &'static Specs {
		if enabled { &ENABLED } else { &DISABLED }
	}

	pub fn is_enabled(&self) -> bool {
		!self.aggregates.is_empty()
	}
}

// ── Per-table view ───────────────────────────────────────────────────────────

/// A column as the aggregates see it.
pub struct AggColumn {
	pub name: String,
	/// The GraphQL field name.
	pub field: String,
	pub kind: PgKind,
	/// The reason of the column's `@deprecated` tag: its aggregate fields are deprecated too
	/// (`PgColumnDeprecationPlugin` looks at every field of an attribute).
	pub deprecation: Option<String>,
}

/// One value of the `{Plural}GroupBy` enum.
pub struct GroupBy {
	pub value: String,
	column: String,
	truncation: Option<&'static Truncation>,
}

impl GroupBy {
	/// The SQL expression grouped on, with the table aliased as `alias`.
	pub fn expression(&self, alias: &str) -> String {
		let column = format!("{alias}.{}", quote(&self.column));
		match self.truncation {
			Some(t) => t.sql.replace("{}", &column),
			None => column,
		}
	}
}

/// Everything the aggregates of one table are built from. The schema registers its types
/// from it and the resolvers read it, so both agree on columns, names and `groupBy` values.
pub struct AggregateTable {
	/// The database table name.
	pub table: String,
	pub specs: &'static Specs,
	/// The columns the schema exposes. `AddAggregateTypesPlugin.js` walks `table.attributes` and
	/// never looks at `omit`, so the reference also aggregates `@omit` columns, `_id` and
	/// `_block_range`: a leak, which is not copied (see `tests/parity_schema.rs`).
	pub columns: Vec<AggColumn>,
	pub group_by: Vec<GroupBy>,
}

impl AggregateTable {
	pub fn new(table: &TableInfo, specs: &'static Specs) -> Self {
		let columns = table
			.columns
			.iter()
			.map(|c| AggColumn {
				name: c.name.clone(),
				field: column_field_name(&c.name),
				kind: PgKind::of(c),
				deprecation: c.deprecation.clone(),
			})
			.collect();

		// `AddGroupByAggregateEnumsPlugin.js` makes no enum for a table that omits `order`, and
		// `AddGroupByAggregateEnumValuesForColumnsPlugin.js` no value for a column that does
		// ("grouping requires ordering") or for a unique one ("no point grouping by something
		// unique").
		let mut values = HashSet::new();
		let mut group_by = Vec::new();
		for column in table.columns.iter().filter(|_| !table.omit.order) {
			let value = column_enum_name(&column.name);
			if column.omit.order || column.is_unique || !values.insert(value.clone()) {
				continue;
			}
			group_by.push(GroupBy {
				value: value.clone(),
				column: column.name.clone(),
				truncation: None,
			});
			if matches!(PgKind::of(column), PgKind::Timestamp | PgKind::Timestamptz) {
				for t in specs.truncations {
					group_by.push(GroupBy {
						value: format!("{value}_{}", t.suffix),
						column: column.name.clone(),
						truncation: Some(t),
					});
				}
			}
		}

		Self { table: table.name.clone(), specs, columns, group_by }
	}

	/// The column whose GraphQL field name is `field`.
	pub fn column(&self, field: &str) -> Option<&AggColumn> {
		self.columns.iter().find(|c| c.field == field)
	}

	pub fn group_by_value(&self, value: &str) -> Option<&GroupBy> {
		self.group_by.iter().find(|g| g.value == value)
	}

	/// The columns an aggregate applies to; the aggregate has no type when there are none.
	pub fn columns_of<'a>(
		&'a self,
		spec: &'a AggregateSpec,
	) -> impl Iterator<Item = &'a AggColumn> + 'a {
		self.columns.iter().filter(|c| spec.applies_to(c.kind))
	}

	/// `AddHavingAggregateTypesPlugin.js`: the `HAVING` condition for a `having` input, or `None`
	/// when it filters nothing (`{}`, every operator null). `params` already holds the `WHERE`
	/// parameters; the values added here continue the numbering.
	///
	/// TS has a defect here: its "nothing to filter" is `sql.true`, which does not exist in the
	/// `pg-sql2` it runs on, so `AND: []`, `OR: []`, `{sum: {}}` or an operator set to null fail
	/// with `Array index 0 is undefined`. Those are valid requests here. All but `OR: []` filter
	/// nothing; an `OR` of no conditions is false and lets no group through, as `or: []` lets no
	/// row through in a filter, so a client that builds the list gets the same answer from both.
	///
	/// What cannot be applied is an error, never a condition that is left out and so lets every
	/// group through: a key the input has no field for, and an operand that is not one value. A
	/// single `AND` or `OR` condition is a list of one, as GraphQL reads it.
	pub fn having_sql(
		&self,
		having: &GqlValue,
		params: &mut Vec<Value>,
		alias: &str,
	) -> anyhow::Result<Option<String>> {
		let GqlValue::Object(input) = having else {
			bail!("Expected value of type \"Having\", found {having}.");
		};
		only_known(input, |key| {
			matches!(key, "AND" | "OR") || self.specs.aggregates.iter().any(|s| s.id == key)
		})?;
		let mut fragments = Vec::new();
		for key in ["AND", "OR"] {
			let Some(items) = conditions(input.get(key))? else { continue };
			let children = items
				.iter()
				.map(|item| self.having_sql(item, params, alias))
				.collect::<anyhow::Result<Vec<_>>>()?;
			fragments.push(if key == "AND" { all_of(children) } else { any_of(children) });
		}
		for spec in self.specs.aggregates {
			let Some(columns) = object(input.get(spec.id))? else { continue };
			only_known(columns, |field| self.column(field).is_some())?;
			let mut by_column = Vec::new();
			for column in &self.columns {
				let Some(operators) = object(columns.get(column.field.as_str()))? else {
					continue;
				};
				only_known(operators, |name| HAVING_OPERATORS.iter().any(|(n, _)| *n == name))?;
				let expression = spec.compared(&format!("{alias}.{}", quote(&column.name)));
				let mut comparisons = Vec::new();
				for (operator, sql) in HAVING_OPERATORS {
					let Some(value) =
						operators.get(operator).map(having_param).transpose()?.flatten()
					else {
						continue;
					};
					params.push(value);
					comparisons.push(Some(format!("({expression} {sql} ${})", params.len())));
				}
				by_column.push(all_of(comparisons));
			}
			fragments.push(all_of(by_column));
		}
		Ok(all_of(fragments))
	}
}

/// The conditions of an `AND` or an `OR`: a list, or one condition, which GraphQL reads as a list
/// of one. `None` when there is no such key, or it is `null`.
fn conditions(value: Option<&GqlValue>) -> anyhow::Result<Option<&[GqlValue]>> {
	match value {
		None | Some(GqlValue::Null) => Ok(None),
		Some(GqlValue::List(items)) => Ok(Some(items)),
		Some(single @ GqlValue::Object(_)) => Ok(Some(std::slice::from_ref(single))),
		Some(other) => bail!("Expected a list of conditions, found {other}."),
	}
}

/// The fields of an input object, or `None` when there is no such key, or it is `null`.
fn object(value: Option<&GqlValue>) -> anyhow::Result<Option<&IndexMap<Name, GqlValue>>> {
	match value {
		None | Some(GqlValue::Null) => Ok(None),
		Some(GqlValue::Object(fields)) => Ok(Some(fields)),
		Some(other) => bail!("Expected an object, found {other}."),
	}
}

/// An input object that holds a key the input has no field for is not understood.
fn only_known(
	fields: &IndexMap<Name, GqlValue>,
	known: impl Fn(&str) -> bool,
) -> anyhow::Result<()> {
	match fields.keys().find(|key| !known(key.as_str())) {
		Some(key) => bail!("Unable to resolve having field '{key}'"),
		None => Ok(()),
	}
}

/// `(a) AND (b)`; a condition that filters nothing is left out.
fn all_of(conditions: impl IntoIterator<Item = Option<String>>) -> Option<String> {
	let conditions: Vec<String> = conditions.into_iter().flatten().collect();
	(!conditions.is_empty()).then(|| format!("({})", conditions.join(") AND (")))
}

/// `(a) OR (b)`; one condition that filters nothing makes the whole disjunction filter nothing, and
/// a disjunction of no conditions is false, as `or: []` is in a filter.
fn any_of(conditions: Vec<Option<String>>) -> Option<String> {
	if conditions.is_empty() {
		return Some("FALSE".to_string());
	}
	let conditions: Option<Vec<String>> = conditions.into_iter().collect();
	conditions.map(|c| format!("({})", c.join(") OR (")))
}

/// The operators of a `Having*Filter`, in TS order.
pub const HAVING_OPERATORS: [(&str, &str); 6] = [
	("equalTo", "="),
	("notEqualTo", "<>"),
	("greaterThan", ">"),
	("greaterThanOrEqualTo", ">="),
	("lessThan", "<"),
	("lessThanOrEqualTo", "<="),
];

/// A `having` value as the TS service sends it to PostgreSQL: JavaScript turns it into
/// text, and the aggregate's own type decides how PostgreSQL reads it back. `null` is no value
/// (the operator is not set); a list or an object is not one value, which `BigInt` and
/// `BigFloat`, taking any JSON, do not rule out.
fn having_param(value: &GqlValue) -> anyhow::Result<Option<Value>> {
	Ok(Some(Value::String(match value {
		GqlValue::Null => return Ok(None),
		GqlValue::Number(n) => match n.as_f64() {
			Some(f) if n.is_f64() => js_number_string(&f.to_string()),
			_ => n.to_string(),
		},
		GqlValue::String(s) => s.clone(),
		GqlValue::Boolean(b) => b.to_string(),
		GqlValue::Enum(name) => name.to_string(),
		other => bail!("Expected one value to compare with, found {other}."),
	})))
}

/// `Having{Kind}Filter`: the filter types `pgHavingFilterTypeForTypeAndModifier` hands out.
/// Other column types (text, uuid, …) get no `having` field.
#[derive(Clone, Copy)]
pub enum HavingKind {
	Int,
	Bigint,
	Float,
	Bigfloat,
	Datetime,
}

impl HavingKind {
	pub const ALL: [HavingKind; 5] =
		[Self::Int, Self::Bigint, Self::Float, Self::Bigfloat, Self::Datetime];

	pub fn of(kind: PgKind) -> Option<Self> {
		match kind {
			PgKind::Int2 | PgKind::Int4 => Some(Self::Int),
			PgKind::Int8 => Some(Self::Bigint),
			PgKind::Float4 | PgKind::Float8 => Some(Self::Float),
			PgKind::Numeric | PgKind::Money => Some(Self::Bigfloat),
			PgKind::Date | PgKind::Timestamp | PgKind::Timestamptz => Some(Self::Datetime),
			PgKind::Oid | PgKind::Reg(_) | PgKind::Other => None,
		}
	}

	pub fn type_name(self) -> &'static str {
		match self {
			Self::Int => "HavingIntFilter",
			Self::Bigint => "HavingBigintFilter",
			Self::Float => "HavingFloatFilter",
			Self::Bigfloat => "HavingBigfloatFilter",
			Self::Datetime => "HavingDatetimeFilter",
		}
	}

	/// The scalar the operators take.
	pub fn scalar(self) -> &'static str {
		match self {
			Self::Int => "Int",
			Self::Bigint => "BigInt",
			Self::Float => "Float",
			Self::Bigfloat => "BigFloat",
			Self::Datetime => "Datetime",
		}
	}
}

// ── Helpers ──────────────────────────────────────────────────────────────────

/// `String(Number(text))` in JavaScript: how the TS service shows a PostgreSQL `numeric` it
/// received as a JSON number. Text that is not a number is returned unchanged.
pub fn js_number_string(text: &str) -> String {
	let Ok(f) = text.parse::<f64>() else { return text.to_string() };
	if f.is_nan() {
		return "NaN".to_string();
	}
	if f.is_infinite() {
		return if f < 0.0 { "-Infinity" } else { "Infinity" }.to_string();
	}
	if f == 0.0 {
		return "0".to_string();
	}

	// `{:e}` prints the shortest digits that read back as the same double, the digits
	// JavaScript uses too: `d.ddd` and the exponent of the first digit.
	let scientific = format!("{:e}", f.abs());
	let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
	let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
	let exponent: i32 = exponent.parse().unwrap_or(0);
	// ECMAScript `Number::toString`: the value is 0.{digits} × 10^n.
	let (k, n) = (digits.len() as i32, exponent + 1);

	let body = if k <= n && n <= 21 {
		format!("{digits}{}", "0".repeat((n - k) as usize))
	} else if 0 < n && n <= 21 {
		format!("{}.{}", &digits[..n as usize], &digits[n as usize..])
	} else if -6 < n && n <= 0 {
		format!("0.{}{digits}", "0".repeat(-n as usize))
	} else {
		let sign = if n - 1 < 0 { '-' } else { '+' };
		let exp = (n - 1).abs();
		if k == 1 {
			format!("{digits}e{sign}{exp}")
		} else {
			format!("{}.{}e{sign}{exp}", &digits[..1], &digits[1..])
		}
	};
	if f < 0.0 { format!("-{body}") } else { body }
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;
	use crate::introspection::model::ColumnInfo;

	fn column(name: &str, udt: &str) -> ColumnInfo {
		ColumnInfo { name: name.to_string(), udt_name: udt.to_string(), ..Default::default() }
	}

	/// `unique` names the columns a single-column unique index covers.
	fn table(columns: Vec<ColumnInfo>, primary_keys: &[&str], unique: &[&str]) -> TableInfo {
		let columns = columns
			.into_iter()
			.map(|c| ColumnInfo { is_unique: unique.contains(&c.name.as_str()), ..c })
			.collect();
		let mut table = TableInfo::new("events", columns);
		table.primary_keys = primary_keys.iter().map(|c| c.to_string()).collect();
		table
	}

	fn spec(id: &str) -> &'static AggregateSpec {
		SPECS.iter().find(|s| s.id == id).unwrap()
	}

	#[test]
	fn spec_order_matches_the_ts_service() {
		let ids: Vec<_> = SPECS.iter().map(|s| s.id).collect();
		assert_eq!(
			ids,
			[
				"sum",
				"distinctCount",
				"min",
				"max",
				"average",
				"stddevSample",
				"stddevPopulation",
				"varianceSample",
				"variancePopulation"
			]
		);
	}

	#[test]
	fn only_distinct_count_applies_to_every_type() {
		for spec in &SPECS {
			assert_eq!(spec.applies_to(PgKind::Other), spec.id == "distinctCount", "{}", spec.id);
			assert!(spec.applies_to(PgKind::Oid), "{}", spec.id);
			assert!(spec.applies_to(PgKind::Float4), "{}", spec.id);
		}
	}

	#[test]
	fn sql_matches_the_ts_wrappers() {
		let c = "t.\"x\"";
		assert_eq!(spec("sum").expression(c), "coalesce(sum(t.\"x\"), 0)::text");
		assert_eq!(spec("min").expression(c), "min(t.\"x\")::text");
		assert_eq!(spec("max").expression(c), "max(t.\"x\")::text");
		assert_eq!(spec("average").expression(c), "avg(t.\"x\")::text");
		assert_eq!(spec("distinctCount").expression(c), "count(distinct t.\"x\")");
		// The four statistical aggregates have no `::text` in TS: they travel as JSON numbers.
		assert_eq!(spec("stddevSample").expression(c), "stddev_samp(t.\"x\")");
		assert_eq!(spec("stddevPopulation").expression(c), "stddev_pop(t.\"x\")");
		assert_eq!(spec("varianceSample").expression(c), "var_samp(t.\"x\")");
		assert_eq!(spec("variancePopulation").expression(c), "var_pop(t.\"x\")");
	}

	#[test]
	fn select_text_never_double_casts() {
		assert_eq!(spec("min").select_text("c"), "min(c)::text");
		assert_eq!(spec("stddevSample").select_text("c"), "(stddev_samp(c))::text");
		assert_eq!(spec("distinctCount").select_text("c"), "(count(distinct c))::text");
	}

	#[test]
	fn result_types_follow_the_widening_rules() {
		use Out::*;
		use PgKind::*;
		let table: [(&str, PgKind, Out); 24] = [
			("sum", Int2, BigInt),
			("sum", Int4, BigInt),
			("sum", Int8, BigFloat),
			("sum", Float4, Float),
			("sum", Float8, Float),
			("sum", Numeric, BigFloat),
			("sum", Oid, BigFloat),
			("min", Int2, Int),
			("min", Int4, Int),
			("min", Int8, BigInt),
			("min", Float4, Float),
			("max", Float8, Float),
			("max", Numeric, BigFloat),
			("max", Oid, BigFloat),
			("average", Int4, BigFloat),
			("average", Int8, BigFloat),
			("average", Float4, Float),
			("average", Numeric, BigFloat),
			("stddevSample", Int4, BigFloat),
			("stddevPopulation", Float8, Float),
			("varianceSample", Numeric, BigFloat),
			("variancePopulation", Float4, Float),
			("distinctCount", Other, BigInt),
			("distinctCount", Float8, BigInt),
		];
		for (id, kind, out) in table {
			assert_eq!(spec(id).result(kind), out, "{id} of {kind:?}");
		}
	}

	#[test]
	fn money_and_object_identifiers_are_numbers_too() {
		use Out::*;
		let reg = PgKind::of(&column("c", "regclass"));
		assert_eq!(reg, PgKind::Reg("RegClass"));
		assert_eq!(PgKind::of(&column("c", "money")), PgKind::Money);
		for (id, kind, out) in [
			// `sum(money)` is money, a Float; any other `sum` of an object identifier is numeric.
			("sum", PgKind::Money, Float),
			("sum", reg, BigFloat),
			// `min` / `max` keep the column's own type, whatever that scalar is.
			("min", PgKind::Money, Float),
			("max", reg, Scalar("RegClass")),
			("average", PgKind::Money, BigFloat),
			("stddevSample", reg, BigFloat),
		] {
			assert_eq!(spec(id).result(kind), out, "{id} of {kind:?}");
			assert!(spec(id).applies_to(kind), "{id} of {kind:?}");
		}
		// A type PostGraphile has no scalar for is printed as text.
		assert_eq!(PgKind::of(&column("c", "regcollation")), PgKind::Reg("String"));
		assert!(matches!(HavingKind::of(PgKind::Money), Some(HavingKind::Bigfloat)));
		assert!(HavingKind::of(reg).is_none());
	}

	#[test]
	fn only_sum_is_non_null() {
		for spec in &SPECS {
			assert_eq!(spec.non_null, spec.id == "sum", "{}", spec.id);
		}
	}

	#[test]
	fn decode_keeps_what_postgres_printed() {
		// `sum` of an empty set is coalesced to 0 in SQL; NULL stays NULL for the others.
		assert_eq!(spec("sum").decode(PgKind::Int4, Some("0")), json!("0"));
		assert_eq!(spec("min").decode(PgKind::Int4, None), Value::Null);
		// Int and Float are serialized by their field; the text is what that field reads.
		assert_eq!(spec("min").decode(PgKind::Int2, Some("32767")), json!("32767"));
		assert_eq!(spec("max").decode(PgKind::Float4, Some("3.14")), json!("3.14"));
		assert_eq!(spec("sum").decode(PgKind::Float8, Some("NaN")), json!("NaN"));
		assert_eq!(
			spec("min").decode(PgKind::Int8, Some("9223372036854775807")),
			json!("9223372036854775807")
		);
		// `average` keeps every digit PostgreSQL printed; it is text in TS.
		assert_eq!(
			spec("average").decode(PgKind::Int4, Some("2156418.750000000000")),
			json!("2156418.750000000000")
		);
		assert_eq!(spec("distinctCount").decode(PgKind::Other, Some("20")), json!("20"));
	}

	#[test]
	fn statistical_aggregates_go_through_a_javascript_number() {
		let var = spec("variancePopulation");
		assert_eq!(var.decode(PgKind::Int4, Some("8.2500000000000000")), json!("8.25"));
		assert_eq!(
			spec("varianceSample").decode(PgKind::Int4, Some("9.1666666666666667")),
			json!("9.166666666666666")
		);
		assert_eq!(
			spec("varianceSample").decode(PgKind::Numeric, Some("890107021784087257125233955327")),
			json!("8.901070217840873e+29")
		);
		// A floating point column keeps its text: the Float field prints it.
		assert_eq!(var.decode(PgKind::Float8, Some("1.5")), json!("1.5"));
	}

	#[test]
	fn javascript_number_printing() {
		for (input, expected) in [
			("0", "0"),
			("-0", "0"),
			("8.25", "8.25"),
			("100", "100"),
			("123456789012345680000", "123456789012345680000"),
			("1e21", "1e+21"),
			("1.5e300", "1.5e+300"),
			("0.000001", "0.000001"),
			("0.0000001", "1e-7"),
			("1.2345e-9", "1.2345e-9"),
			("-8.901070217840873e+29", "-8.901070217840873e+29"),
			("0.1", "0.1"),
			("NaN", "NaN"),
			("not a number", "not a number"),
		] {
			assert_eq!(js_number_string(input), expected, "{input}");
		}
	}

	#[test]
	fn group_by_values_follow_the_ts_rules() {
		let t = table(
			vec![
				column("id", "text"),
				column("name", "text"),
				column("created_at", "timestamp"),
				column("seen_at", "timestamptz"),
				column("day", "date"),
				column("_id", "uuid"),
				column("_block_range", "int8range"),
			],
			&["_id"],
			&["_id", "id"],
		);
		let at = AggregateTable::new(&t, Specs::new(true));
		let values: Vec<_> = at.group_by.iter().map(|g| g.value.as_str()).collect();
		// No unique (`id`), no omitted column; only timestamps are truncated, not dates.
		assert_eq!(
			values,
			[
				"NAME",
				"CREATED_AT",
				"CREATED_AT_TRUNCATED_TO_HOUR",
				"CREATED_AT_TRUNCATED_TO_DAY",
				"SEEN_AT",
				"SEEN_AT_TRUNCATED_TO_HOUR",
				"SEEN_AT_TRUNCATED_TO_DAY",
				"DAY"
			]
		);
		assert_eq!(
			at.group_by_value("CREATED_AT_TRUNCATED_TO_DAY").unwrap().expression("t"),
			"date_trunc('day', t.\"created_at\")"
		);
		assert_eq!(at.group_by_value("NAME").unwrap().expression("t"), "t.\"name\"");
	}

	#[test]
	fn disabled_aggregates_keep_plain_group_by_values() {
		let t = table(vec![column("name", "text"), column("at", "timestamp")], &[], &[]);
		let at = AggregateTable::new(&t, Specs::new(false));
		let values: Vec<_> = at.group_by.iter().map(|g| g.value.as_str()).collect();
		assert_eq!(values, ["NAME", "AT"]);
		assert!(!at.specs.is_enabled());
	}

	#[test]
	fn aggregates_see_only_the_exposed_columns() {
		let omitted = ColumnInfo {
			omit: crate::introspection::model::Omit { read: true, ..Default::default() },
			..column("secret", "int4")
		};
		let t = table(
			vec![
				column("id", "text"),
				column("_id", "uuid"),
				column("_block_range", "int8range"),
				column("score", "int4"),
				omitted,
			],
			&["_id"],
			&[],
		);
		let at = AggregateTable::new(&t, Specs::new(true));
		// The reference aggregates `_id`, `_block_range` and the `@omit` column too, and so lets
		// a client read a value the schema hides: `max { secret }`.
		let fields =
			|id: &str| -> Vec<_> { at.columns_of(spec(id)).map(|c| c.field.as_str()).collect() };
		assert_eq!(fields("distinctCount"), ["id", "score"]);
		assert_eq!(fields("max"), ["score"]);
		assert!(at.column("secret").is_none() && at.column("blockRange").is_none());
	}

	/// A column that omits `order` is not grouped by, and a table that omits it has no `groupBy`
	/// at all; what a column or table omits otherwise changes nothing here.
	#[test]
	fn omitting_order_removes_group_by_values() {
		let mut columns =
			vec![column("id", "text"), column("kind", "text"), column("note", "text")];
		columns[1].omit.order = true;
		columns[2].omit.filter = true;
		let mut t = table(columns, &["id"], &["id"]);
		let at = AggregateTable::new(&t, Specs::new(true));
		assert_eq!(at.group_by.iter().map(|g| g.value.as_str()).collect::<Vec<_>>(), ["NOTE"]);
		t.omit.order = true;
		assert!(AggregateTable::new(&t, Specs::new(true)).group_by.is_empty());
	}

	/// `having_sql` nests a pair of parentheses at every level, as TS does; they do not change
	/// the meaning, so compare with the repeats collapsed.
	fn flat(sql: &str) -> String {
		let mut sql = sql.to_string();
		while sql.contains("((") || sql.contains("))") {
			sql = sql.replace("((", "(").replace("))", ")");
		}
		sql
	}

	fn having(at: &AggregateTable, input: &str) -> (Option<String>, Vec<Value>) {
		let (sql, params) = try_having(at, input);
		(sql.unwrap().map(|sql| flat(&sql)), params)
	}

	fn try_having(
		at: &AggregateTable,
		input: &str,
	) -> (anyhow::Result<Option<String>>, Vec<Value>) {
		let value = GqlValue::from_json(serde_json::from_str(input).unwrap()).unwrap();
		let mut params = vec![json!("existing")];
		(at.having_sql(&value, &mut params, "t"), params)
	}

	#[test]
	fn having_compares_what_ts_compares() {
		let t = table(
			vec![column("n", "int4"), column("created", "timestamptz"), column("name", "text")],
			&[],
			&[],
		);
		let at = AggregateTable::new(&t, Specs::new(true));
		let (sql, params) = having(&at, r#"{"sum": {"n": {"greaterThan": 5}}}"#);
		// `sum` is text in TS, and `having` there compares the text, so a sum of 10 is not above
		// 5. Here the sum is compared as the number it is, and PostgreSQL reads the operand as
		// the sum's type.
		assert_eq!(sql.unwrap(), "(coalesce(sum(t.\"n\"), 0) > $2)");
		assert_eq!(params, [json!("existing"), json!("5")]);

		// `distinctCount` is a number, and the parameter numbering continues the WHERE's.
		let (sql, params) =
			having(&at, r#"{"distinctCount": {"n": {"equalTo": 3, "lessThan": 9}}}"#);
		assert_eq!(
			sql.unwrap(),
			"(count(distinct t.\"n\") = $2) AND (count(distinct t.\"n\") < $3)"
		);
		assert_eq!(params, [json!("existing"), json!("3"), json!("9")]);
	}

	#[test]
	fn having_combines_like_ts() {
		let t = table(vec![column("n", "int4")], &[], &[]);
		let at = AggregateTable::new(&t, Specs::new(true));
		let (sql, params) = having(
			&at,
			r#"{"OR": [{"min": {"n": {"equalTo": 1}}}, {"max": {"n": {"equalTo": 2}}}]}"#,
		);
		assert_eq!(sql.unwrap(), "(min(t.\"n\") = $2) OR (max(t.\"n\") = $3)");
		assert_eq!(params.len(), 3);
		let (sql, _) = having(
			&at,
			r#"{"AND": [{"min": {"n": {"equalTo": 1}}}], "variancePopulation": {"n": {"lessThan": 2.5}}}"#,
		);
		assert_eq!(sql.unwrap(), "(min(t.\"n\") = $2) AND (var_pop(t.\"n\") < $3)");
	}

	/// A condition that cannot be applied is an error. Left out, it lets every group through, and
	/// the client reads the answer as one that was filtered.
	#[test]
	fn having_that_cannot_be_applied_is_an_error() {
		let t = table(vec![column("n", "int4"), column("name", "text")], &[], &[]);
		let at = AggregateTable::new(&t, Specs::new(true));
		// One condition where a list is expected is a list of one, as GraphQL reads it.
		let (single, _) = having(&at, r#"{"AND": {"sum": {"n": {"greaterThan": 5}}}}"#);
		let (listed, _) = having(&at, r#"{"AND": [{"sum": {"n": {"greaterThan": 5}}}]}"#);
		assert_eq!(single, listed);
		assert!(single.is_some());
		let (single, _) = having(&at, r#"{"OR": {"sum": {"n": {"greaterThan": 5}}}}"#);
		assert!(single.is_some());
		for (input, message) in [
			(r#"{"sum": {"n": {"greaterThan": [5]}}}"#, "Expected one value"),
			(r#"{"sum": {"n": {"greaterThan": {"a": 1}}}}"#, "Expected one value"),
			(r#"{"AND": {"sum": {"n": {"equalTo": [1]}}}}"#, "Expected one value"),
			(r#"{"AND": 5}"#, "Expected a list of conditions"),
			(r#"{"sum": 5}"#, "Expected an object"),
			(r#"{"sum": {"n": 5}}"#, "Expected an object"),
			(r#"{"sum": {"n": {"similarTo": 5}}}"#, "Unable to resolve having field 'similarTo'"),
			(r#"{"sum": {"nothing": {"equalTo": 5}}}"#, "Unable to resolve having field 'nothing'"),
			(r#"{"median": {"n": {"equalTo": 5}}}"#, "Unable to resolve having field 'median'"),
		] {
			let error = try_having(&at, input).0.unwrap_err().to_string();
			assert!(error.contains(message), "{input}: {error}");
		}
	}

	/// A sum of 10 is greater than 9 and less than 100. Compared as text it is neither.
	#[tokio::test]
	async fn having_compares_a_sum_as_a_number() {
		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}.hops (id int PRIMARY KEY, kind text NOT NULL, hop int, amount numeric); \
			INSERT INTO {s}.hops VALUES (1, 'a', 4, 9.50), (2, 'a', 6, 0.50), (3, 'b', 2, 100), \
			  (4, 'b', 7, 5), (5, 'c', 9, 19.99);";
		let Some(scratch) = Scratch::create("having", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let kinds = |having: &str| {
			let (scratch, schema) = (&scratch, &schema);
			let query = format!(
				"{{ hops {{ groupedAggregates(groupBy: [KIND], having: {having}) {{ keys }} }} }}"
			);
			async move {
				let answer = scratch.query(schema, &query).await;
				assert!(answer["errors"].is_null(), "{query}: {answer}");
				let groups =
					answer["data"]["hops"]["groupedAggregates"].as_array().unwrap().clone();
				let mut keys: Vec<String> =
					groups.iter().map(|g| g["keys"][0].as_str().unwrap().to_string()).collect();
				keys.sort();
				keys
			}
		};
		// `a` sums to 10 and `b` to 9 and `c` to 9: `10 > 9` is true, and `"10" > "9"` is not.
		assert_eq!(kinds("{ sum: { hop: { greaterThan: 9 } } }").await, ["a"]);
		assert_eq!(kinds("{ sum: { hop: { lessThan: 9 } } }").await, Vec::<String>::new());
		assert_eq!(kinds("{ sum: { hop: { greaterThanOrEqualTo: 9 } } }").await, ["a", "b", "c"]);
		// `9.50 + 0.50` is 10, however it is written.
		assert_eq!(kinds(r#"{ sum: { amount: { equalTo: "10" } } }"#).await, ["a"]);
		assert_eq!(kinds(r#"{ max: { amount: { greaterThan: "20" } } }"#).await, ["b"]);
		assert_eq!(kinds(r#"{ min: { amount: { lessThan: "6" } } }"#).await, ["a", "b"]);
		// A condition in a single object where a list is expected still filters.
		assert_eq!(kinds("{ AND: { sum: { hop: { greaterThan: 9 } } } }").await, ["a"]);
		// An `AND` of nothing lets every group through, an `OR` of nothing none.
		assert_eq!(kinds("{ AND: [] }").await, ["a", "b", "c"]);
		assert_eq!(kinds("{ OR: [] }").await, Vec::<String>::new());
		assert_eq!(
			kinds("{ OR: [{ OR: [] }, { sum: { hop: { equalTo: 9 } } }] }").await,
			["b", "c"]
		);
		scratch.remove().await;
	}

	#[test]
	fn having_that_filters_nothing_has_no_condition() {
		let t = table(vec![column("n", "int4")], &[], &[]);
		let at = AggregateTable::new(&t, Specs::new(true));
		for input in [
			"{}",
			r#"{"AND": []}"#,
			r#"{"AND": [{}]}"#,
			r#"{"sum": {}}"#,
			r#"{"sum": {"n": {}}}"#,
			r#"{"sum": {"n": {"equalTo": null}}}"#,
		] {
			assert_eq!(having(&at, input).0, None, "{input}");
		}
		// In a disjunction, "nothing to filter" is true: the other side cannot narrow it.
		let either = r#"{"OR": [{"min": {"n": {"equalTo": 1}}}, {}]}"#;
		assert_eq!(having(&at, either).0, None);
	}

	/// An `OR` of no conditions is false, as `or: []` is in a filter: no group is let through.
	#[test]
	fn an_empty_or_in_having_is_false() {
		let t = table(vec![column("n", "int4")], &[], &[]);
		let at = AggregateTable::new(&t, Specs::new(true));
		assert_eq!(having(&at, r#"{"OR": []}"#).0.as_deref(), Some("(FALSE)"));
		let nested = r#"{"OR": [{"min": {"n": {"equalTo": 1}}}, {"OR": []}]}"#;
		assert_eq!(having(&at, nested).0.as_deref(), Some(r#"(min(t."n") = $2) OR (FALSE)"#));
		// `AND: []` is true, so it does not narrow a disjunction or anything else.
		assert_eq!(having(&at, r#"{"AND": []}"#).0, None);
		assert_eq!(having(&at, r#"{"OR": [{"AND": []}]}"#).0, None);
	}

	#[test]
	fn having_numbers_are_text_as_javascript_prints_them() {
		let param = |value: GqlValue| having_param(&value).unwrap();
		assert_eq!(param(GqlValue::from(3000000)), Some(json!("3000000")));
		assert_eq!(param(GqlValue::from(1.0)), Some(json!("1")));
		assert_eq!(param(GqlValue::from(0.5)), Some(json!("0.5")));
		assert_eq!(param(GqlValue::Null), None);
	}

	#[test]
	fn having_kinds_follow_the_column_type() {
		assert!(matches!(HavingKind::of(PgKind::Int2), Some(HavingKind::Int)));
		assert!(matches!(HavingKind::of(PgKind::Int8), Some(HavingKind::Bigint)));
		assert!(matches!(HavingKind::of(PgKind::Float4), Some(HavingKind::Float)));
		assert!(matches!(HavingKind::of(PgKind::Numeric), Some(HavingKind::Bigfloat)));
		assert!(matches!(HavingKind::of(PgKind::Date), Some(HavingKind::Datetime)));
		assert!(HavingKind::of(PgKind::Oid).is_none());
		assert!(HavingKind::of(PgKind::Other).is_none());
	}
}
