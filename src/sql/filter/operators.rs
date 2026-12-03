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

//! The operators of the `filter` argument, as data.
//!
//! This is a port of `postgraphile-plugin-connection-filter`'s
//! `PgConnectionArgFilterOperatorsPlugin` and of the aggregate specs that
//! `@graphile/pg-aggregates` filters by. It is the one definition both sides read:
//! the schema registers a filter input field per [`Operator`] of a column's
//! [`ColumnFilter`], and the SQL builder compiles the same entries, so the schema
//! cannot offer an operator the builder does not know, or the reverse.

use serde_json::Value;

use crate::introspection::{
	model::{ColumnInfo, EnumInfo, TableInfo},
	types::{RANGE_TYPES, column_shape},
};

/// How an operator's operand relates to the type of the column it filters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operand {
	/// One value of the column's type: `equalTo: Int`.
	Value,
	/// A list of values of the column's type: `in: [Int!]`.
	Values,
	/// A boolean: `isNull: Boolean`.
	Flag,
	/// One text key: `containsKey: String`.
	Key,
	/// A list of text keys: `containsAllKeys: [String!]`.
	Keys,
	/// A whole array of the column's element type: `contains: [Int]`.
	Array,
	/// One element of an array column: `anyEqualTo: Int`.
	Element,
	/// One value of a range column's element type: `containsElement: Int`.
	Member,
}

/// The SQL an operator compiles to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sql {
	/// `{column} {operator} {operand}`.
	Infix(&'static str),
	/// `{column} = ANY ({list})`, or `<> ALL`, over one array parameter.
	In { negated: bool },
	/// `{column} IS NULL`, or `IS NOT NULL` for `false`.
	IsNull,
	/// `{operand} {operator} ANY ({column})`. The operator reads from the operand's side:
	/// "any element less than the operand" is `{operand} > ANY ({column})`.
	Any(&'static str),
}

/// How the operand is rewritten before it is bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Input {
	Raw,
	/// `%{operand}%` with `%` and `_` escaped, so the operand is matched literally.
	Contains,
	/// `{operand}%`, escaped.
	StartsWith,
	/// `%{operand}`, escaped.
	EndsWith,
}

/// How an operator treats the case of text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Case {
	/// Case-sensitive. A `citext` column is cast to `text` so it compares that way.
	Exact,
	/// Both sides go through `lower()`. A `citext` column is already case-insensitive.
	Lower,
	/// The SQL operator ignores case itself (`ILIKE`), so the column is used as it is.
	Native,
}

/// One operator of a filter input type.
#[derive(Clone, Copy, Debug)]
pub struct Operator {
	pub name: &'static str,
	pub operand: Operand,
	pub sql: Sql,
	pub input: Input,
	pub case: Case,
}

const fn op(name: &'static str, operand: Operand, sql: Sql) -> Operator {
	Operator { name, operand, sql, input: Input::Raw, case: Case::Exact }
}

const fn compare(name: &'static str, operator: &'static str) -> Operator {
	op(name, Operand::Value, Sql::Infix(operator))
}

const fn compare_array(name: &'static str, operator: &'static str) -> Operator {
	op(name, Operand::Array, Sql::Infix(operator))
}

const fn element(name: &'static str, operator: &'static str) -> Operator {
	op(name, Operand::Element, Sql::Any(operator))
}

const fn pattern(name: &'static str, operator: &'static str, input: Input, case: Case) -> Operator {
	Operator { name, operand: Operand::Value, sql: Sql::Infix(operator), input, case }
}

const fn lowered(name: &'static str, operand: Operand, sql: Sql) -> Operator {
	Operator { name, operand, sql, input: Input::Raw, case: Case::Lower }
}

const STANDARD: [Operator; 7] = [
	op("isNull", Operand::Flag, Sql::IsNull),
	compare("equalTo", "="),
	compare("notEqualTo", "<>"),
	compare("distinctFrom", "IS DISTINCT FROM"),
	compare("notDistinctFrom", "IS NOT DISTINCT FROM"),
	op("in", Operand::Values, Sql::In { negated: false }),
	op("notIn", Operand::Values, Sql::In { negated: true }),
];

const SORT: [Operator; 4] = [
	compare("lessThan", "<"),
	compare("lessThanOrEqualTo", "<="),
	compare("greaterThan", ">"),
	compare("greaterThanOrEqualTo", ">="),
];

const PATTERN: [Operator; 16] = [
	pattern("includes", "LIKE", Input::Contains, Case::Exact),
	pattern("notIncludes", "NOT LIKE", Input::Contains, Case::Exact),
	pattern("includesInsensitive", "ILIKE", Input::Contains, Case::Native),
	pattern("notIncludesInsensitive", "NOT ILIKE", Input::Contains, Case::Native),
	pattern("startsWith", "LIKE", Input::StartsWith, Case::Exact),
	pattern("notStartsWith", "NOT LIKE", Input::StartsWith, Case::Exact),
	pattern("startsWithInsensitive", "ILIKE", Input::StartsWith, Case::Native),
	pattern("notStartsWithInsensitive", "NOT ILIKE", Input::StartsWith, Case::Native),
	pattern("endsWith", "LIKE", Input::EndsWith, Case::Exact),
	pattern("notEndsWith", "NOT LIKE", Input::EndsWith, Case::Exact),
	pattern("endsWithInsensitive", "ILIKE", Input::EndsWith, Case::Native),
	pattern("notEndsWithInsensitive", "NOT ILIKE", Input::EndsWith, Case::Native),
	pattern("like", "LIKE", Input::Raw, Case::Exact),
	pattern("notLike", "NOT LIKE", Input::Raw, Case::Exact),
	pattern("likeInsensitive", "ILIKE", Input::Raw, Case::Native),
	pattern("notLikeInsensitive", "NOT ILIKE", Input::Raw, Case::Native),
];

/// The standard and sort operators again, comparing through `lower()`.
const INSENSITIVE: [Operator; 10] = [
	lowered("equalToInsensitive", Operand::Value, Sql::Infix("=")),
	lowered("notEqualToInsensitive", Operand::Value, Sql::Infix("<>")),
	lowered("distinctFromInsensitive", Operand::Value, Sql::Infix("IS DISTINCT FROM")),
	lowered("notDistinctFromInsensitive", Operand::Value, Sql::Infix("IS NOT DISTINCT FROM")),
	lowered("inInsensitive", Operand::Values, Sql::In { negated: false }),
	lowered("notInInsensitive", Operand::Values, Sql::In { negated: true }),
	lowered("lessThanInsensitive", Operand::Value, Sql::Infix("<")),
	lowered("lessThanOrEqualToInsensitive", Operand::Value, Sql::Infix("<=")),
	lowered("greaterThanInsensitive", Operand::Value, Sql::Infix(">")),
	lowered("greaterThanOrEqualToInsensitive", Operand::Value, Sql::Infix(">=")),
];

const JSONB: [Operator; 5] = [
	compare("contains", "@>"),
	op("containsKey", Operand::Key, Sql::Infix("?")),
	op("containsAllKeys", Operand::Keys, Sql::Infix("?&")),
	op("containsAnyKeys", Operand::Keys, Sql::Infix("?|")),
	compare("containedBy", "<@"),
];

const INET: [Operator; 5] = [
	compare("contains", ">>"),
	compare("containsOrEqualTo", ">>="),
	compare("containedBy", "<<"),
	compare("containedByOrEqualTo", "<<="),
	compare("containsOrContainedBy", "&&"),
];

const RANGE: [Operator; 9] = [
	compare("contains", "@>"),
	op("containsElement", Operand::Member, Sql::Infix("@>")),
	compare("containedBy", "<@"),
	compare("overlaps", "&&"),
	compare("strictlyLeftOf", "<<"),
	compare("strictlyRightOf", ">>"),
	compare("notExtendsRightOf", "&<"),
	compare("notExtendsLeftOf", "&>"),
	compare("adjacentTo", "-|-"),
];

/// The operators of a `{Scalar}ListFilter`, for array columns.
const ARRAY: [Operator; 18] = [
	op("isNull", Operand::Flag, Sql::IsNull),
	compare_array("equalTo", "="),
	compare_array("notEqualTo", "<>"),
	compare_array("distinctFrom", "IS DISTINCT FROM"),
	compare_array("notDistinctFrom", "IS NOT DISTINCT FROM"),
	compare_array("lessThan", "<"),
	compare_array("lessThanOrEqualTo", "<="),
	compare_array("greaterThan", ">"),
	compare_array("greaterThanOrEqualTo", ">="),
	compare_array("contains", "@>"),
	compare_array("containedBy", "<@"),
	compare_array("overlaps", "&&"),
	element("anyEqualTo", "="),
	element("anyNotEqualTo", "<>"),
	element("anyLessThan", ">"),
	element("anyLessThanOrEqualTo", ">="),
	element("anyGreaterThan", "<"),
	element("anyGreaterThanOrEqualTo", "<="),
];

type Groups = &'static [&'static [Operator]];

const COMPARABLE: Groups = &[&STANDARD, &SORT];
const STRING: Groups = &[&STANDARD, &SORT, &PATTERN, &INSENSITIVE];
const JSON: Groups = &[&STANDARD, &SORT, &JSONB];
const INTERNET_ADDRESS: Groups = &[&STANDARD, &SORT, &INET];
const RANGES: Groups = &[&STANDARD, &SORT, &RANGE];
const LIST: Groups = &[&ARRAY];
/// A `point` has no operators of its own; only an array of points can be filtered.
const NONE: Groups = &[];

/// The kinds of column that can be filtered, which decide the operators on offer and how
/// an operand is typed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Family {
	Boolean,
	Int,
	BigInt,
	Float,
	BigFloat,
	String,
	Date,
	Datetime,
	Time,
	Uuid,
	BitString,
	InternetAddress,
	Interval,
	Json,
	/// A `point`. It has no operators, but an array of points is filtered like any array.
	Point,
	/// A range, named by its subtype's GraphQL type: `Range("Int")` is `IntRange`.
	Range(&'static str),
	Enum,
}

impl Family {
	/// Every family with a fixed GraphQL type that is not a range, i.e. all but
	/// [`Family::Enum`] and [`Family::Range`].
	pub const SCALARS: [Family; 15] = [
		Family::Boolean,
		Family::Int,
		Family::BigInt,
		Family::Float,
		Family::BigFloat,
		Family::String,
		Family::Date,
		Family::Datetime,
		Family::Time,
		Family::Uuid,
		Family::BitString,
		Family::InternetAddress,
		Family::Interval,
		Family::Json,
		Family::Point,
	];

	/// The family of a column of PostgreSQL type `udt`, or `None` when PostGraphile offers
	/// no filter on it.
	///
	/// This is the rule of `connectionFilterOperatorsType`: JSON (`json`, as opposed to
	/// `jsonb`) has no operators, and a type PostGraphile only passes through as a string
	/// (`bytea`, `cidr`, `macaddr`, `tsvector`, …) is not a real string, so it is skipped.
	/// The numeric types follow PostGraphile's own mapping; `oid` is a number it cannot fit
	/// in an `Int`, hence `BigFloat`.
	pub fn of_udt(udt: &str) -> Option<Family> {
		Some(match udt {
			"bool" => Family::Boolean,
			"int2" | "int4" => Family::Int,
			"int8" => Family::BigInt,
			"float4" | "float8" | "money" => Family::Float,
			"numeric" | "oid" => Family::BigFloat,
			"text" | "varchar" | "bpchar" | "char" | "name" | "citext" => Family::String,
			"uuid" => Family::Uuid,
			"date" => Family::Date,
			"timestamp" | "timestamptz" => Family::Datetime,
			"time" | "timetz" => Family::Time,
			"interval" => Family::Interval,
			"jsonb" => Family::Json,
			"inet" => Family::InternetAddress,
			"bit" | "varbit" => Family::BitString,
			"point" => Family::Point,
			range => {
				let (_, subtype, _) = RANGE_TYPES.iter().find(|(name, ..)| *name == range)?;
				Family::Range(subtype)
			},
		})
	}

	/// The GraphQL type of a value of this family. Empty for [`Family::Enum`], whose type
	/// is the enum itself.
	pub fn type_name(self) -> String {
		match self {
			Family::Boolean => "Boolean".to_string(),
			Family::Int => "Int".to_string(),
			Family::BigInt => "BigInt".to_string(),
			Family::Float => "Float".to_string(),
			Family::BigFloat => "BigFloat".to_string(),
			Family::String => "String".to_string(),
			Family::Date => "Date".to_string(),
			Family::Datetime => "Datetime".to_string(),
			Family::Time => "Time".to_string(),
			Family::Uuid => "UUID".to_string(),
			Family::BitString => "BitString".to_string(),
			Family::InternetAddress => "InternetAddress".to_string(),
			Family::Interval => "Interval".to_string(),
			Family::Json => "JSON".to_string(),
			Family::Point => "Point".to_string(),
			Family::Range(subtype) => format!("{subtype}Range"),
			Family::Enum => String::new(),
		}
	}

	/// The GraphQL type an operand of this family is written as. Intervals, points and
	/// ranges, which the API returns as objects, are written as `…Input` objects; every
	/// other value as its own type.
	pub fn operand_type(self) -> String {
		match self {
			Family::Interval | Family::Point | Family::Range(_) => {
				format!("{}Input", self.type_name())
			},
			other => other.type_name(),
		}
	}

	fn groups(self) -> Groups {
		match self {
			Family::String => STRING,
			Family::Json => JSON,
			Family::InternetAddress => INTERNET_ADDRESS,
			Family::Range(_) => RANGES,
			Family::Point => NONE,
			_ => COMPARABLE,
		}
	}

	/// Turn an operand into the text of an SQL parameter of this family.
	///
	/// PostgreSQL infers each parameter's type from the column it is compared with and
	/// parses the text, as it does for any value PostGraphile binds. Only some families need
	/// conversion first: a JSON operand is sent as JSON text, and an interval, a point and
	/// a range, which the API takes as objects, as the text PostgreSQL reads them from
	/// (`"6 seconds 5 minutes …"`, `(1,2)`, `[1,5)`). Anything else is bound as it was
	/// written.
	pub fn bind(self, value: &Value) -> anyhow::Result<Value> {
		Ok(match self {
			Family::Json => Value::String(value.to_string()),
			Family::Interval => Value::String(interval_text(value)?),
			Family::Point => Value::String(point_text(value)?),
			Family::Range(_) => Value::String(range_text(value)?),
			_ => value.clone(),
		})
	}

	/// The text of one array element, or `None` for SQL `NULL`.
	pub fn element_text(self, value: &Value) -> anyhow::Result<Option<String>> {
		if value.is_null() {
			return Ok(None);
		}
		Ok(Some(match self.bind(value)? {
			Value::String(text) => text,
			other => other.to_string(),
		}))
	}
}

/// How a column takes part in the `filter` argument.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnFilter {
	pub family: Family,
	/// The GraphQL type of the column's value, or of its elements for an array.
	pub type_name: String,
	/// The column is an array, filtered with a `{Scalar}ListFilter`.
	pub list: bool,
	/// The column is `citext`: case-sensitive operators compare it as `text`.
	pub citext: bool,
	/// The PostgreSQL type of the column, or of its elements for an array.
	pub udt: String,
}

impl ColumnFilter {
	/// How `col` is filtered, or `None` when it has no filter. `enums` resolves the element
	/// type of an array of enums.
	pub fn of(col: &ColumnInfo, enums: &[EnumInfo]) -> Option<Self> {
		if let Some(name) = &col.enum_display_name {
			return Some(Self::enumeration(name, false, &col.udt_name));
		}
		let (udt, list) = column_shape(&col.pg_type, &col.udt_name);
		if list {
			if let Some(element) = enums.iter().find(|e| e.pg_type_name == udt) {
				return Some(Self::enumeration(&element.display_name, true, udt));
			}
		}
		let family = Family::of_udt(udt)?;
		let filter = Self {
			family,
			type_name: family.type_name(),
			list,
			citext: udt == "citext",
			udt: udt.to_string(),
		};
		// A `point` has no operators of its own; only an array of points has a filter.
		(list || filter.operators().next().is_some()).then_some(filter)
	}

	/// A plain, non-array column of `family`.
	pub fn scalar(family: Family) -> Self {
		Self {
			family,
			type_name: family.type_name(),
			list: false,
			citext: false,
			udt: String::new(),
		}
	}

	/// A column, or an array, of the enum `name`.
	pub fn enumeration(name: &str, list: bool, udt: &str) -> Self {
		Self {
			family: Family::Enum,
			type_name: name.to_string(),
			list,
			citext: false,
			udt: udt.to_string(),
		}
	}

	/// The name of the filter input type, e.g. `IntFilter` or `IntListFilter`.
	pub fn filter_type(&self) -> String {
		let kind = if self.list { "ListFilter" } else { "Filter" };
		format!("{}{kind}", self.type_name)
	}

	/// The GraphQL type an operand is written as: the column's type, or its `…Input`.
	pub fn operand_type(&self) -> String {
		match self.family {
			Family::Enum => self.type_name.clone(),
			family => family.operand_type(),
		}
	}

	/// For a range, the GraphQL type of its elements: what `containsElement` takes.
	pub fn member_type(&self) -> Option<&'static str> {
		match self.family {
			Family::Range(subtype) => Some(subtype),
			_ => None,
		}
	}

	/// For a range, the PostgreSQL type of its elements, which `containsElement` casts its
	/// operand to.
	pub fn member_sql(&self) -> Option<&'static str> {
		RANGE_TYPES
			.iter()
			.find(|(range, ..)| *range == self.udt)
			.map(|(.., element)| *element)
	}

	/// The operators of the column's filter type, in the order the schema lists them.
	pub fn operators(&self) -> impl Iterator<Item = &'static Operator> {
		let groups = if self.list { LIST } else { self.family.groups() };
		groups.iter().flat_map(|group| group.iter())
	}

	pub fn operator(&self, name: &str) -> Option<&'static Operator> {
		self.operators().find(|operator| operator.name == name)
	}
}

/// A single value where a list is expected is a one-element list: GraphQL input
/// coercion, which the dynamic schema leaves to the resolver.
pub fn as_list(value: &Value) -> &[Value] {
	match value {
		Value::Array(items) => items,
		single => std::slice::from_ref(single),
	}
}

/// Escape `\`, `%` and `_` so `LIKE` matches them literally. `escapeLikeWildcards` leaves the
/// backslash alone, though it is the escape character: `\%` there is a literal percent sign and
/// not a backslash and a wildcard, and a pattern that ends in one is a database error.
pub fn escape_like_wildcards(input: &str) -> String {
	input.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_")
}

/// The parts of an `IntervalInput`, from the smallest.
const INTERVAL_UNITS: [&str; 6] = ["seconds", "minutes", "hours", "days", "months", "years"];

/// The text of an `IntervalInput`: its non-zero parts, `"6 seconds 5 minutes 4 hours …"`,
/// or `"0 seconds"` when there are none.
///
/// The schema has checked the shape of the input, unless it holds a variable the request left out,
/// which it leaves unchecked: what is not an interval is an error here, where it would be read as
/// a part that is zero (`{hour: 5}` is not `0 seconds`).
fn interval_text(value: &Value) -> anyhow::Result<String> {
	let invalid = || anyhow::anyhow!("Expected value of type \"IntervalInput\", found {value}.");
	let object = value.as_object().ok_or_else(invalid)?;
	if object.keys().any(|key| !INTERVAL_UNITS.contains(&key.as_str())) {
		return Err(invalid());
	}
	let mut parts = Vec::new();
	for unit in INTERVAL_UNITS {
		match object.get(unit) {
			// A part that is `null` is not given.
			None | Some(Value::Null) => {},
			Some(Value::Number(n)) => {
				let f = n.as_f64().ok_or_else(invalid)?;
				// Every part but the seconds is an `Int`.
				if unit != "seconds" && (f.fract() != 0.0 || f.abs() > f64::from(i32::MAX)) {
					return Err(invalid());
				}
				if f != 0.0 {
					// `6.0` is written `6`, as it is in JavaScript.
					let text = if f.fract() == 0.0 && f.abs() < 1e15 {
						format!("{}", f as i64)
					} else {
						n.to_string()
					};
					parts.push(format!("{text} {unit}"));
				}
			},
			Some(_) => return Err(invalid()),
		}
	}
	Ok(if parts.is_empty() { "0 seconds".to_string() } else { parts.join(" ") })
}

/// The text of a `PointInput`: `(x,y)`.
fn point_text(value: &Value) -> anyhow::Result<String> {
	let invalid = || anyhow::anyhow!("Expected value of type \"PointInput\", found {value}.");
	let object = value.as_object().ok_or_else(invalid)?;
	if object.keys().any(|key| !matches!(key.as_str(), "x" | "y")) {
		return Err(invalid());
	}
	let coordinate = |axis: &str| {
		object
			.get(axis)
			.filter(|v| v.is_number())
			.map(Value::to_string)
			.ok_or_else(invalid)
	};
	Ok(format!("({},{})", coordinate("x")?, coordinate("y")?))
}

/// The text of a range input, `{start: {value, inclusive}, end: {value, inclusive}}`:
/// `[1,5)`. A bound that is absent or `null` is unbounded, and a bound that is present and
/// not inclusive is open, as `gql2pg` builds a range.
///
/// Both fields of a bound are required, and nothing else is a field of a bound or of a range. The
/// schema checks that, unless the input holds a variable the request left out: what is not a
/// range is then an error, and not a range with the part that was not understood left out.
fn range_text(value: &Value) -> anyhow::Result<String> {
	let invalid = || anyhow::anyhow!("Expected a range input object, found {value}.");
	let object = value.as_object().ok_or_else(invalid)?;
	if object.keys().any(|key| !matches!(key.as_str(), "start" | "end")) {
		return Err(invalid());
	}
	let bound = |key: &str, closed: char, open: char| -> anyhow::Result<(String, char)> {
		let Some(bound) = object.get(key).filter(|b| !b.is_null()) else {
			return Ok((String::new(), closed));
		};
		let invalid_bound =
			|| anyhow::anyhow!("Expected value of type \"{key}\" bound, found {bound}.");
		let fields = bound.as_object().ok_or_else(invalid_bound)?;
		if fields.keys().any(|field| !matches!(field.as_str(), "value" | "inclusive")) {
			return Err(invalid_bound());
		}
		let text = match fields.get("value") {
			Some(Value::String(text)) => text.clone(),
			Some(number @ Value::Number(_)) => number.to_string(),
			_ => return Err(invalid_bound()),
		};
		let inclusive =
			fields.get("inclusive").and_then(Value::as_bool).ok_or_else(invalid_bound)?;
		let quoted = format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""));
		Ok((quoted, if inclusive { closed } else { open }))
	};
	let (lower, lower_edge) = bound("start", '[', '(')?;
	let (upper, upper_edge) = bound("end", ']', ')')?;
	Ok(format!("{lower_edge}{lower},{upper}{upper_edge}"))
}

// ── Relation-aggregate filters ───────────────────────────────────────────────

/// How an aggregate's type follows from its column's type
/// (`pgTypeAndModifierModifier` in `PgAggregateSpecsPlugin`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AggregateType {
	/// A count: always `BigInt`.
	Count,
	/// A sum widens: small integers add up to `BigInt`, `BigInt` to `BigFloat`.
	Sum,
	/// The column's own type.
	Column,
	/// An average: floating point stays `Float`, everything else is `BigFloat`.
	Average,
	/// A deviation or variance: the same rule as an average.
	Statistic,
}

/// One aggregate that `aggregates: { … }` of a to-many relation filter can compare.
#[derive(Clone, Copy, Debug)]
pub struct AggregateSpec {
	/// The field of `{Entity}AggregatesFilter`, and the suffix of its type name.
	pub field: &'static str,
	pub type_suffix: &'static str,
	/// The SQL aggregate, with `{}` for the column.
	wrap: &'static str,
	/// Counts apply to every column; the rest only to numbers.
	numbers_only: bool,
	result: AggregateType,
}

/// The aggregates in the order `@graphile/pg-aggregates` lists them. `PgAggregateSpecsPlugin` casts
/// `sum`, `min`, `max` and `average` to text, so that a client gets every digit, and compares that
/// text, so that a sum of 10 is not above 9. They are compared here as the numbers they are.
pub const AGGREGATES: [AggregateSpec; 9] = [
	AggregateSpec {
		field: "sum",
		type_suffix: "Sum",
		wrap: "coalesce(sum({}), 0)",
		numbers_only: true,
		result: AggregateType::Sum,
	},
	AggregateSpec {
		field: "distinctCount",
		type_suffix: "DistinctCount",
		wrap: "count(distinct {})",
		numbers_only: false,
		result: AggregateType::Count,
	},
	AggregateSpec {
		field: "min",
		type_suffix: "Min",
		wrap: "min({})",
		numbers_only: true,
		result: AggregateType::Column,
	},
	AggregateSpec {
		field: "max",
		type_suffix: "Max",
		wrap: "max({})",
		numbers_only: true,
		result: AggregateType::Column,
	},
	AggregateSpec {
		field: "average",
		type_suffix: "Average",
		wrap: "avg({})",
		numbers_only: true,
		result: AggregateType::Average,
	},
	AggregateSpec {
		field: "stddevSample",
		type_suffix: "StddevSample",
		wrap: "stddev_samp({})",
		numbers_only: true,
		result: AggregateType::Statistic,
	},
	AggregateSpec {
		field: "stddevPopulation",
		type_suffix: "StddevPopulation",
		wrap: "stddev_pop({})",
		numbers_only: true,
		result: AggregateType::Statistic,
	},
	AggregateSpec {
		field: "varianceSample",
		type_suffix: "VarianceSample",
		wrap: "var_samp({})",
		numbers_only: true,
		result: AggregateType::Statistic,
	},
	AggregateSpec {
		field: "variancePopulation",
		type_suffix: "VariancePopulation",
		wrap: "var_pop({})",
		numbers_only: true,
		result: AggregateType::Statistic,
	},
];

/// PostgreSQL's numeric category: the types the numeric aggregates apply to.
fn is_number(udt: &str) -> bool {
	matches!(udt, "int2" | "int4" | "int8" | "float4" | "float8" | "numeric" | "money" | "oid")
}

impl AggregateSpec {
	/// The SQL of the aggregate over `column`.
	pub fn sql(&self, column: &str) -> String {
		self.wrap.replace("{}", column)
	}

	/// The family of the aggregate's value over `col`, or `None` when the aggregate does not
	/// apply to the column.
	pub fn family(&self, col: &ColumnInfo) -> Option<Family> {
		let udt = col.udt_name.as_str();
		if self.numbers_only && !is_number(udt) {
			return None;
		}
		let floating = matches!(udt, "float4" | "float8");
		Some(match self.result {
			AggregateType::Count => Family::BigInt,
			AggregateType::Sum => match udt {
				"int2" | "int4" => Family::BigInt,
				"float4" | "float8" | "money" => Family::Float,
				_ => Family::BigFloat,
			},
			AggregateType::Column => Family::of_udt(udt)?,
			AggregateType::Average | AggregateType::Statistic =>
				if floating {
					Family::Float
				} else {
					Family::BigFloat
				},
		})
	}

	/// The columns of `table` the aggregate applies to, by the name of their field, with
	/// the family of the aggregate over each. PostGraphile takes every attribute of the table
	/// here, hidden ones included; a column the schema hides is not offered, or its value could
	/// be read digit by digit through a comparison.
	pub fn columns<'a>(&self, table: &'a TableInfo) -> Vec<(String, &'a ColumnInfo, Family)> {
		table
			.columns
			.iter()
			.filter_map(|col| {
				let family = self.family(col)?;
				Some((crate::schema::inflector::column_field_name(&col.name), col, family))
			})
			.collect()
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn column(udt: &str) -> ColumnInfo {
		ColumnInfo {
			name: "c".to_string(),
			pg_type: if udt.starts_with('_') { "ARRAY" } else { "" }.to_string(),
			udt_name: udt.to_string(),
			is_nullable: true,
			ordinal_position: 1,
			..Default::default()
		}
	}

	fn names(filter: &ColumnFilter) -> Vec<&'static str> {
		filter.operators().map(|operator| operator.name).collect()
	}

	#[test]
	fn the_columns_postgraphile_filters() {
		let family = |udt| ColumnFilter::of(&column(udt), &[]).map(|f| (f.family, f.list));
		assert_eq!(family("int4"), Some((Family::Int, false)));
		assert_eq!(family("oid"), Some((Family::BigFloat, false)));
		assert_eq!(family("citext"), Some((Family::String, false)));
		assert_eq!(family("_int8"), Some((Family::BigInt, true)));
		assert_eq!(family("_jsonb"), Some((Family::Json, true)));
		// `json` has no operators; the rest are strings PostGraphile only passes through.
		for udt in ["json", "bytea", "cidr", "macaddr", "point", "box", "tsvector", "_json"] {
			assert_eq!(family(udt), None, "{udt}");
		}
	}

	#[test]
	fn enum_columns_take_the_comparison_operators() {
		let mut col = column("status");
		col.enum_display_name = Some("Status".to_string());
		let filter = ColumnFilter::of(&col, &[]).unwrap();
		assert_eq!(filter.filter_type(), "StatusFilter");
		assert_eq!(names(&filter).len(), 11);
		assert!(names(&filter).contains(&"lessThan") && names(&filter).contains(&"in"));
	}

	#[test]
	fn operators_of_each_family_in_postgraphiles_order() {
		let of = |family| names(&ColumnFilter::scalar(family));
		let comparable = [
			"isNull",
			"equalTo",
			"notEqualTo",
			"distinctFrom",
			"notDistinctFrom",
			"in",
			"notIn",
			"lessThan",
			"lessThanOrEqualTo",
			"greaterThan",
			"greaterThanOrEqualTo",
		];
		for family in [
			Family::Boolean,
			Family::Int,
			Family::BigInt,
			Family::Float,
			Family::BigFloat,
			Family::Date,
			Family::Datetime,
			Family::Time,
			Family::Uuid,
			Family::BitString,
			Family::Interval,
			Family::Enum,
		] {
			assert_eq!(of(family), comparable, "{family:?}");
		}
		assert_eq!(
			&of(Family::Json)[11..],
			["contains", "containsKey", "containsAllKeys", "containsAnyKeys", "containedBy"]
		);
		assert_eq!(
			&of(Family::InternetAddress)[11..],
			[
				"contains",
				"containsOrEqualTo",
				"containedBy",
				"containedByOrEqualTo",
				"containsOrContainedBy"
			]
		);
		let string = of(Family::String);
		assert_eq!(string.len(), 11 + 16 + 10);
		assert_eq!(
			&string[27..30],
			["equalToInsensitive", "notEqualToInsensitive", "distinctFromInsensitive"]
		);
		let mut unique = string.clone();
		unique.sort();
		unique.dedup();
		assert_eq!(unique.len(), string.len(), "an operator is listed twice");
	}

	#[test]
	fn array_columns_take_the_list_operators() {
		let filter = ColumnFilter::of(&column("_text"), &[]).unwrap();
		assert_eq!(filter.filter_type(), "StringListFilter");
		assert_eq!(names(&filter).len(), 18);
		assert!(filter.operator("anyLessThan").is_some() && filter.operator("in").is_none());
	}

	#[test]
	fn ranges_points_and_arrays_of_enums_have_filters() {
		let family = |udt| ColumnFilter::of(&column(udt), &[]).map(|f| (f.family, f.list));
		assert_eq!(family("int4range"), Some((Family::Range("Int"), false)));
		assert_eq!(family("tstzrange"), Some((Family::Range("Datetime"), false)));
		assert_eq!(family("_int4range"), Some((Family::Range("Int"), true)));
		// A `point` has no operators, but an array of points is filtered like any array.
		assert_eq!(family("point"), None);
		assert_eq!(family("_point"), Some((Family::Point, true)));

		let enums = [EnumInfo {
			pg_type_name: "7e6d5c4b3a".to_string(),
			display_name: "CaseState".to_string(),
			values: vec![],
		}];
		let array = ColumnFilter::of(&column("_7e6d5c4b3a"), &enums).unwrap();
		assert_eq!(
			(array.filter_type(), array.operand_type()),
			("CaseStateListFilter".into(), "CaseState".into())
		);
		assert!(ColumnFilter::of(&column("_7e6d5c4b3a"), &[]).is_none());

		let range = ColumnFilter::of(&column("int4range"), &[]).unwrap();
		assert_eq!(
			(range.filter_type(), range.operand_type()),
			("IntRangeFilter".into(), "IntRangeInput".into())
		);
		assert_eq!((range.member_type(), range.member_sql()), (Some("Int"), Some("int4")));
		assert_eq!(names(&range).len(), 11 + 9);
		let timestamps = ColumnFilter::of(&column("tsrange"), &[]).unwrap();
		assert_eq!(timestamps.member_sql(), Some("timestamp"));
	}

	#[test]
	fn a_range_is_bound_as_the_text_postgres_reads() {
		let range = |value: serde_json::Value| Family::Range("Int").bind(&value).unwrap();
		let both = serde_json::json!({ "start": { "value": 1, "inclusive": true }, "end": { "value": 5, "inclusive": false } });
		assert_eq!(range(both), serde_json::json!(r#"["1","5")"#));
		// An absent or `null` bound is unbounded; a present one that is not inclusive is open.
		assert_eq!(
			range(serde_json::json!({ "start": { "value": 1, "inclusive": false } })),
			serde_json::json!(r#"("1",]"#)
		);
		assert_eq!(
			range(serde_json::json!({ "start": null, "end": null })),
			serde_json::json!("[,]")
		);
		let timestamp =
			serde_json::json!({ "end": { "value": "2024-01-01T00:00:00", "inclusive": true } });
		assert_eq!(range(timestamp), serde_json::json!(r#"[,"2024-01-01T00:00:00"]"#));
		assert!(Family::Range("Int").bind(&serde_json::json!(5)).is_err());
	}

	/// The schema leaves an input that refers to an omitted variable unchecked, so what is not an
	/// interval, a range or a point is refused here. It was read as the parts it understood:
	/// `{hour: 5}` was `0 seconds`, and a bound that said nothing of `inclusive` was open.
	#[test]
	fn an_input_that_is_not_understood_is_an_error() {
		use serde_json::json;
		let message =
			|family: Family, value: serde_json::Value| family.bind(&value).unwrap_err().to_string();
		for value in [
			json!({ "hour": 5 }),
			json!({ "hours": 5, "extra": 1 }),
			json!({ "hours": "5" }),
			json!({ "hours": true }),
			json!({ "minutes": 2.5 }),
			json!({ "days": [1] }),
			json!([1]),
			json!("5 hours"),
		] {
			let error = message(Family::Interval, value.clone());
			assert!(error.contains("IntervalInput"), "{value}: {error}");
		}
		// What is allowed: a `null` part is not given, and the seconds are a `Float`.
		assert_eq!(
			Family::Interval.bind(&json!({ "hours": null, "seconds": 0.5 })).unwrap(),
			json!("0.5 seconds")
		);

		let range = Family::Range("Int");
		for value in [
			json!({ "begin": { "value": 1, "inclusive": true } }),
			json!({ "start": 1 }),
			json!({ "start": { "value": 1 } }),
			json!({ "start": { "value": 1, "inclusive": "yes" } }),
			json!({ "start": { "value": 1, "inclusive": true, "extra": 0 } }),
			json!({ "start": { "inclusive": true } }),
			json!({ "start": { "value": null, "inclusive": true } }),
			json!({ "start": { "value": [1], "inclusive": true } }),
			json!({ "end": { "value": true, "inclusive": true } }),
		] {
			assert!(range.bind(&value).is_err(), "{value}");
		}

		let point = |value: serde_json::Value| Family::Point.bind(&value);
		assert!(point(json!({ "x": 1, "y": 2 })).is_ok());
		assert!(point(json!({ "x": 1, "y": 2, "z": 3 })).is_err());
		assert!(point(json!({ "x": "1", "y": 2 })).is_err());
	}

	#[test]
	fn a_point_is_bound_as_text() {
		assert_eq!(
			Family::Point.bind(&serde_json::json!({ "x": 1, "y": 3.5 })).unwrap(),
			serde_json::json!("(1,3.5)")
		);
		assert!(Family::Point.bind(&serde_json::json!({ "x": 1 })).is_err());
	}

	#[test]
	fn like_wildcards_are_escaped() {
		assert_eq!(escape_like_wildcards("100%_x"), "100\\%\\_x");
		// The escape character is escaped first, so it is not read as the escape of what follows.
		assert_eq!(escape_like_wildcards("a\\b"), "a\\\\b");
		assert_eq!(escape_like_wildcards("a\\%"), "a\\\\\\%");
		assert_eq!(escape_like_wildcards("a\\"), "a\\\\");
	}

	#[test]
	fn a_single_value_is_a_list_of_one() {
		let single = serde_json::json!("Bob");
		assert_eq!(as_list(&single), [single.clone()]);
		let list = serde_json::json!(["a", "b"]);
		assert_eq!(as_list(&list).len(), 2);
	}

	#[test]
	fn operands_are_bound_as_the_column_types_them() {
		let json = serde_json::json!({ "a": [1, "x"] });
		assert_eq!(Family::Json.bind(&json).unwrap(), serde_json::json!(r#"{"a":[1,"x"]}"#));
		assert_eq!(
			Family::Json.bind(&serde_json::json!("s")).unwrap(),
			serde_json::json!(r#""s""#)
		);
		assert_eq!(Family::Json.bind(&serde_json::json!(true)).unwrap(), serde_json::json!("true"));
		assert_eq!(Family::Int.bind(&serde_json::json!(5)).unwrap(), serde_json::json!(5));

		let interval = serde_json::json!({ "years": 1, "months": 2, "days": 3, "hours": 4, "minutes": 5, "seconds": 6.0 });
		assert_eq!(
			Family::Interval.bind(&interval).unwrap(),
			serde_json::json!("6 seconds 5 minutes 4 hours 3 days 2 months 1 years")
		);
		assert_eq!(
			Family::Interval.bind(&serde_json::json!({ "seconds": 1.5 })).unwrap(),
			serde_json::json!("1.5 seconds")
		);
		assert_eq!(
			Family::Interval.bind(&serde_json::json!({ "hours": 0 })).unwrap(),
			serde_json::json!("0 seconds")
		);
	}

	#[test]
	fn aggregates_are_typed_as_postgraphile_types_them() {
		let family = |spec: &str, udt: &str| {
			AGGREGATES.iter().find(|s| s.field == spec).unwrap().family(&column(udt))
		};
		assert_eq!(family("sum", "int4"), Some(Family::BigInt));
		assert_eq!(family("sum", "int8"), Some(Family::BigFloat));
		assert_eq!(family("sum", "float8"), Some(Family::Float));
		assert_eq!(family("min", "int4"), Some(Family::Int));
		assert_eq!(family("min", "int8"), Some(Family::BigInt));
		assert_eq!(family("average", "int4"), Some(Family::BigFloat));
		assert_eq!(family("average", "float4"), Some(Family::Float));
		assert_eq!(family("stddevSample", "numeric"), Some(Family::BigFloat));
		assert_eq!(family("sum", "text"), None);
		assert_eq!(family("distinctCount", "text"), Some(Family::BigInt));
		// Compared as the number, not as the text TS casts it to.
		assert_eq!(AGGREGATES[0].sql("t.\"n\""), "coalesce(sum(t.\"n\"), 0)");
	}
}
