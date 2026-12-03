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

//! PostgreSQL → GraphQL type mapping.
//!
//! [`pg_type_to_graphql`] is the single source of truth for how database
//! column types are surfaced in the generated schema.  It follows PostGraphile's
//! `PgTypesPlugin` (`oidLookup` and the category fallbacks) type for type.  The
//! `is_numeric` flag returned alongside the type name drives aggregation
//! eligibility (sum, min, max, avg) in the schema builder.
//!
//! How a value of each type is *rendered* by PostgreSQL is the other half of
//! the same plugin; it lives next to the SQL in [`crate::sql::values`].

/// The built-in range types PostGraphile exposes as `{Subtype}Range` objects:
/// `(range udt_name, subtype GraphQL type, subtype udt_name)`.
///
/// The subtype's own GraphQL name decides the range's name, so `tsrange` and
/// `tstzrange` share `DatetimeRange`.
pub const RANGE_TYPES: &[(&str, &str, &str)] = &[
	("int4range", "Int", "int4"),
	("int8range", "BigInt", "int8"),
	("numrange", "BigFloat", "numeric"),
	("tsrange", "Datetime", "timestamp"),
	("tstzrange", "Datetime", "timestamptz"),
	("daterange", "Date", "date"),
];

/// The scalar type behind a column, and whether the column is an array of it.
///
/// `pg_type` is `information_schema.columns.data_type` and `udt_name` its
/// `udt_name`. An array column reports `data_type = 'ARRAY'` and the element
/// type with a leading `_`; a domain reports the type it is based on, so PostGraphile's
/// "use the domain's base type" rule needs no extra code.
pub fn column_shape<'a>(pg_type: &str, udt_name: &'a str) -> (&'a str, bool) {
	match (pg_type, udt_name.strip_prefix('_')) {
		("ARRAY", Some(element)) => (element, true),
		_ => (udt_name, false),
	}
}

/// Map a PostgreSQL column type to a GraphQL type name.
///
/// Returns `(graphql_type_name, is_numeric)` where `is_numeric` indicates
/// the column is eligible for numeric aggregation functions (sum/avg/stddev).
/// For an array column the name is the element's: wrapping it in a list is the
/// caller's job (see [`column_shape`]), and an array is never numeric.
///
/// `pg_type` is the `data_type` value from `information_schema.columns`;
/// `udt_name` is the `udt_name` value. Calling it with an empty `pg_type` and an
/// element's `udt_name` maps the element directly.
pub fn pg_type_to_graphql(pg_type: &str, udt_name: &str) -> (&'static str, bool) {
	let (udt_name, is_array) = column_shape(pg_type, udt_name);
	let (name, numeric) = scalar_type(udt_name);
	(name, numeric && !is_array)
}

/// `PgTypesPlugin`'s `oidLookup`, keyed by `udt_name`. Anything it does not list is a
/// `String`, except that PostGraphile sends every other numeric type (`oid`) as
/// `BigFloat` so no digit is lost.
fn scalar_type(udt_name: &str) -> (&'static str, bool) {
	match udt_name {
		"bool" => ("Boolean", false),
		"int2" | "int4" => ("Int", true),
		"int8" => ("BigInt", true),
		"float4" | "float8" => ("Float", true),
		"numeric" => ("BigFloat", true),
		"money" => ("Float", true),
		"oid" => ("BigFloat", false),
		"date" => ("Date", false),
		"timestamp" | "timestamptz" => ("Datetime", false),
		"time" | "timetz" => ("Time", false),
		"interval" => ("Interval", false),
		"uuid" => ("UUID", false),
		"json" | "jsonb" => ("JSON", false),
		"bit" | "varbit" => ("BitString", false),
		"point" => ("Point", false),
		"inet" => ("InternetAddress", false),
		"regproc" => ("RegProc", false),
		"regprocedure" => ("RegProcedure", false),
		"regoper" => ("RegOper", false),
		"regoperator" => ("RegOperator", false),
		"regclass" => ("RegClass", false),
		"regtype" => ("RegType", false),
		"regrole" => ("RegRole", false),
		"regnamespace" => ("RegNamespace", false),
		"regconfig" => ("RegConfig", false),
		"regdictionary" => ("RegDictionary", false),
		other => match RANGE_TYPES.iter().find(|(range, ..)| *range == other) {
			Some((_, subtype, _)) => (range_type_name(subtype), false),
			// text, varchar, bpchar, char, name, citext, cidr, macaddr, tsvector, bytea,
			// enums, geometric types other than `point`, xml, … are all PostgreSQL's own
			// text rendering.
			None => ("String", false),
		},
	}
}

/// The GraphQL object a range with the given subtype is exposed as.
fn range_type_name(subtype: &str) -> &'static str {
	match subtype {
		"Int" => "IntRange",
		"BigInt" => "BigIntRange",
		"BigFloat" => "BigFloatRange",
		"Datetime" => "DatetimeRange",
		_ => "DateRange",
	}
}

/// Returns `true` if the PostgreSQL type maps to a numeric GraphQL scalar and
/// is therefore eligible for aggregation functions (sum, min, max, avg).
///
/// Equivalent to `pg_type_to_graphql(pg_type, udt_name).1`.
#[allow(dead_code)]
pub fn is_numeric_pg_type(pg_type: &str, udt_name: &str) -> bool {
	pg_type_to_graphql(pg_type, udt_name).1
}

/// Returns `true` if `graphql_type` supports ordering comparisons (i.e. can
/// appear in `lessThan` / `greaterThan` filter operators).
#[allow(dead_code)]
pub fn is_comparable_type(graphql_type: &str) -> bool {
	matches!(
		graphql_type,
		"Int" |
			"BigInt" |
			"Float" |
			"BigFloat" |
			"String" |
			"Date" |
			"Datetime" |
			"UUID" |
			"Time" |
			"BitString" |
			"InternetAddress"
	)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn scalars_follow_postgraphile() {
		assert_eq!(pg_type_to_graphql("bigint", "int8"), ("BigInt", true));
		assert_eq!(pg_type_to_graphql("integer", "int4"), ("Int", true));
		assert_eq!(pg_type_to_graphql("real", "float4"), ("Float", true));
		assert_eq!(pg_type_to_graphql("numeric", "numeric"), ("BigFloat", true));
		assert_eq!(pg_type_to_graphql("money", "money"), ("Float", true));
		assert_eq!(pg_type_to_graphql("oid", "oid"), ("BigFloat", false));
		assert_eq!(pg_type_to_graphql("cidr", "cidr"), ("String", false));
		assert_eq!(pg_type_to_graphql("inet", "inet"), ("InternetAddress", false));
		assert_eq!(pg_type_to_graphql("macaddr8", "macaddr8"), ("String", false));
		assert_eq!(pg_type_to_graphql("timestamp with time zone", "timestamptz").0, "Datetime");
		assert_eq!(pg_type_to_graphql("time with time zone", "timetz").0, "Time");
		assert_eq!(pg_type_to_graphql("regclass", "regclass").0, "RegClass");
		assert_eq!(pg_type_to_graphql("tsvector", "tsvector").0, "String");
		// An enum's own name is resolved by the schema builder; here it is only text.
		assert_eq!(pg_type_to_graphql("USER-DEFINED", "0f9e8d7c6b").0, "String");
	}

	#[test]
	fn ranges_are_named_after_their_subtype() {
		assert_eq!(pg_type_to_graphql("int4range", "int4range").0, "IntRange");
		assert_eq!(pg_type_to_graphql("int8range", "int8range").0, "BigIntRange");
		assert_eq!(pg_type_to_graphql("numrange", "numrange").0, "BigFloatRange");
		assert_eq!(pg_type_to_graphql("tsrange", "tsrange").0, "DatetimeRange");
		assert_eq!(pg_type_to_graphql("tstzrange", "tstzrange").0, "DatetimeRange");
		assert_eq!(pg_type_to_graphql("daterange", "daterange").0, "DateRange");
	}

	#[test]
	fn arrays_map_to_their_element() {
		assert_eq!(column_shape("ARRAY", "_int8"), ("int8", true));
		assert_eq!(column_shape("bigint", "int8"), ("int8", false));
		// An enum whose name merely starts with an underscore is not an array.
		assert_eq!(column_shape("USER-DEFINED", "_state"), ("_state", false));
		assert_eq!(pg_type_to_graphql("ARRAY", "_int8"), ("BigInt", false));
		assert_eq!(pg_type_to_graphql("ARRAY", "_int4"), ("Int", false));
		assert_eq!(pg_type_to_graphql("ARRAY", "_timestamptz").0, "Datetime");
		assert_eq!(pg_type_to_graphql("ARRAY", "_cidr").0, "String");
		// The filter builder maps an element directly.
		assert_eq!(pg_type_to_graphql("", "int8"), ("BigInt", true));
	}
}
