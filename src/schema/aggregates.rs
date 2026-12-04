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

//! Aggregate types for the `async-graphql` dynamic schema.
//!
//! Everything here is derived from [`AggregateTable`] (see [`crate::sql::aggregates`]), the
//! same description the resolvers execute, and mirrors `@graphile/pg-aggregates` as
//! `@subql/query` configures it:
//!
//!   - `{Entity}Aggregates` is both the type of `aggregates` and of every `groupedAggregates` item;
//!     it has `keys`, and one `{Entity}{Spec}Aggregates` field per aggregate,
//!   - `{Plural}GroupBy` is the enum of `groupBy` values and `{Plural}HavingInput` the type of
//!     `having`.

use std::sync::Arc;

use async_graphql::{Value as GqlValue, dynamic::*};
use serde_json::Value;

use crate::{
	pipeline::shape::lookahead,
	resolvers,
	schema::{
		inflector::{table_to_type_name, to_pascal_case},
		registry::Types,
	},
	sql::{
		aggregates::{AggregateSpec, AggregateTable, HAVING_OPERATORS, HavingKind, Out},
		values::{serialize_float, serialize_int},
	},
};

/// `{Entity}Aggregates`.
fn container_name(at: &AggregateTable) -> String {
	format!("{}Aggregates", table_to_type_name(&at.table))
}

/// `{Entity}{Spec}Aggregates`, e.g. `AssetTeleportedSumAggregates`.
fn spec_type_name(at: &AggregateTable, spec: &AggregateSpec) -> String {
	format!("{}{}Aggregates", table_to_type_name(&at.table), spec.type_suffix())
}

/// `{Plural}GroupBy`. TS builds it from the table name as it is in the database, so a table
/// whose name is not plural keeps it (`TypeCoverageGroupBy`).
fn group_by_name(at: &AggregateTable) -> String {
	format!("{}GroupBy", to_pascal_case(&at.table))
}

fn having_input_name(at: &AggregateTable) -> String {
	format!("{}HavingInput", to_pascal_case(&at.table))
}

fn having_spec_name(at: &AggregateTable, spec: &AggregateSpec) -> String {
	format!("{}Having{}Input", to_pascal_case(&at.table), spec.type_suffix())
}

fn type_ref(out: Out, non_null: bool) -> TypeRef {
	let ty = match out {
		Out::Int => TypeRef::INT,
		Out::Float => TypeRef::FLOAT,
		Out::BigInt | Out::BigFloat | Out::Scalar(_) => out.type_name(),
	};
	if non_null { TypeRef::named_nn(ty) } else { TypeRef::named(ty) }
}

/// A resolved aggregate value as a GraphQL value; NULL stays absent.
fn to_gql(value: &Value) -> Option<GqlValue> {
	match value {
		Value::Null => None,
		other => GqlValue::from_json(other.clone()).ok(),
	}
}

/// A field that reads `key` from the parent object the resolver built. An `Int` and a `Float`
/// are serialized as `GraphQLInt` / `GraphQLFloat` do (the resolver keeps PostgreSQL's text),
/// so `NaN` and `Infinity` fail the field, as they do in TS.
fn value_field(name: &str, out: Option<Out>, ty: TypeRef) -> Field {
	let key = name.to_string();
	Field::new(name, ty, move |ctx| {
		let key = key.clone();
		FieldFuture::new(async move {
			let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
			match (out, parent.get(&key)) {
				(_, None | Some(Value::Null)) => Ok(None),
				(Some(Out::Int), Some(value)) => serialize_int(value).map(Some),
				(Some(Out::Float), Some(value)) => serialize_float(value).map(Some),
				(_, Some(value)) => Ok(to_gql(value)),
			}
		})
	})
}

/// A field whose value is itself an object the resolver built.
fn object_field(name: &'static str, ty: &str) -> Field {
	Field::new(name, TypeRef::named(ty), move |ctx| {
		FieldFuture::new(async move {
			let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
			Ok(parent.get(name).cloned().map(FieldValue::owned_any))
		})
	})
}

/// `keys: [String!]`. A group is keyed by PostgreSQL's text for each `groupBy` value; a NULL
/// key cannot be a `String!`, so TS answers `keys: null` and an error for that item. The
/// `aggregates` object has no keys at all.
fn keys_field(container: &str) -> Field {
	let container = container.to_string();
	Field::new("keys", TypeRef::named_nn_list(TypeRef::STRING), move |ctx| {
		let container = container.clone();
		FieldFuture::new(async move {
			let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
			let Some(Value::Array(keys)) = parent.get("keys") else { return Ok(None) };
			if let Some(index) = keys.iter().position(Value::is_null) {
				let mut error = ctx.ctx.set_error_path(async_graphql::ServerError::new(
					format!("Cannot return null for non-nullable field {container}.keys."),
					Some(ctx.ctx.item.pos),
				));
				error.path.push(async_graphql::PathSegment::Index(index));
				ctx.ctx.add_error(error);
				return Ok(None);
			}
			let keys = keys.iter().filter_map(to_gql).map(FieldValue::value);
			Ok(Some(FieldValue::list(keys)))
		})
	})
}

/// Register the types of one table's aggregates: its `{Entity}Aggregates`, one type per
/// aggregate that has a column, and, when there is something to group by, the `groupBy`
/// enum and the `having` input.
pub fn register_aggregate_types(at: &AggregateTable, mut builder: Types) -> Types {
	let container = container_name(at);
	let mut object = Object::new(&container).field(keys_field(&container));

	for spec in at.specs.aggregates {
		let mut columns = at.columns_of(spec).peekable();
		if columns.peek().is_none() {
			// TS does not create an empty type, nor the field that would return it.
			continue;
		}
		let name = spec_type_name(at, spec);
		let mut sub = Object::new(&name);
		for column in columns {
			let out = spec.result(column.kind);
			let ty = type_ref(out, spec.non_null);
			let mut field = value_field(&column.field, Some(out), ty);
			if let Some(reason) = &column.deprecation {
				field = field.deprecation(Some(reason.as_str()));
			}
			sub = sub.field(field);
		}
		builder = builder.register(sub);
		object = object.field(object_field(spec.id, &name));
	}

	// Rust-only: the row count, without selecting a column.
	if at.specs.is_enabled() {
		object = object.field(value_field("count", None, TypeRef::named_nn("BigInt")));
	}
	builder = builder.register(object);

	if at.group_by.is_empty() {
		// TS leaves out `groupedAggregates` when there is nothing to group by.
		return builder;
	}

	let mut group_by = Enum::new(group_by_name(at));
	for value in &at.group_by {
		group_by = group_by.item(EnumItem::new(&value.value));
	}
	builder = builder.register(group_by);

	let having = having_input_name(at);
	let mut input = InputObject::new(&having)
		.field(InputValue::new("AND", TypeRef::named_nn_list(&having)))
		.field(InputValue::new("OR", TypeRef::named_nn_list(&having)));
	for spec in at.specs.aggregates {
		// Every column with a comparable type, whether or not the aggregate suits it: TS
		// builds the input from the columns alone and lets PostgreSQL reject `sum(timestamp)`.
		let columns: Vec<_> = at
			.columns
			.iter()
			.filter_map(|c| HavingKind::of(c.kind).map(|k| (c, k)))
			.collect();
		if columns.is_empty() {
			continue;
		}
		let name = having_spec_name(at, spec);
		let mut spec_input = InputObject::new(&name);
		for (column, kind) in columns {
			spec_input =
				spec_input.field(InputValue::new(&column.field, TypeRef::named(kind.type_name())));
		}
		builder = builder.register(spec_input);
		input = input.field(InputValue::new(spec.id, TypeRef::named(&name)));
	}
	builder.register(input)
}

/// The `Having{Kind}Filter` types, which every table's `having` input shares: they belong to no
/// table. A type nothing refers to is not in the schema.
pub fn register_having_filters(builder: Types) -> Types {
	HavingKind::ALL
		.iter()
		.fold(builder, |builder, kind| builder.register(having_filter(*kind)))
}

fn having_filter(kind: HavingKind) -> InputObject {
	HAVING_OPERATORS
		.iter()
		.fold(InputObject::new(kind.type_name()), |filter, (operator, _)| {
			filter.field(InputValue::new(*operator, TypeRef::named(kind.scalar())))
		})
}

/// The `aggregates` and `groupedAggregates` fields for a connection of this table. Every kind
/// of connection of the table (root, nested, many-to-many, search) carries both; the
/// resolvers need only the connection's `_agg_ctx`.
///
/// PostGraphile computes the aggregates inside the root field's one SQL statement, so a failure
/// here (`avg` of a type that has none, `having` without `groupBy`) fails the root field.
pub fn connection_fields(at: Arc<AggregateTable>) -> Vec<Field> {
	let container = container_name(&at);
	let aggregates = {
		let at = at.clone();
		Field::new("aggregates", TypeRef::named(&container), move |ctx| {
			let at = at.clone();
			FieldFuture::new(async move {
				let value = resolvers::aggregates::resolve_aggregates(&ctx, &at)
					.await
					.map_err(lookahead)?;
				Ok(Some(FieldValue::owned_any(value)))
			})
		})
	};
	let mut fields = vec![aggregates];

	if !at.group_by.is_empty() {
		let (group_by, having) = (group_by_name(&at), having_input_name(&at));
		fields.push(
			Field::new("groupedAggregates", TypeRef::named_nn_list(&container), {
				let at = at.clone();
				move |ctx| {
					let at = at.clone();
					FieldFuture::new(async move {
						let groups = resolvers::aggregates::resolve_grouped_aggregates(&ctx, &at)
							.await
							.map_err(lookahead)?;
						Ok(Some(FieldValue::list(groups.into_iter().map(FieldValue::owned_any))))
					})
				}
			})
			.argument(InputValue::new("groupBy", TypeRef::named_nn_list_nn(group_by)))
			.argument(InputValue::new("having", TypeRef::named(having))),
		);
	}
	fields
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::{
		introspection::model::{ColumnInfo, TableInfo},
		sql::aggregates::Specs,
	};

	fn column(name: &str, udt: &str, unique: bool) -> ColumnInfo {
		ColumnInfo {
			name: name.to_string(),
			udt_name: udt.to_string(),
			is_unique: unique,
			..Default::default()
		}
	}

	/// A historical table: `id` repeats across versions, `_id` is the primary key.
	fn events() -> TableInfo {
		let mut table = TableInfo::new(
			"test_events",
			vec![
				column("id", "text", false),
				column("amount", "numeric", false),
				column("score", "int4", false),
				column("created_at", "timestamp", false),
				column("kind", "text", false),
				column("_id", "uuid", true),
				column("_block_range", "int8range", false),
			],
		);
		table.primary_keys = vec!["_id".to_string()];
		table
	}

	/// The SDL of a schema holding one connection with the aggregate fields of `table`.
	fn sdl(table: &TableInfo, enabled: bool) -> String {
		let at = Arc::new(AggregateTable::new(table, Specs::new(enabled)));
		let mut connection = Object::new("EventsConnection");
		for field in connection_fields(at.clone()) {
			connection = connection.field(field);
		}
		let query = Object::new("Query").field(Field::new(
			"events",
			TypeRef::named("EventsConnection"),
			|_| FieldFuture::new(async { Ok(None::<FieldValue>) }),
		));
		let builder = Types::new(Schema::build("Query", None, None), &["Query"])
			.register(Scalar::new("BigInt"))
			.register(Scalar::new("BigFloat"))
			.register(Scalar::new("Datetime"));
		let (builder, clashes) = register_aggregate_types(&at, register_having_filters(builder))
			.register(connection)
			.finish();
		assert!(clashes.is_empty(), "{clashes:?}");
		builder.register(query).finish().expect("schema builds").sdl()
	}

	/// The lines of the type or enum declared by `header`, e.g. `type TestEventAggregates`.
	fn body<'a>(sdl: &'a str, header: &str) -> Vec<&'a str> {
		let start = sdl.find(&format!("{header} {{")).unwrap_or_else(|| panic!("no {header}"));
		sdl[start..].lines().skip(1).map(str::trim).take_while(|l| *l != "}").collect()
	}

	fn names<'a>(lines: &[&'a str]) -> Vec<&'a str> {
		lines.iter().map(|l| l.split([':', '(']).next().unwrap().trim()).collect()
	}

	#[test]
	fn a_group_is_the_aggregates_type() {
		let sdl = sdl(&events(), true);
		let connection = body(&sdl, "type EventsConnection");
		// One type for `aggregates` and for every group; `groupBy` is required and non-null.
		assert_eq!(connection[0], "aggregates: TestEventAggregates");
		assert_eq!(
			connection[1],
			"groupedAggregates(groupBy: [TestEventsGroupBy!]!, having: TestEventsHavingInput): [TestEventAggregates!]"
		);
		assert!(!sdl.contains("AggregateGroup"), "{sdl}");

		let aggregates = body(&sdl, "type TestEventAggregates");
		assert_eq!(aggregates[0], "keys: [String!]");
		assert_eq!(
			names(&aggregates),
			[
				"keys",
				"sum",
				"distinctCount",
				"min",
				"max",
				"average",
				"stddevSample",
				"stddevPopulation",
				"varianceSample",
				"variancePopulation",
				// Rust-only, kept for existing clients.
				"count"
			]
		);
	}

	#[test]
	fn aggregate_types_follow_the_column_types() {
		let sdl = sdl(&events(), true);
		assert_eq!(
			body(&sdl, "type TestEventSumAggregates"),
			["amount: BigFloat!", "score: BigInt!"],
			"sum is never null, and an integer sum is a bigint"
		);
		assert_eq!(body(&sdl, "type TestEventMinAggregates"), ["amount: BigFloat", "score: Int"]);
		// `distinctCount` sees every exposed column. The reference also lists `_id` and
		// `_blockRange` (and the columns tagged `@omit`): a hidden column is not offered.
		assert_eq!(
			names(&body(&sdl, "type TestEventDistinctCountAggregates")),
			["id", "amount", "score", "createdAt", "kind"]
		);
	}

	#[test]
	fn group_by_and_having_follow_the_ts_rules() {
		let sdl = sdl(&events(), true);
		// `_id` is omitted and unique; `id` is not unique here, so it can be grouped by.
		assert_eq!(
			body(&sdl, "enum TestEventsGroupBy"),
			[
				"ID",
				"AMOUNT",
				"SCORE",
				"CREATED_AT",
				"CREATED_AT_TRUNCATED_TO_HOUR",
				"CREATED_AT_TRUNCATED_TO_DAY",
				"KIND"
			]
		);
		assert_eq!(
			names(&body(&sdl, "input TestEventsHavingInput")),
			[
				"AND",
				"OR",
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
		// Text columns have no having filter; the others get the filter of their type.
		assert_eq!(
			body(&sdl, "input TestEventsHavingSumInput"),
			[
				"amount: HavingBigfloatFilter",
				"score: HavingIntFilter",
				"createdAt: HavingDatetimeFilter"
			]
		);
		assert_eq!(
			names(&body(&sdl, "input HavingIntFilter")),
			[
				"equalTo",
				"notEqualTo",
				"greaterThan",
				"greaterThanOrEqualTo",
				"lessThan",
				"lessThanOrEqualTo"
			]
		);
	}

	/// `--aggregate=false` empties the specs and keeps everything else: `aggregates` and
	/// `groupedAggregates` stay, with `keys` and plain columns only (F18).
	#[test]
	fn disabled_aggregates_keep_keys_and_plain_group_by() {
		let sdl = sdl(&events(), false);
		assert_eq!(names(&body(&sdl, "type TestEventAggregates")), ["keys"]);
		assert_eq!(
			body(&sdl, "enum TestEventsGroupBy"),
			["ID", "AMOUNT", "SCORE", "CREATED_AT", "KIND"],
			"no `_TRUNCATED_TO_*` values"
		);
		assert_eq!(names(&body(&sdl, "input TestEventsHavingInput")), ["AND", "OR"]);
		let connection = body(&sdl, "type EventsConnection");
		assert_eq!(names(&connection), ["aggregates", "groupedAggregates"]);
		for gone in ["SumAggregates", "DistinctCountAggregates", "HavingSumInput", "count"] {
			assert!(!sdl.contains(gone), "{gone} must not exist: {sdl}");
		}
	}

	/// A column tagged `@deprecated` has deprecated aggregate fields, in every aggregate type
	/// and nowhere else (`PgColumnDeprecationPlugin`).
	#[test]
	fn deprecated_columns_have_deprecated_aggregate_fields() {
		let mut table = events();
		table.columns[1].deprecation = Some("use score".to_string());
		let sdl = sdl(&table, true);
		let deprecated = "@deprecated(reason: \"use score\")";
		assert!(
			body(&sdl, "type TestEventSumAggregates")
				.contains(&format!("amount: BigFloat! {deprecated}").as_str()),
			"{sdl}"
		);
		assert!(
			body(&sdl, "type TestEventDistinctCountAggregates")
				.contains(&format!("amount: BigInt {deprecated}").as_str()),
			"{sdl}"
		);
		// One field in each of the nine aggregate types, and nothing else: not the groupBy
		// value, not the having field.
		assert_eq!(sdl.matches("use score").count(), 9, "{sdl}");
	}

	/// A table with nothing to group by has no `groupedAggregates`, as in TS.
	#[test]
	fn nothing_to_group_by_means_no_grouped_aggregates() {
		let table = TableInfo::new(
			"test_events",
			vec![column("id", "text", true), column("_id", "uuid", true)],
		);
		let sdl = sdl(&table, true);
		assert_eq!(names(&body(&sdl, "type EventsConnection")), ["aggregates"]);
		assert!(!sdl.contains("GroupBy"), "{sdl}");
	}
}
