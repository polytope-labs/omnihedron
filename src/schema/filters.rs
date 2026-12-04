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

//! Filter input types.
//!
//! Every filter input type is generated from the operator table in
//! [`crate::sql::filter::operators`], the table the SQL builder compiles from:
//!
//! - [`register_scalar_filters`] registers the types shared by every entity (`StringFilter`,
//!   `IntListFilter`, …) and the scalars and object types they use.
//! - [`register_enum_filter`] registers the filter of one enum.
//! - [`build_filter_context`] decides, per table, which keys its `{Entity}Filter` has, and
//!   [`register_entity_filter`] registers the input from that.

use std::sync::{Arc, LazyLock};

use async_graphql::{Value, dynamic::*};
use regex::Regex;

use crate::{
	introspection::{
		model::{EnumInfo, TableInfo},
		types::RANGE_TYPES,
	},
	schema::{
		builder::FieldNames,
		inflector::{
			backward_relation_filter_name, column_field_name, forward_relation_name,
			table_to_type_name,
		},
		registry::Types,
	},
	sql::filter::{
		BackwardRelInfo, FilterContext, FilterField, ForwardRelInfo, TableFilterInfo,
		operators::{ColumnFilter, Family, Operand},
	},
};

/// Register the filter input types that every entity shares, and what they use.
///
/// Types no column refers to are dropped by `async-graphql`, so a schema only exposes the
/// filters its columns need, as PostGraphile's does.
pub fn register_scalar_filters(mut builder: Types) -> Types {
	builder = builder
		.register(Scalar::new("UUID").validator(is_uuid))
		.register(Scalar::new("Time"))
		.register(Scalar::new("BitString"))
		.register(Scalar::new("InternetAddress"))
		.register(interval_type())
		.register(interval_input())
		.register(point_type())
		.register(point_input());
	for family in Family::SCALARS {
		builder = register_filters(ColumnFilter::scalar(family), builder);
	}
	// `tsrange` and `tstzrange` share one `DatetimeRange`.
	let mut seen = std::collections::HashSet::new();
	for (_, subtype, _) in RANGE_TYPES.iter().filter(|(_, subtype, _)| seen.insert(*subtype)) {
		let range = Family::Range(subtype);
		let (input, bound) = (range.operand_type(), format!("{subtype}RangeBoundInput"));
		builder = builder
			.register(
				InputObject::new(&bound)
					.field(InputValue::new("value", TypeRef::named_nn(*subtype)))
					.field(InputValue::new("inclusive", TypeRef::named_nn(TypeRef::BOOLEAN))),
			)
			.register(
				InputObject::new(input)
					.field(InputValue::new("start", TypeRef::named(&bound)))
					.field(InputValue::new("end", TypeRef::named(&bound))),
			);
		builder = register_filters(ColumnFilter::scalar(range), builder);
	}
	builder
}

/// Register the `{Enum}Filter` and `{Enum}ListFilter` of an enum named `name`.
pub fn register_enum_filter(name: &str, builder: Types) -> Types {
	register_filters(ColumnFilter::enumeration(name, false, ""), builder)
}

/// Register the filter input type of `filter`, if it has operators.
fn register_filters(filter: ColumnFilter, builder: Types) -> Types {
	let lists = ColumnFilter { list: true, ..filter.clone() };
	let builder = if filter.operators().next().is_some() {
		builder.register(operators_input(&filter))
	} else {
		builder
	};
	builder.register(operators_input(&lists))
}

/// The input type with a field per operator of `filter`.
fn operators_input(filter: &ColumnFilter) -> InputObject {
	let operand = filter.operand_type();
	filter
		.operators()
		.fold(InputObject::new(filter.filter_type()), |input, operator| {
			let ty = match operator.operand {
				Operand::Value | Operand::Element => TypeRef::named(&operand),
				Operand::Values => TypeRef::named_nn_list(&operand),
				Operand::Array => TypeRef::named_list(&operand),
				Operand::Flag => TypeRef::named(TypeRef::BOOLEAN),
				Operand::Key => TypeRef::named(TypeRef::STRING),
				Operand::Keys => TypeRef::named_nn_list(TypeRef::STRING),
				Operand::Member => TypeRef::named(filter.member_type().unwrap_or(TypeRef::STRING)),
			};
			input.field(InputValue::new(operator.name, ty))
		})
}

/// A UUID is 32 hexadecimal digits, with or without hyphens, and nothing else:
/// PostgreSQL would also take braces, which PostGraphile rejects.
fn is_uuid(value: &Value) -> bool {
	static UUID: LazyLock<Regex> = LazyLock::new(|| {
		Regex::new(r"(?i)^[0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{12}$")
			.expect("valid pattern")
	});
	match value {
		Value::String(text) => UUID.is_match(text),
		_ => false,
	}
}

/// The `filter` argument of the field being resolved, as graphql-js hands it to PostGraphile.
///
/// `None` when the argument is absent. A variable the request left out, with no default,
/// is absent too, as is a field of an input object that is set from one: that is how
/// `filter: $f` with no `$f` means "no filter", while `filter: null` and `{"f": null}` are
/// a `null` the filter rejects. `async-graphql` resolves an omitted variable to `null`
/// instead, so the argument is read from the query as written.
///
/// A filter that cannot be read is an error. It is never "no filter", which would answer with
/// every row.
pub fn filter_argument(
	ctx: &ResolverContext<'_>,
) -> async_graphql::Result<Option<serde_json::Value>> {
	/// Stands for an omitted variable while the argument is resolved. Neither a literal
	/// nor JSON can produce a binary value.
	fn omitted() -> Value {
		Value::Binary(bytes::Bytes::from_static(b"omitted"))
	}

	fn prune(value: Value) -> Option<Value> {
		match value {
			value if value == omitted() => None,
			Value::List(items) => Some(Value::List(
				items.into_iter().map(|i| prune(i).unwrap_or(Value::Null)).collect(),
			)),
			Value::Object(fields) => Some(Value::Object(
				fields.into_iter().filter_map(|(k, v)| prune(v).map(|v| (k, v))).collect(),
			)),
			value => Some(value),
		}
	}

	let Some((_, argument)) =
		ctx.ctx.item.node.arguments.iter().find(|(name, _)| name.node == "filter")
	else {
		return Ok(None);
	};
	let env = ctx.ctx.query_env;
	let resolved = argument
		.node
		.clone()
		.into_const_with(|name| {
			let provided = env.variables.get(&name).cloned();
			let default = || {
				let definition = env
					.operation
					.node
					.variable_definitions
					.iter()
					.find(|definition| definition.node.name.node == name)?;
				definition.node.default_value.as_ref().map(|default| default.node.clone())
			};
			Ok::<_, std::convert::Infallible>(provided.or_else(default).unwrap_or_else(omitted))
		})
		.map_err(|never| match never {})?;
	let Some(filter) = prune(resolved) else { return Ok(None) };
	serde_json::to_value(filter)
		.map(Some)
		.map_err(|error| async_graphql::Error::new(format!("The filter cannot be read: {error}")))
}

// ── PostGraphile-compatible object types ────────────────────────────────────

/// Resolves `field_name` off a parent value that already is the GraphQL object. A `null` value
/// is no value, so an object-typed field is `null` and not an object of nulls.
pub(crate) fn object_field_resolver(
	field_name: &'static str,
) -> impl Fn(ResolverContext) -> FieldFuture + Send + Sync {
	move |ctx| {
		let val = ctx.parent_value.as_value().and_then(|v| match v {
			async_graphql::Value::Object(map) =>
				map.get(field_name).filter(|v| **v != async_graphql::Value::Null).cloned(),
			_ => None,
		});
		FieldFuture::new(async move { Ok(val.map(FieldValue::value)) })
	}
}

fn interval_type() -> Object {
	Object::new("Interval")
		.field(Field::new(
			"seconds",
			TypeRef::named(TypeRef::FLOAT),
			object_field_resolver("seconds"),
		))
		.field(Field::new(
			"minutes",
			TypeRef::named(TypeRef::INT),
			object_field_resolver("minutes"),
		))
		.field(Field::new("hours", TypeRef::named(TypeRef::INT), object_field_resolver("hours")))
		.field(Field::new("days", TypeRef::named(TypeRef::INT), object_field_resolver("days")))
		.field(Field::new("months", TypeRef::named(TypeRef::INT), object_field_resolver("months")))
		.field(Field::new("years", TypeRef::named(TypeRef::INT), object_field_resolver("years")))
}

fn interval_input() -> InputObject {
	InputObject::new("IntervalInput")
		.field(InputValue::new("seconds", TypeRef::named(TypeRef::FLOAT)))
		.field(InputValue::new("minutes", TypeRef::named(TypeRef::INT)))
		.field(InputValue::new("hours", TypeRef::named(TypeRef::INT)))
		.field(InputValue::new("days", TypeRef::named(TypeRef::INT)))
		.field(InputValue::new("months", TypeRef::named(TypeRef::INT)))
		.field(InputValue::new("years", TypeRef::named(TypeRef::INT)))
}

fn point_type() -> Object {
	Object::new("Point")
		.field(Field::new("x", TypeRef::named_nn(TypeRef::FLOAT), object_field_resolver("x")))
		.field(Field::new("y", TypeRef::named_nn(TypeRef::FLOAT), object_field_resolver("y")))
}

fn point_input() -> InputObject {
	InputObject::new("PointInput")
		.field(InputValue::new("x", TypeRef::named_nn(TypeRef::FLOAT)))
		.field(InputValue::new("y", TypeRef::named_nn(TypeRef::FLOAT)))
}

// ── Per-entity filters ───────────────────────────────────────────────────────

/// Build the filter metadata of every table, keyed by table name.
///
/// `aggregates` is whether `--aggregate` is on.
pub fn build_filter_context(
	tables: &[TableInfo],
	enums: &[EnumInfo],
	schema: &str,
	no_historical: bool,
	aggregates: bool,
) -> FilterContext {
	FilterContext {
		tables: tables
			.iter()
			.map(|table| {
				(table.name.clone(), table_filter_info(table, tables, enums, schema, no_historical))
			})
			.collect(),
		infos: tables
			.iter()
			.map(|table| (table.name.clone(), Arc::new(table.clone())))
			.collect(),
		aggregates,
	}
}

/// The keys of `table`'s `{Entity}Filter`, in PostGraphile's order: backward relations,
/// forward relations, then columns.
///
/// What the plugins decide is decided here once, for both the schema and the SQL builder:
/// a column has a filter if its type has operators; a forward relation is a field, and
/// has an `Exists` only when its key is nullable; a backward relation to a unique foreign
/// key is a single related row, any other a to-many filter with its own `Exist`.
fn table_filter_info(
	table: &TableInfo,
	all_tables: &[TableInfo],
	enums: &[EnumInfo],
	schema: &str,
	no_historical: bool,
) -> TableFilterInfo {
	let mut names = FieldNames::new(format!("{}Filter", table_to_type_name(&table.name)));
	for reserved in ["and", "or", "not"] {
		names.claim(reserved);
	}

	// Columns claim their names first, so a relation that shares a column's name is the
	// one dropped.
	let columns: Vec<(String, FilterField)> = table
		.columns
		.iter()
		.filter(|col| !col.omit.filter)
		.filter_map(|col| {
			let filter = ColumnFilter::of(col, enums)?;
			let name = column_field_name(&col.name);
			names
				.claim(&name)
				.then(|| (name, FilterField::Column { column: col.name.clone(), filter }))
		})
		.collect();

	// A relation that shares a name with another is the one that comes later in the order the
	// entity type claims its fields in (a forward relation, then a backward one), so a filter field
	// is the field of the same relation. The fields are listed as PostGraphile lists them.
	let mut forward: Vec<(String, FilterField)> = vec![];
	for fk in &table.foreign_keys {
		// A relation to a table that omits `filter`, or through a key that does, is not filtered
		// by.
		let foreign = all_tables.iter().find(|t| t.name == fk.foreign_table);
		if fk.smart_tags.omit.filter || foreign.is_some_and(|t| t.omit.filter) {
			continue;
		}
		let foreign_is_historical =
			all_tables.iter().any(|t| t.name == fk.foreign_table && t.is_historical) &&
				!no_historical;
		let rel = ForwardRelInfo {
			schema: schema.to_string(),
			foreign_table: fk.foreign_table.clone(),
			fk_column: fk.column.clone(),
			foreign_pk: fk.foreign_column.clone(),
			is_historical: foreign_is_historical,
		};
		let name = forward_relation_name(table, fk);
		let exists = format!("{name}Exists");
		let nullable = table.column(&fk.column).is_none_or(|col| col.is_nullable);
		if names.claim(&name) {
			forward.push((name, FilterField::Forward(rel.clone())));
		}
		if nullable && names.claim(&exists) {
			forward.push((exists, FilterField::ForwardExists(rel)));
		}
	}

	let mut backward: Vec<(String, FilterField)> = vec![];
	for other in all_tables.iter().filter(|other| !other.omit.filter) {
		for fk in other
			.foreign_keys
			.iter()
			.filter(|fk| fk.foreign_table == table.name && !fk.smart_tags.omit.filter)
		{
			let rel = BackwardRelInfo {
				schema: schema.to_string(),
				child_table: other.name.clone(),
				fk_column: fk.column.clone(),
				parent_pk: fk.foreign_column.clone(),
				is_historical: other.is_historical && !no_historical,
			};
			let name = backward_relation_filter_name(table, other, fk);
			// The filter plugin looks at unique constraints only, so a unique index that is not a
			// constraint makes a relation field a single record and its filter a to-many one,
			// which a child table that omits `many` does not have.
			let (field, exists_suffix) = if other.is_unique_constraint(&[fk.column.as_str()]) {
				(FilterField::BackwardSingle(rel.clone()), "Exists")
			} else if other.omit.many {
				continue;
			} else {
				(FilterField::BackwardMany(rel.clone()), "Exist")
			};
			let exists = format!("{name}{exists_suffix}");
			if names.claim(&name) {
				backward.push((name, field));
			}
			if names.claim(&exists) {
				backward.push((exists, FilterField::BackwardExists(rel)));
			}
		}
	}

	TableFilterInfo { fields: backward.into_iter().chain(forward).chain(columns).collect() }
}

/// Register the `{Entity}Filter` input of `table`, and the to-many filter types its relations use.
pub fn register_entity_filter(table: &TableInfo, ctx: &FilterContext, mut builder: Types) -> Types {
	let type_name = table_to_type_name(&table.name);
	let filter_name = format!("{type_name}Filter");
	let mut filter = InputObject::new(&filter_name);

	for (name, field) in ctx.tables.get(&table.name).map(|info| &info.fields[..]).unwrap_or(&[]) {
		let ty = match field {
			FilterField::Column { filter, .. } => TypeRef::named(filter.filter_type()),
			FilterField::Forward(rel) =>
				TypeRef::named(format!("{}Filter", table_to_type_name(&rel.foreign_table))),
			FilterField::BackwardSingle(rel) =>
				TypeRef::named(format!("{}Filter", table_to_type_name(&rel.child_table))),
			FilterField::ForwardExists(_) | FilterField::BackwardExists(_) =>
				TypeRef::named(TypeRef::BOOLEAN),
			FilterField::BackwardMany(rel) => {
				let child_type = table_to_type_name(&rel.child_table);
				let to_many = format!("{type_name}ToMany{child_type}Filter");
				let child_filter = format!("{child_type}Filter");
				builder = builder.register(
					InputObject::new(&to_many)
						.field(InputValue::new("every", TypeRef::named(&child_filter)))
						.field(InputValue::new("some", TypeRef::named(&child_filter)))
						.field(InputValue::new("none", TypeRef::named(&child_filter)))
						.field(InputValue::new(
							"aggregates",
							TypeRef::named(format!("{child_type}AggregatesFilter")),
						)),
				);
				TypeRef::named(to_many)
			},
		};
		filter = filter.field(InputValue::new(name, ty));
	}

	builder.register(
		filter
			.field(InputValue::new("and", TypeRef::named_nn_list(&filter_name)))
			.field(InputValue::new("or", TypeRef::named_nn_list(&filter_name)))
			.field(InputValue::new("not", TypeRef::named(&filter_name))),
	)
}

/// Register `{Entity}AggregatesFilter` of `child`, the `aggregates` of a to-many filter,
/// and a type per aggregate with a field per column it applies to. Every table has them, whether
/// or not a to-many filter reaches them: a type nothing refers to is not in the schema.
pub fn register_aggregate_filters(
	child: &TableInfo,
	ctx: &FilterContext,
	mut builder: Types,
) -> Types {
	let child_type = table_to_type_name(&child.name);
	let mut aggregates = InputObject::new(format!("{child_type}AggregatesFilter"))
		.field(InputValue::new("filter", TypeRef::named(format!("{child_type}Filter"))));

	for spec in ctx.aggregate_specs() {
		let columns = spec.columns(child);
		if columns.is_empty() {
			continue;
		}
		let type_name = format!("{child_type}{}AggregateFilter", spec.type_suffix);
		let mut names = FieldNames::new(&type_name);
		let mut object = InputObject::new(&type_name);
		for (field, _, family) in columns {
			if names.claim(&field) {
				object = object.field(InputValue::new(
					field,
					TypeRef::named(ColumnFilter::scalar(family).filter_type()),
				));
			}
		}
		builder = builder.register(object);
		aggregates = aggregates.field(InputValue::new(spec.field, TypeRef::named(type_name)));
	}

	builder.register(aggregates)
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::introspection::model::{ColumnInfo, ForeignKey, SmartTags, UniqueConstraint};

	fn column(name: &str, udt: &str, nullable: bool) -> ColumnInfo {
		ColumnInfo {
			name: name.to_string(),
			udt_name: udt.to_string(),
			is_nullable: nullable,
			ordinal_position: 1,
			..Default::default()
		}
	}

	fn fk(column: &str, foreign_table: &str, tag: Option<&str>) -> ForeignKey {
		ForeignKey {
			constraint_name: format!("{column}_fkey"),
			column: column.to_string(),
			foreign_table: foreign_table.to_string(),
			foreign_column: "id".to_string(),
			smart_tags: SmartTags {
				foreign_field_name: tag.map(str::to_string),
				..Default::default()
			},
		}
	}

	fn table(
		name: &str,
		columns: Vec<ColumnInfo>,
		foreign_keys: Vec<ForeignKey>,
		unique: &[&str],
	) -> TableInfo {
		let mut table = TableInfo::new(name, columns);
		table.primary_keys = vec!["id".to_string()];
		table.foreign_keys = foreign_keys;
		table.unique_constraints = unique
			.iter()
			.map(|c| UniqueConstraint { columns: vec![c.to_string()] })
			.collect();
		table
	}

	fn field_names(ctx: &FilterContext, table: &str) -> Vec<String> {
		ctx.tables[table].fields.iter().map(|(name, _)| name.clone()).collect()
	}

	#[test]
	fn a_filter_has_the_fields_postgraphile_gives_it() {
		let authors = table(
			"authors",
			vec![
				column("id", "text", false),
				column("name", "text", true),
				column("blob", "bytea", true),
			],
			vec![],
			&[],
		);
		let books = table(
			"books",
			vec![
				column("id", "text", false),
				column("author_id", "text", false),
				column("editor_id", "text", true),
			],
			vec![
				fk("author_id", "authors", Some("books")),
				fk("editor_id", "authors", Some("edited")),
			],
			&[],
		);
		let profiles = table(
			"profiles",
			vec![column("id", "text", false), column("author_id", "text", false)],
			vec![fk("author_id", "authors", Some("profile"))],
			&["author_id"],
		);
		let ctx = build_filter_context(&[authors, books, profiles], &[], "app", false, true);

		// Backward relations first, then forward, then columns; no filter on `bytea`.
		assert_eq!(
			field_names(&ctx, "authors"),
			[
				"books",
				"booksExist",
				"edited",
				"editedExist",
				"profile",
				"profileExists",
				"id",
				"name"
			]
		);
		// Only the nullable key has an `Exists`.
		assert_eq!(
			field_names(&ctx, "books"),
			["author", "editor", "editorExists", "id", "authorId", "editorId"]
		);
		assert!(matches!(ctx.tables["authors"].field("books"), Some(FilterField::BackwardMany(_))));
		assert!(matches!(
			ctx.tables["authors"].field("profile"),
			Some(FilterField::BackwardSingle(_))
		));
		assert!(matches!(ctx.tables["books"].field("author"), Some(FilterField::Forward(_))));
	}

	#[test]
	fn a_column_keeps_its_name_against_a_relation() {
		let parents = table(
			"parents",
			vec![column("id", "text", false), column("children", "text", true)],
			vec![],
			&[],
		);
		let children = table(
			"children",
			vec![column("id", "text", false), column("parent_id", "text", false)],
			vec![fk("parent_id", "parents", Some("children"))],
			&[],
		);
		let ctx = build_filter_context(&[parents, children], &[], "app", false, true);
		assert!(matches!(
			ctx.tables["parents"].field("children"),
			Some(FilterField::Column { .. })
		));
		assert!(matches!(
			ctx.tables["parents"].field("childrenExist"),
			Some(FilterField::BackwardExists(_))
		));
	}
}
