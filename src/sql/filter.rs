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

//! GraphQL filter input → SQL `WHERE` clause translation.
//!
//! [`build_filter_sql`] walks the filter object a client supplied, with its logical
//! `and`/`or`/`not` combinators, column operators and relation filters, and emits one SQL
//! fragment with `$N` parameters. It follows `postgraphile-plugin-connection-filter`,
//! SubQuery's historical relation plugins and `@graphile/pg-aggregates` rule by rule, and
//! reads the operators from [`operators`], the same table the schema registers its filter
//! inputs from.
//!
//! Every name that reaches SQL, columns included, comes from introspection through
//! [`FilterContext`], never from the client's text.

use std::{collections::HashMap, sync::Arc};

use anyhow::{anyhow, bail};
use serde_json::{Map, Value};

use crate::{
	introspection::model::TableInfo,
	schema::inflector::table_to_type_name,
	sql::{qualified, quote},
};

pub mod operators;

use operators::{
	AGGREGATES, AggregateSpec, Case, ColumnFilter, Family, Input, Operand, Operator, Sql, as_list,
	escape_like_wildcards,
};

/// A forward relation (a foreign key on this table, to a foreign table).
#[derive(Clone, Debug)]
pub struct ForwardRelInfo {
	pub schema: String,
	pub foreign_table: String,
	/// The foreign-key column on this table.
	pub fk_column: String,
	/// The column of the foreign table it references.
	pub foreign_pk: String,
	pub is_historical: bool,
}

/// A backward relation (a foreign key on a child table, to this table).
#[derive(Clone, Debug)]
pub struct BackwardRelInfo {
	pub schema: String,
	pub child_table: String,
	/// The foreign-key column on the child table.
	pub fk_column: String,
	/// The column of this table it references.
	pub parent_pk: String,
	pub is_historical: bool,
}

/// One key of an `{Entity}Filter` input, besides `and`, `or` and `not`.
#[derive(Clone, Debug)]
pub enum FilterField {
	/// `{column}: {Type}Filter`.
	Column { column: String, filter: ColumnFilter },
	/// `{relation}: {Foreign}Filter`: the referenced row matches.
	Forward(ForwardRelInfo),
	/// `{relation}Exists: Boolean`: the referenced row exists. Only for a nullable key.
	ForwardExists(ForwardRelInfo),
	/// `{relation}: {Child}Filter` for a unique foreign key: the one child row matches.
	BackwardSingle(BackwardRelInfo),
	/// `{relation}: {Entity}ToMany{Child}Filter`: `some`, `none`, `every` and `aggregates`.
	BackwardMany(BackwardRelInfo),
	/// `{relation}Exists` (one child) or `{relation}Exist` (many): a child row exists.
	BackwardExists(BackwardRelInfo),
}

/// Filter metadata of one table: the keys of its `{Entity}Filter` input, which the schema
/// registers and the SQL builder compiles, so the two cannot disagree.
#[derive(Clone, Debug, Default)]
pub struct TableFilterInfo {
	/// The keys in the order the schema registers them.
	pub fields: Vec<(String, FilterField)>,
}

impl TableFilterInfo {
	pub fn field(&self, name: &str) -> Option<&FilterField> {
		self.fields.iter().find(|(field, _)| field == name).map(|(_, field)| field)
	}
}

/// Filter metadata for every table in the schema, keyed by table name.
///
/// A filter is resolved against the entry of the table it applies to. Descending into a
/// relation's sub-filter switches to the related table's entry, so the keys of a nested
/// filter are looked up among the fields of the table they belong to.
#[derive(Clone, Debug, Default)]
pub struct FilterContext {
	pub tables: HashMap<String, TableFilterInfo>,
	/// The introspected definition of every table, keyed by table name. Use
	/// [`TableInfo::column_for_field`] to turn a GraphQL name back into its column rather
	/// than re-deriving the column name.
	pub infos: HashMap<String, Arc<TableInfo>>,
	/// Whether `aggregates` (`--aggregate`) is on, which gives a relation filter's
	/// `aggregates` field its aggregate comparisons.
	pub aggregates: bool,
}

impl FilterContext {
	/// The aggregates a relation filter can compare.
	pub fn aggregate_specs(&self) -> &'static [AggregateSpec] {
		if self.aggregates { &AGGREGATES } else { &[] }
	}
}

/// The height a historical table is read at when the request gives none: the open end of
/// every `_block_range`, i.e. the latest version.
const LATEST: &str = "9223372036854775807";

/// Most conditions one filter may have: every key of every object in it, `and`, `or`, `not`, a
/// column, an operator or a relation, each counted once. A client application's filters have
/// fewer than twenty; a list of 2,000 values to match in `or` is 4,000.
pub const MAX_CONDITIONS: usize = 5_000;

/// Most values one filter may bind, which an `in` list of 10,000 items does. PostgreSQL takes at
/// most 65,535 parameters in a statement and the rest of the statement needs a few of them; a
/// statement that long also costs the database a megabyte of text to parse for each request.
pub const MAX_VALUES: usize = 10_000;

/// Most places one filter may refer to related rows: each is a correlated sub-query that runs
/// for every row the filter looks at, and 33 bytes of request make one.
pub const MAX_RELATIONS: usize = 100;

const NULL_INPUT: &str = "Null literals are forbidden in filter argument input.";
const EMPTY_INPUT: &str = "Empty objects are forbidden in filter argument input.";

/// Translate a GraphQL filter input object on `table` into a SQL WHERE clause
/// fragment and a list of bound parameters, reading historical tables at their latest
/// version. See [`build_filter_sql_at`].
#[allow(dead_code)] // The entry point for callers with no historical height to pass.
pub fn build_filter_sql(
	filter: &Value,
	table: &str,
	table_alias: &str,
	param_offset: &mut usize,
	ctx: &FilterContext,
) -> anyhow::Result<(Vec<String>, Vec<Value>)> {
	build_filter_sql_at(filter, table, table_alias, param_offset, ctx, None)
}

/// Translate a GraphQL filter input object on `table` into a SQL WHERE clause fragment and
/// a list of bound parameters.
///
/// Returns `(conditions, params)` where `conditions` are SQL fragments using `$N`
/// placeholders starting from `param_offset + 1`, to be joined with `AND`; there are none
/// when the filter places no condition (`and: []`). Relation filters are resolved through
/// `ctx` at any nesting depth.
///
/// `height` is the request's raw `blockHeight` / `timestamp`. Relation filters read the
/// related rows as of that height, as the request's own rows are; it is bound as a
/// parameter and cast by PostgreSQL, so an invalid value is a database error, as in
/// PostGraphile. `None` reads the latest version.
///
/// Fails on what PostGraphile rejects: a `null` or `{}` anywhere in the filter, a key the
/// filter has no field for, and a value of the wrong shape. The schema has admitted the
/// filter by then, so dropping the condition would silently widen the result.
pub fn build_filter_sql_at(
	filter: &Value,
	table: &str,
	table_alias: &str,
	param_offset: &mut usize,
	ctx: &FilterContext,
	height: Option<&str>,
) -> anyhow::Result<(Vec<String>, Vec<Value>)> {
	let mut builder = FilterBuilder {
		ctx,
		height,
		param_offset,
		params: vec![],
		height_param: None,
		sub_alias_counter: 0,
		conditions: 0,
		values: 0,
	};
	let condition = builder.filter(filter, table, table_alias)?;
	Ok((condition.into_iter().collect(), builder.params))
}

struct FilterBuilder<'a> {
	ctx: &'a FilterContext,
	height: Option<&'a str>,
	param_offset: &'a mut usize,
	params: Vec<Value>,
	/// The `$N` the height is bound to, once a relation needs it.
	height_param: Option<usize>,
	/// Shared by the whole filter so every sub-query alias in it is unique.
	sub_alias_counter: usize,
	/// What the filter has asked for so far, against [`MAX_CONDITIONS`] and [`MAX_VALUES`].
	conditions: usize,
	values: usize,
}

fn unable(key: &str) -> anyhow::Error {
	anyhow!("Unable to resolve filter field '{key}'")
}

fn expected(type_name: &str, found: &Value) -> anyhow::Error {
	anyhow!("Expected value of type \"{type_name}\", found {found}.")
}

/// `((a) AND (b))`, the one fragment as it is, or `None` when there is nothing to combine.
fn join(mut fragments: Vec<String>, operator: &str) -> Option<String> {
	match fragments.len() {
		0 => None,
		1 => fragments.pop(),
		_ => Some(format!("(({}))", fragments.join(&format!(") {operator} (")))),
	}
}

fn flag(value: &Value) -> anyhow::Result<bool> {
	value.as_bool().ok_or_else(|| expected("Boolean", value))
}

impl FilterBuilder<'_> {
	/// The alias of the next sub-query, one for each place the filter refers to related rows.
	fn next_sub_alias(&mut self) -> anyhow::Result<String> {
		self.sub_alias_counter += 1;
		if self.sub_alias_counter > MAX_RELATIONS {
			bail!("The filter refers to related rows in more than {MAX_RELATIONS} places.");
		}
		Ok(format!("sub{}", self.sub_alias_counter))
	}

	/// Count `n` values the filter binds.
	fn spend_values(&mut self, n: usize) -> anyhow::Result<()> {
		self.values = self.values.saturating_add(n);
		if self.values > MAX_VALUES {
			bail!("The filter binds more than {MAX_VALUES} values.");
		}
		Ok(())
	}

	/// Bind `value` as the next parameter and return its placeholder.
	fn bind(&mut self, value: Value) -> String {
		*self.param_offset += 1;
		self.params.push(value);
		format!("${}", self.param_offset)
	}

	/// ` AND {alias}._block_range @> $N::bigint` for a historical table, else nothing.
	fn range(&mut self, alias: &str, historical: bool) -> String {
		if !historical {
			return String::new();
		}
		if self.height_param.is_none() {
			self.bind(Value::String(self.height.unwrap_or(LATEST).to_string()));
			self.height_param = Some(*self.param_offset);
		}
		format!(" AND {alias}._block_range @> ${}::bigint", self.height_param.unwrap_or_default())
	}

	/// `connectionFilterResolve`: the keys of a filter object, each compiled by `each` and
	/// combined with `AND`.
	///
	/// A `null` or an empty object, here or as the value of a key, is an error. So is a
	/// value that is not an object: PostGraphile's GraphQL validation rejects that before
	/// it gets here, but the dynamic schema does not.
	fn resolve_object(
		&mut self,
		value: &Value,
		type_name: impl FnOnce() -> String,
		mut each: impl FnMut(&mut Self, &str, &Value) -> anyhow::Result<Option<String>>,
	) -> anyhow::Result<Option<String>> {
		let object = match value {
			Value::Null => bail!(NULL_INPUT),
			Value::Object(object) => object,
			other => return Err(expected(&type_name(), other)),
		};
		if object.is_empty() {
			bail!(EMPTY_INPUT);
		}
		let mut fragments = vec![];
		for (key, value) in object {
			self.conditions += 1;
			if self.conditions > MAX_CONDITIONS {
				bail!("The filter has more than {MAX_CONDITIONS} conditions.");
			}
			match value {
				Value::Null => bail!(NULL_INPUT),
				Value::Object(inner) if inner.is_empty() => bail!(EMPTY_INPUT),
				_ => {},
			}
			fragments.extend(each(self, key, value)?);
		}
		Ok(join(fragments, "AND"))
	}

	/// A filter of `table`, whose rows are aliased `alias`.
	///
	/// `None` is "no condition", which is not the same as "always true": a filter that
	/// compiles to `TRUE` (`notIn: []`) still takes part in `not`, `or` and the quantifiers.
	fn filter(
		&mut self,
		value: &Value,
		table: &str,
		alias: &str,
	) -> anyhow::Result<Option<String>> {
		self.resolve_object(
			value,
			|| format!("{}Filter", table_to_type_name(table)),
			|builder, key, value| match key {
				"and" | "or" => {
					let items = as_list(value);
					// None of nothing is false: a client that builds `or` from an empty list asks
					// for the rows that match one of no conditions. The plugin places no
					// condition there, which returns every row, though it reads `in: []` as
					// false. `and: []` is true either way.
					if key == "or" && items.is_empty() {
						return Ok(Some("FALSE".to_string()));
					}
					let mut fragments = vec![];
					for item in items {
						fragments.extend(builder.filter(item, table, alias)?);
					}
					Ok(join(fragments, if key == "and" { "AND" } else { "OR" }))
				},
				"not" => Ok(builder
					.filter(value, table, alias)?
					.map(|fragment| format!("NOT ({fragment})"))),
				_ => builder.field(table, alias, key, value),
			},
		)
	}

	fn field(
		&mut self,
		table: &str,
		alias: &str,
		key: &str,
		value: &Value,
	) -> anyhow::Result<Option<String>> {
		let ctx = self.ctx;
		let field = ctx
			.tables
			.get(table)
			.and_then(|info| info.field(key))
			.ok_or_else(|| unable(key))?;
		match field {
			FilterField::Column { column, filter } => {
				let column = format!("{alias}.{}", quote(column));
				self.operators(&column, filter, value)
			},
			FilterField::Forward(rel) => self.forward(rel, alias, value),
			FilterField::ForwardExists(rel) => {
				let sub = self.next_sub_alias()?;
				// PostGraphile asks whether the referenced row exists, not whether the key is
				// set: a dangling key is "does not exist". It looks at every version of a
				// historical row, so a row that exists only in old versions exists; here it is the
				// row at the height, as everywhere else.
				let range = self.range(&sub, rel.is_historical);
				self.exists(
					flag(value)?,
					&rel.schema,
					&rel.foreign_table,
					&sub,
					&format!(
						"{sub}.{} = {alias}.{}{range}",
						quote(&rel.foreign_pk),
						quote(&rel.fk_column)
					),
				)
			},
			FilterField::BackwardSingle(rel) => self.quantified(rel, alias, "some", value),
			FilterField::BackwardExists(rel) => {
				let sub = self.next_sub_alias()?;
				let range = self.range(&sub, rel.is_historical);
				self.exists(
					flag(value)?,
					&rel.schema,
					&rel.child_table,
					&sub,
					&format!(
						"{sub}.{} = {alias}.{}{range}",
						quote(&rel.fk_column),
						quote(&rel.parent_pk)
					),
				)
			},
			FilterField::BackwardMany(rel) => self.resolve_object(
				value,
				|| {
					format!(
						"{}ToMany{}Filter",
						table_to_type_name(table),
						table_to_type_name(&rel.child_table)
					)
				},
				|builder, key, value| match key {
					"some" | "none" | "every" => builder.quantified(rel, alias, key, value),
					"aggregates" => builder.aggregates(rel, alias, value),
					other => Err(unable(other)),
				},
			),
		}
	}

	/// `[NOT] EXISTS (SELECT 1 FROM {table} AS {sub} WHERE {condition})`.
	fn exists(
		&mut self,
		exists: bool,
		schema: &str,
		table: &str,
		sub: &str,
		condition: &str,
	) -> anyhow::Result<Option<String>> {
		Ok(Some(format!(
			"{}EXISTS (SELECT 1 FROM {} AS {sub} WHERE {condition})",
			if exists { "" } else { "NOT " },
			qualified(schema, table)
		)))
	}

	/// `{relation}: {Foreign}Filter`, a forward relation: the referenced row matches.
	fn forward(
		&mut self,
		rel: &ForwardRelInfo,
		alias: &str,
		value: &Value,
	) -> anyhow::Result<Option<String>> {
		let sub = self.next_sub_alias()?;
		let Some(condition) = self.filter(value, &rel.foreign_table, &sub)? else {
			return Ok(None);
		};
		let range = self.range(&sub, rel.is_historical);
		Ok(Some(format!(
			"EXISTS (SELECT 1 FROM {} AS {sub} WHERE {sub}.{} = {alias}.{}{range} AND ({condition}))",
			qualified(&rel.schema, &rel.foreign_table),
			quote(&rel.foreign_pk),
			quote(&rel.fk_column)
		)))
	}

	/// `some`, `none` and `every` over the child rows of a backward relation, and the
	/// single form of a one-to-one relation, which is `some`.
	///
	/// A child that has no row at all makes `some` false and `none` and `every` true.
	/// `every` is "no child fails the filter", so a child for which the filter is `NULL`
	/// does not fail it.
	fn quantified(
		&mut self,
		rel: &BackwardRelInfo,
		alias: &str,
		quantifier: &str,
		value: &Value,
	) -> anyhow::Result<Option<String>> {
		let sub = self.next_sub_alias()?;
		let Some(condition) = self.filter(value, &rel.child_table, &sub)? else {
			return Ok(None);
		};
		let range = self.range(&sub, rel.is_historical);
		let (negate_exists, negate_condition) = match quantifier {
			"some" => ("", ""),
			"none" => ("NOT ", ""),
			_ => ("NOT ", "NOT "),
		};
		Ok(Some(format!(
			"{negate_exists}EXISTS (SELECT 1 FROM {} AS {sub} WHERE {sub}.{} = {alias}.{}{range} AND {negate_condition}({condition}))",
			qualified(&rel.schema, &rel.child_table),
			quote(&rel.fk_column),
			quote(&rel.parent_pk)
		)))
	}

	/// `aggregates` of a to-many relation filter: compare aggregates over the child rows
	/// (`FilterRelationalAggregatesPlugin`).
	///
	/// The child rows are those at the height, as for every other relation filter. The plugin
	/// matches them by key alone, so its aggregates count every version of a row. `filter`
	/// narrows them first.
	fn aggregates(
		&mut self,
		rel: &BackwardRelInfo,
		alias: &str,
		value: &Value,
	) -> anyhow::Result<Option<String>> {
		let child_type = table_to_type_name(&rel.child_table);
		let object = value
			.as_object()
			.ok_or_else(|| expected(&format!("{child_type}AggregatesFilter"), value))?;
		let specs = self.ctx.aggregate_specs();
		let child = self
			.ctx
			.infos
			.get(&rel.child_table)
			.cloned()
			.ok_or_else(|| anyhow!("Unknown table `{}`", rel.child_table))?;

		let comparisons: Map<String, Value> = object
			.iter()
			.filter(|(key, _)| key.as_str() != "filter")
			.map(|(k, v)| (k.clone(), v.clone()))
			.collect();
		if comparisons.is_empty() {
			let mut fields: Vec<&str> = specs
				.iter()
				.filter(|spec| !spec.columns(&child).is_empty())
				.map(|spec| spec.field)
				.collect();
			let last = fields.pop().unwrap_or("undefined");
			let others = if fields.is_empty() {
				String::new()
			} else {
				format!("'{}' or ", fields.join("', '"))
			};
			bail!("'aggregates' filter must specify at least one aggregate: {others}'{last}').");
		}

		let sub = self.next_sub_alias()?;
		let range = self.range(&sub, rel.is_historical);
		let narrowed = match object.get("filter") {
			None | Some(Value::Null) => None,
			Some(filter) => self.filter(filter, &rel.child_table, &sub)?,
		};
		let conditions = self
			.resolve_object(
				&Value::Object(comparisons),
				|| format!("{child_type}AggregatesFilter"),
				|builder, key, value| {
					let spec =
						specs.iter().find(|spec| spec.field == key).ok_or_else(|| unable(key))?;
					builder.resolve_object(
						value,
						|| format!("{child_type}{}AggregateFilter", spec.type_suffix),
						|builder, field, operators| {
							let col = child.column_for_field(field).ok_or_else(|| unable(field))?;
							let family = spec.family(col).ok_or_else(|| unable(field))?;
							let aggregate = spec.sql(&format!("{sub}.{}", quote(&col.name)));
							builder.operators(&aggregate, &ColumnFilter::scalar(family), operators)
						},
					)
				},
			)?
			.unwrap_or_else(|| "TRUE".to_string());

		Ok(Some(format!(
			"(SELECT {conditions} FROM (SELECT * FROM {} AS {sub} WHERE ({sub}.{} = {alias}.{}){range} AND ({})) AS {sub})",
			qualified(&rel.schema, &rel.child_table),
			quote(&rel.fk_column),
			quote(&rel.parent_pk),
			narrowed.as_deref().unwrap_or("TRUE")
		)))
	}

	/// The operators of one column, or of one aggregate, applied to the SQL `expression`.
	fn operators(
		&mut self,
		expression: &str,
		filter: &ColumnFilter,
		value: &Value,
	) -> anyhow::Result<Option<String>> {
		self.resolve_object(
			value,
			|| filter.filter_type(),
			|builder, name, operand| {
				let operator = filter.operator(name).ok_or_else(|| unable(name))?;
				builder.operator(operator, expression, filter, operand).map(Some)
			},
		)
	}

	/// The SQL of one operator on `expression`.
	fn operator(
		&mut self,
		operator: &Operator,
		expression: &str,
		column: &ColumnFilter,
		value: &Value,
	) -> anyhow::Result<String> {
		let subject = match operator.case {
			Case::Native => expression.to_string(),
			Case::Lower if column.citext => expression.to_string(),
			Case::Lower => format!("lower({expression})"),
			Case::Exact if column.citext && column.list => format!("{expression}::text[]"),
			Case::Exact if column.citext => format!("{expression}::text"),
			Case::Exact => expression.to_string(),
		};
		match operator.sql {
			Sql::IsNull =>
				Ok(format!("{subject} IS {}NULL", if flag(value)? { "" } else { "NOT " })),
			Sql::Infix(sql) => {
				let operand = self.operand(operator, column, value)?;
				Ok(format!("{subject} {sql} {operand}"))
			},
			Sql::Any(sql) => {
				let operand = self.operand(operator, column, value)?;
				Ok(format!("{operand} {sql} ANY ({subject})"))
			},
			Sql::In { negated } => {
				let items = as_list(value);
				// `IN` over nothing is false and `NOT IN` over nothing is true, whatever the
				// column holds, including `NULL`.
				if items.is_empty() {
					return Ok(if negated { "TRUE" } else { "FALSE" }.to_string());
				}
				// The list is one array parameter, whatever its length: a placeholder for each
				// item made the text of the statement depend on the length, and one prepared
				// statement for each length. `= ANY` and `<> ALL` are `IN` and `NOT IN` for every
				// element, `NULL` ones included, and PostgreSQL types the array as the column's.
				self.spend_values(items.len())?;
				let list = self.bind(Value::String(array_literal(column.family, items)?));
				let (op, quantifier) = if negated { ("<>", "ALL") } else { ("=", "ANY") };
				Ok(match operator.case {
					// Both sides through `lower()`: the elements as text, then lowered by the
					// database, which a conversion here would not match for every alphabet.
					Case::Lower if !column.citext => format!(
						"{subject} {op} {quantifier} (ARRAY(SELECT lower(item) FROM unnest({list}::text[]) AS item))"
					),
					_ => format!("{subject} {op} {quantifier} ({list})"),
				})
			},
		}
	}

	/// Bind an operand of `operator` and return its SQL.
	fn operand(
		&mut self,
		operator: &Operator,
		column: &ColumnFilter,
		value: &Value,
	) -> anyhow::Result<String> {
		// A list bound whole costs what it holds.
		self.spend_values(match operator.operand {
			Operand::Array | Operand::Keys => as_list(value).len().max(1),
			_ => 1,
		})?;
		let bound = match (operator.operand, operator.input) {
			(_, Input::Contains | Input::StartsWith | Input::EndsWith) => {
				let text = value.as_str().ok_or_else(|| {
					anyhow!("Non-string input was provided to escapeLikeWildcards")
				})?;
				let escaped = escape_like_wildcards(text);
				Value::String(match operator.input {
					Input::Contains => format!("%{escaped}%"),
					Input::StartsWith => format!("{escaped}%"),
					_ => format!("%{escaped}"),
				})
			},
			(Operand::Array, _) => Value::String(array_literal(column.family, as_list(value))?),
			// `[String!]!`: a key that is `null` is not a key. Read as a `NULL` element it makes
			// `?&` hold for every row.
			(Operand::Keys, _) if as_list(value).iter().any(Value::is_null) =>
				return Err(expected("String!", &Value::Null)),
			(Operand::Keys, _) => Value::String(array_literal(Family::String, as_list(value))?),
			// A key is text whatever the column holds, and a member is of the range's element
			// type, not the range's.
			(Operand::Key, _) => Family::String.bind(value)?,
			(Operand::Member, _) => value.clone(),
			_ => column.family.bind(value)?,
		};
		let placeholder = self.bind(bound);
		Ok(match (operator.operand, operator.case) {
			(Operand::Key, _) => format!("{placeholder}::text"),
			(Operand::Member, _) => {
				let element = column
					.member_sql()
					.ok_or_else(|| anyhow!("`{}` applies to a range column", operator.name))?;
				format!("{placeholder}::{element}")
			},
			(_, Case::Lower) if !column.citext => format!("lower({placeholder})"),
			_ => placeholder,
		})
	}
}

/// Encode `items` as a PostgreSQL array literal (`{"a","b",NULL}`) of `family` elements.
///
/// Every non-null element is double-quoted, with `"` and `\` backslash-escaped, which is
/// valid for any element type and leaves no input able to end the element early.
/// PostgreSQL infers the array type from the column it is compared with.
fn array_literal(family: Family, items: &[Value]) -> anyhow::Result<String> {
	let mut literal = String::from("{");
	for (i, item) in items.iter().enumerate() {
		if i > 0 {
			literal.push(',');
		}
		let Some(text) = family.element_text(item)? else {
			literal.push_str("NULL");
			continue;
		};
		literal.push('"');
		for ch in text.chars() {
			if matches!(ch, '"' | '\\') {
				literal.push('\\');
			}
			literal.push(ch);
		}
		literal.push('"');
	}
	literal.push('}');
	Ok(literal)
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;
	use crate::{
		introspection::model::{ColumnInfo, ForeignKey, SmartTags},
		schema::filters::build_filter_context,
	};

	fn column(name: &str, udt: &str) -> ColumnInfo {
		ColumnInfo {
			name: name.to_string(),
			pg_type: if udt.starts_with('_') { "ARRAY" } else { "" }.to_string(),
			udt_name: udt.to_string(),
			is_nullable: true,
			ordinal_position: 1,
			..Default::default()
		}
	}

	fn required(mut column: ColumnInfo) -> ColumnInfo {
		column.is_nullable = false;
		column
	}

	fn foreign_key(column: &str, foreign_table: &str, foreign_field_name: &str) -> ForeignKey {
		ForeignKey {
			constraint_name: format!("{column}_fkey"),
			column: column.to_string(),
			foreign_table: foreign_table.to_string(),
			foreign_column: "id".to_string(),
			smart_tags: SmartTags {
				foreign_field_name: Some(foreign_field_name.to_string()),
				..Default::default()
			},
		}
	}

	fn table(
		name: &str,
		mut columns: Vec<ColumnInfo>,
		foreign_keys: Vec<ForeignKey>,
		historical: bool,
	) -> TableInfo {
		if historical {
			columns.push(column("_block_range", "int8range"));
		}
		let mut table = TableInfo::new(name, columns);
		table.primary_keys = vec!["id".to_string()];
		table.foreign_keys = foreign_keys;
		table.is_historical = historical;
		table
	}

	/// `fills` reference `orders` twice: by a required `order_id` (the `fills` of an order)
	/// and by a nullable `note_id` (the order's `noted`). `chain_globals` has a column whose
	/// name is not the snake case of its field.
	fn context(historical: bool) -> FilterContext {
		let orders = table(
			"orders",
			vec![
				required(column("id", "text")),
				column("chain", "text"),
				column("amount", "numeric"),
				column("kind", "citext"),
				column("created_at", "timestamp"),
				column("payload", "jsonb"),
				column("raw", "json"),
				column("flags", "_bool"),
				column("window", "interval"),
				column("tags", "_text"),
				column("score", "int4"),
				column("period", "int4range"),
			],
			vec![],
			historical,
		);
		let fills = table(
			"fills",
			vec![
				required(column("id", "text")),
				required(column("order_id", "text")),
				column("note_id", "text"),
				column("qty", "int8"),
				column("price", "float8"),
			],
			vec![
				foreign_key("order_id", "orders", "fills"),
				foreign_key("note_id", "orders", "noted"),
			],
			historical,
		);
		let globals = table(
			"chain_globals",
			vec![column("id", "text"), column("chainId", "text"), column("token_0", "text")],
			vec![],
			false,
		);
		build_filter_context(&[orders, fills, globals], &[], "app", false, true)
	}

	fn compile(table: &str, filter: Value) -> (Vec<String>, Vec<Value>) {
		build_filter_sql(&filter, table, "t", &mut 0, &context(true)).unwrap()
	}

	fn compile_err(table: &str, filter: Value) -> String {
		build_filter_sql(&filter, table, "t", &mut 0, &context(true))
			.unwrap_err()
			.to_string()
	}

	#[test]
	fn operators_compile_against_the_column_that_backs_the_field() {
		let (conditions, params) = compile(
			"chain_globals",
			json!({ "chainId": { "equalTo": "1" }, "token0": { "notEqualTo": "x" } }),
		);
		assert_eq!(conditions, vec![r#"((t."chainId" = $1) AND (t."token_0" <> $2))"#]);
		assert_eq!(params, vec![json!("1"), json!("x")]);
	}

	#[test]
	fn pattern_operators_match_the_text_literally() {
		let (conditions, params) = compile(
			"orders",
			json!({ "chain": { "includes": "50%_off", "startsWithInsensitive": "a_", "like": "a_%" } }),
		);
		assert_eq!(
			conditions,
			vec![r#"((t."chain" LIKE $1) AND (t."chain" ILIKE $2) AND (t."chain" LIKE $3))"#]
		);
		// `like` keeps its wildcards; `includes` and `startsWith…` escape them.
		assert_eq!(params, vec![json!("%50\\%\\_off%"), json!("a\\_%"), json!("a_%")]);
	}

	#[test]
	fn a_list_is_one_array_parameter_in_the_columns_type() {
		let (conditions, params) = compile(
			"orders",
			json!({ "createdAt": { "in": ["2024-10-22T08:47:48", "2024-10-23T00:00:00"], "notIn": "x" } }),
		);
		assert_eq!(
			conditions,
			vec![r#"((t."created_at" = ANY ($1)) AND (t."created_at" <> ALL ($2)))"#]
		);
		assert_eq!(
			params,
			vec![json!(r#"{"2024-10-22T08:47:48","2024-10-23T00:00:00"}"#), json!(r#"{"x"}"#)]
		);
	}

	/// A placeholder for each item made one prepared statement for each length of a list.
	#[test]
	fn the_text_of_a_statement_does_not_depend_on_the_length_of_a_list() {
		let text = |items: usize| {
			let list = vec!["a"; items];
			compile(
				"orders",
				json!({ "chain": { "in": list, "notIn": list, "inInsensitive": list }, "kind": { "in": list } }),
			)
			.0
		};
		let one = text(1);
		for items in [2, 3, 10, 500] {
			assert_eq!(text(items), one);
		}
	}

	/// `NULL` elements, and the types of the columns that need a cast on the array: a `citext`
	/// column is compared as `text` when the operator is case-sensitive, and as itself when it is
	/// not.
	#[test]
	fn lists_keep_their_nulls_and_the_citext_casts() {
		let (conditions, params) = compile(
			"orders",
			json!({ "chain": { "in": ["a", null], "notIn": [null] },
				"kind": { "in": ["a", "B"], "inInsensitive": ["c"], "notIn": ["d"] } }),
		);
		assert_eq!(
			conditions,
			vec![
				r#"((((t."chain" = ANY ($1)) AND (t."chain" <> ALL ($2)))) AND (((t."kind"::text = ANY ($3)) AND (t."kind" = ANY ($4)) AND (t."kind"::text <> ALL ($5)))))"#
			]
		);
		assert_eq!(
			params,
			vec![
				json!(r#"{"a",NULL}"#),
				json!("{NULL}"),
				json!(r#"{"a","B"}"#),
				json!(r#"{"c"}"#),
				json!(r#"{"d"}"#)
			]
		);
	}

	#[test]
	fn empty_lists_are_constants() {
		let (conditions, params) =
			compile("orders", json!({ "chain": { "in": [], "notInInsensitive": [] } }));
		assert_eq!(conditions, vec!["((FALSE) AND (TRUE))"]);
		assert!(params.is_empty());
	}

	#[test]
	fn an_always_true_branch_still_counts() {
		let (conditions, _) = compile("orders", json!({ "not": { "chain": { "notIn": [] } } }));
		assert_eq!(conditions, vec!["NOT (TRUE)"]);
		let (conditions, _) = compile(
			"orders",
			json!({ "or": [{ "chain": { "notIn": [] } }, { "chain": { "equalTo": "a" } }] }),
		);
		assert_eq!(conditions, vec![r#"((TRUE) OR (t."chain" = $1))"#]);
	}

	#[test]
	fn a_single_value_is_a_list_of_one() {
		let (conditions, params) = compile(
			"orders",
			json!({ "and": { "chain": { "in": "Bob" } }, "or": { "chain": { "equalTo": "x" } } }),
		);
		assert_eq!(conditions, vec![r#"((t."chain" = ANY ($1)) AND (t."chain" = $2))"#]);
		assert_eq!(params, vec![json!(r#"{"Bob"}"#), json!("x")]);
	}

	#[test]
	fn an_empty_and_places_no_condition_and_an_empty_or_is_false() {
		let (conditions, params) = compile("orders", json!({ "and": [] }));
		assert!(conditions.is_empty() && params.is_empty());
		let (conditions, _) = compile("orders", json!({ "not": { "and": [] } }));
		assert!(conditions.is_empty());
		// Any of no conditions is no row, and so its negation is every row.
		let (conditions, params) = compile("orders", json!({ "or": [] }));
		assert_eq!(conditions, vec!["FALSE"]);
		assert!(params.is_empty());
		let (conditions, _) = compile("orders", json!({ "not": { "or": [] } }));
		assert_eq!(conditions, vec!["NOT (FALSE)"]);
		let (conditions, _) =
			compile("orders", json!({ "or": [{ "chain": { "equalTo": "a" } }, { "or": [] }] }));
		assert_eq!(conditions, vec![r#"((t."chain" = $1) OR (FALSE))"#]);
	}

	/// One more than the bound is an error that names it; the bound itself is not.
	#[test]
	fn a_filter_is_bounded_in_conditions() {
		// `or` is one condition and each `{ and: [] }` in it one more.
		let or = |items: usize| json!({ "or": vec![json!({ "and": [] }); items] });
		assert!(
			build_filter_sql(&or(MAX_CONDITIONS - 1), "orders", "t", &mut 0, &context(true))
				.is_ok()
		);
		assert_eq!(
			compile_err("orders", or(MAX_CONDITIONS)),
			format!("The filter has more than {MAX_CONDITIONS} conditions.")
		);
		// Every key counts, wherever it is.
		let nested = json!({ "or": vec![json!({ "chain": { "equalTo": "a" } }); MAX_CONDITIONS] });
		assert!(compile_err("orders", nested).contains("conditions"));
	}

	#[test]
	fn a_filter_is_bounded_in_values() {
		let list = |items: usize| json!({ "chain": { "in": vec!["a"; items] } });
		// A list is one parameter, and counts for everything it holds.
		let (_, params) = compile("orders", list(MAX_VALUES));
		assert_eq!(params.len(), 1);
		assert_eq!(
			compile_err("orders", list(MAX_VALUES + 1)),
			format!("The filter binds more than {MAX_VALUES} values.")
		);
		// Values are counted over the whole filter, not per list.
		let two = json!({ "or": [list(MAX_VALUES / 2), list(MAX_VALUES / 2 + 1)] });
		assert!(compile_err("orders", two).contains("values"));
		// A list bound as one value is as large as what it holds.
		let array = |items: usize| json!({ "tags": { "overlaps": vec!["a"; items] } });
		assert!(
			build_filter_sql(&array(MAX_VALUES), "orders", "t", &mut 0, &context(true)).is_ok()
		);
		assert!(compile_err("orders", array(MAX_VALUES + 1)).contains("values"));
	}

	#[test]
	fn a_filter_is_bounded_in_relations() {
		let relation = json!({ "fills": { "some": { "id": { "isNull": false } } } });
		let or = |items: usize| json!({ "or": vec![relation.clone(); items] });
		let (conditions, _) = compile("orders", or(MAX_RELATIONS));
		assert_eq!(conditions.len(), 1);
		assert_eq!(
			compile_err("orders", or(MAX_RELATIONS + 1)),
			format!("The filter refers to related rows in more than {MAX_RELATIONS} places.")
		);
		// Existence filters are sub-queries too.
		let exists = json!({ "or": vec![json!({ "fillsExist": true }); MAX_RELATIONS + 1] });
		assert!(compile_err("orders", exists).contains("related rows"));
	}

	#[test]
	fn null_and_empty_objects_are_errors() {
		let null = "Null literals are forbidden in filter argument input.";
		let empty = "Empty objects are forbidden in filter argument input.";
		for (filter, message) in [
			(json!(null), null),
			(json!({}), empty),
			(json!({ "chain": null }), null),
			(json!({ "chain": {} }), empty),
			(json!({ "chain": { "equalTo": null } }), null),
			(json!({ "chain": { "isNull": null } }), null),
			(json!({ "chain": { "in": null } }), null),
			(json!({ "and": null }), null),
			(json!({ "or": [{}] }), empty),
			(json!({ "not": {} }), empty),
			(json!({ "payload": { "equalTo": {} } }), empty),
			(json!({ "tags": { "contains": null } }), null),
			(json!({ "fills": { "some": {} } }), empty),
			(json!({ "fills": null }), null),
			(json!({ "window": { "equalTo": {} } }), empty),
		] {
			assert_eq!(compile_err("orders", filter.clone()), message, "{filter}");
		}
	}

	#[test]
	fn values_of_the_wrong_shape_are_errors() {
		assert_eq!(
			compile_err("orders", json!({ "chain": "Bob" })),
			"Expected value of type \"StringFilter\", found \"Bob\"."
		);
		assert_eq!(
			compile_err("orders", json!("x")),
			"Expected value of type \"OrderFilter\", found \"x\"."
		);
		assert_eq!(
			compile_err("orders", json!({ "unknown": { "equalTo": 1 } })),
			"Unable to resolve filter field 'unknown'"
		);
		assert_eq!(
			compile_err("orders", json!({ "chain": { "soundsLike": "a" } })),
			"Unable to resolve filter field 'soundsLike'"
		);
		// The string operators do not exist on an array column, nor `json` columns' fields.
		assert_eq!(
			compile_err("orders", json!({ "tags": { "startsWith": "a" } })),
			"Unable to resolve filter field 'startsWith'"
		);
		assert_eq!(
			compile_err("orders", json!({ "raw": { "equalTo": 1 } })),
			"Unable to resolve filter field 'raw'"
		);
	}

	/// `[String!]`: a `null` key is not one, and as a `NULL` element it made `?&` true for every
	/// row.
	#[test]
	fn a_null_key_is_an_error() {
		for operator in ["containsAllKeys", "containsAnyKeys"] {
			for keys in [json!([null]), json!(["a", null]), json!(null)] {
				let filter = json!({ "payload": { operator: keys } });
				let error = compile_err("orders", filter);
				assert!(error.contains("ull"), "{operator} {keys}: {error}");
			}
		}
	}

	#[test]
	fn operands_are_typed_by_the_column() {
		let (conditions, params) = compile(
			"orders",
			json!({
				"payload": { "equalTo": "str", "contains": { "a": 1 }, "containsKey": "a", "containsAnyKeys": ["a", "b"] },
				"window": { "equalTo": { "hours": 2, "seconds": 1.5 } },
			}),
		);
		assert_eq!(
			conditions,
			vec![
				r#"((((t."payload" = $1) AND (t."payload" @> $2) AND (t."payload" ? $3::text) AND (t."payload" ?| $4))) AND (t."window" = $5))"#
			]
		);
		assert_eq!(
			params,
			vec![
				json!(r#""str""#),
				json!(r#"{"a":1}"#),
				json!("a"),
				json!(r#"{"a","b"}"#),
				json!("1.5 seconds 2 hours")
			]
		);
	}

	#[test]
	fn insensitive_operators_lower_both_sides_unless_the_column_is_citext() {
		let (conditions, params) = compile(
			"orders",
			json!({ "chain": { "equalToInsensitive": "A", "inInsensitive": ["A", "B"], "notInInsensitive": ["c"] } }),
		);
		assert_eq!(
			conditions,
			vec![
				r#"((lower(t."chain") = lower($1)) AND (lower(t."chain") = ANY (ARRAY(SELECT lower(item) FROM unnest($2::text[]) AS item))) AND (lower(t."chain") <> ALL (ARRAY(SELECT lower(item) FROM unnest($3::text[]) AS item))))"#
			]
		);
		assert_eq!(params, vec![json!("A"), json!(r#"{"A","B"}"#), json!(r#"{"c"}"#)]);
		let (conditions, _) = compile(
			"orders",
			json!({ "kind": { "equalToInsensitive": "A", "equalTo": "a", "includesInsensitive": "a" } }),
		);
		assert_eq!(
			conditions,
			vec![r#"((t."kind" = $1) AND (t."kind"::text = $2) AND (t."kind" ILIKE $3))"#]
		);
	}

	#[test]
	fn array_columns_compare_whole_arrays_and_elements() {
		let (conditions, params) = compile(
			"orders",
			json!({ "tags": { "contains": ["a", "b"], "anyLessThan": "m", "overlaps": "x" }, "flags": { "equalTo": [true, null] } }),
		);
		assert_eq!(
			conditions,
			vec![
				r#"((((t."tags" @> $1) AND ($2 > ANY (t."tags")) AND (t."tags" && $3))) AND (t."flags" = $4))"#
			]
		);
		assert_eq!(
			params,
			vec![json!(r#"{"a","b"}"#), json!("m"), json!(r#"{"x"}"#), json!(r#"{"true",NULL}"#)]
		);
	}

	#[test]
	fn ranges_compare_whole_ranges_and_their_members() {
		let (conditions, params) = compile(
			"orders",
			json!({ "period": {
				"overlaps": { "start": { "value": 1, "inclusive": true }, "end": { "value": 5, "inclusive": false } },
				"containsElement": 3,
				"adjacentTo": { "start": null },
			} }),
		);
		assert_eq!(
			conditions,
			vec![r#"((t."period" && $1) AND (t."period" @> $2::int4) AND (t."period" -|- $3))"#]
		);
		assert_eq!(params, vec![json!(r#"["1","5")"#), json!(3), json!("[,]")]);
	}

	#[test]
	fn array_literal_quotes_and_escapes_elements() {
		let elements = [
			json!("plain"),
			json!(r#"quote " brace } comma , slash \"#),
			json!(null),
			json!("NULL"),
			json!(1.5),
			json!(true),
		];
		assert_eq!(
			array_literal(Family::String, &elements).unwrap(),
			r#"{"plain","quote \" brace } comma , slash \\",NULL,"NULL","1.5","true"}"#
		);
		let json_elements = [json!({ "a": "x\"y" }), json!("s"), json!(null)];
		assert_eq!(
			array_literal(Family::Json, &json_elements).unwrap(),
			r#"{"{\"a\":\"x\\\"y\"}","\"s\"",NULL}"#
		);
	}

	#[test]
	fn a_forward_relation_looks_for_the_referenced_row() {
		let (conditions, params) =
			compile("fills", json!({ "order": { "chain": { "equalTo": "EVM-1" } } }));
		assert_eq!(
			conditions,
			vec![
				r#"EXISTS (SELECT 1 FROM "app"."orders" AS sub1 WHERE sub1."id" = t."order_id" AND sub1._block_range @> $2::bigint AND (sub1."chain" = $1))"#
			]
		);
		assert_eq!(params, vec![json!("EVM-1"), json!("9223372036854775807")]);
	}

	#[test]
	fn backward_quantifiers_are_exists_in_three_forms() {
		let (conditions, params) = compile(
			"orders",
			json!({ "fills": {
				"some": { "qty": { "greaterThan": "5" } },
				"every": { "qty": { "lessThan": "9" } },
				"none": { "qty": { "equalTo": "0" } },
			} }),
		);
		// Keys compile in the order they are written: `some`, `every`, `none`.
		assert_eq!(
			conditions,
			vec![concat!(
				r#"((EXISTS (SELECT 1 FROM "app"."fills" AS sub1 WHERE sub1."order_id" = t."id" AND sub1._block_range @> $2::bigint AND (sub1."qty" > $1))) AND "#,
				r#"(NOT EXISTS (SELECT 1 FROM "app"."fills" AS sub2 WHERE sub2."order_id" = t."id" AND sub2._block_range @> $2::bigint AND NOT (sub2."qty" < $3))) AND "#,
				r#"(NOT EXISTS (SELECT 1 FROM "app"."fills" AS sub3 WHERE sub3."order_id" = t."id" AND sub3._block_range @> $2::bigint AND (sub3."qty" = $4))))"#
			)]
		);
		assert_eq!(params.len(), 4);
	}

	#[test]
	fn an_empty_sub_filter_places_no_condition() {
		let (conditions, params) = compile(
			"orders",
			json!({ "fills": { "some": { "and": [] } }, "chain": { "equalTo": "a" } }),
		);
		assert_eq!(conditions, vec![r#"t."chain" = $1"#]);
		assert_eq!(params, vec![json!("a")]);
	}

	#[test]
	fn the_height_is_one_parameter_cast_by_postgres() {
		let filter = json!({ "fills": { "some": { "order": { "chain": { "equalTo": "a" } } } } });
		let (conditions, params) =
			build_filter_sql_at(&filter, "orders", "t", &mut 0, &context(true), Some("300"))
				.unwrap();
		assert_eq!(params, vec![json!("a"), json!("300")]);
		// Both sub-queries read the one parameter.
		assert_eq!(
			conditions[0].matches("_block_range @> $2::bigint").count(),
			2,
			"{conditions:?}"
		);

		// Tables without history are not ranged, and bind no height.
		let (conditions, params) =
			build_filter_sql_at(&filter, "orders", "t", &mut 0, &context(false), Some("300"))
				.unwrap();
		assert_eq!(params, vec![json!("a")]);
		assert!(!conditions[0].contains("_block_range"), "{conditions:?}");
	}

	#[test]
	fn existence_tests_the_related_row_not_the_key() {
		// The key is `note_id`; the test is on the row it points at, at the height.
		let (conditions, params) = compile("fills", json!({ "noteExists": false }));
		assert_eq!(
			conditions,
			vec![
				r#"NOT EXISTS (SELECT 1 FROM "app"."orders" AS sub1 WHERE sub1."id" = t."note_id" AND sub1._block_range @> $1::bigint)"#
			]
		);
		assert_eq!(params.len(), 1);
		// A table without history has no versions to choose among.
		let (conditions, params) = build_filter_sql(
			&json!({ "noteExists": false }),
			"fills",
			"t",
			&mut 0,
			&context(false),
		)
		.unwrap();
		assert_eq!(
			conditions,
			vec![
				r#"NOT EXISTS (SELECT 1 FROM "app"."orders" AS sub1 WHERE sub1."id" = t."note_id")"#
			]
		);
		assert!(params.is_empty());

		let (conditions, params) = compile("orders", json!({ "fillsExist": true }));
		assert_eq!(
			conditions,
			vec![
				r#"EXISTS (SELECT 1 FROM "app"."fills" AS sub1 WHERE sub1."order_id" = t."id" AND sub1._block_range @> $1::bigint)"#
			]
		);
		assert_eq!(params.len(), 1);

		// A required key has no `…Exists` field.
		assert_eq!(
			compile_err("fills", json!({ "orderExists": true })),
			"Unable to resolve filter field 'orderExists'"
		);
	}

	#[test]
	fn aggregates_compare_the_child_rows_at_the_height() {
		let (conditions, params) = compile(
			"orders",
			json!({ "fills": { "aggregates": {
				"filter": { "qty": { "greaterThan": "0" } },
				"distinctCount": { "id": { "greaterThan": "1" } },
				"sum": { "qty": { "equalTo": "9" } },
			} } }),
		);
		// The child rows are those at the height, as for every other relation filter (the plugin
		// matches them by key alone, and counts every version), and `sum` is compared as the
		// number it is.
		assert_eq!(
			conditions,
			vec![
				r#"(SELECT ((count(distinct sub1."id") > $3) AND (coalesce(sum(sub1."qty"), 0) = $4)) FROM (SELECT * FROM "app"."fills" AS sub1 WHERE (sub1."order_id" = t."id") AND sub1._block_range @> $1::bigint AND (sub1."qty" > $2)) AS sub1)"#
			]
		);
		assert_eq!(params, vec![json!("9223372036854775807"), json!("0"), json!("1"), json!("9")]);

		assert_eq!(
			compile_err(
				"orders",
				json!({ "fills": { "aggregates": { "filter": { "qty": { "equalTo": "1" } } } } })
			),
			"'aggregates' filter must specify at least one aggregate: 'sum', 'distinctCount', 'min', 'max', 'average', 'stddevSample', 'stddevPopulation', 'varianceSample' or 'variancePopulation')."
		);
		assert_eq!(
			compile_err("orders", json!({ "fills": { "aggregates": {} } })),
			"Empty objects are forbidden in filter argument input."
		);
		// `price` is a number and `id` is not.
		assert_eq!(
			compile_err(
				"orders",
				json!({ "fills": { "aggregates": { "sum": { "id": { "equalTo": "1" } } } } })
			),
			"Unable to resolve filter field 'id'"
		);
	}

	#[test]
	fn the_parameter_numbering_continues_from_the_offset() {
		let mut offset = 4;
		let (conditions, params) = build_filter_sql(
			&json!({ "chain": { "equalTo": "a" } }),
			"orders",
			"t",
			&mut offset,
			&context(false),
		)
		.unwrap();
		assert_eq!(conditions, vec![r#"t."chain" = $5"#]);
		assert_eq!((offset, params.len()), (5, 1));
	}

	/// The ids of the rows of `items` whose `name` matches `operator: value`, found in the
	/// database.
	async fn named(
		scratch: &crate::schema::testing::Scratch,
		schema: &(async_graphql::dynamic::Schema, std::sync::Arc<crate::config::Config>),
		operator: &str,
		value: &str,
	) -> Vec<String> {
		let query = format!(
			"{{ items(orderBy: ID_ASC, filter: {{ name: {{ {operator}: \"{value}\" }} }}) {{ nodes {{ id }} }} }}"
		);
		let answer = scratch.query(schema, &query).await;
		let nodes = answer["data"]["items"]["nodes"]
			.as_array()
			.unwrap_or_else(|| panic!("{answer}"));
		nodes.iter().map(|n| n["id"].as_str().unwrap().to_string()).collect()
	}

	/// `includes`, `startsWith` and `endsWith` match what they are given, text as it is: `%`, `_`
	/// and the backslash that escapes them. The backslash was left alone, so `\%` was a percent
	/// sign and a pattern that ended in one was a database error.
	#[tokio::test]
	async fn a_backslash_in_a_pattern_is_text() {
		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY, name text); \
			INSERT INTO {s}.items VALUES ('1', 'a\\b'), ('2', 'a%b'), ('3', '100%'), ('4', 'a_b'), \
			  ('5', '\\'), ('6', 'x\\%y'), ('7', 'plain'), ('8', 'ab');";
		let Some(scratch) = Scratch::create("like", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let ids = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect::<Vec<_>>();

		// GraphQL reads `\\` as one backslash.
		assert_eq!(named(&scratch, &schema, "includes", "\\\\").await, ids(&["1", "5", "6"]));
		assert_eq!(named(&scratch, &schema, "includes", "\\\\%").await, ids(&["6"]));
		assert_eq!(named(&scratch, &schema, "endsWith", "\\\\").await, ids(&["5"]));
		assert_eq!(named(&scratch, &schema, "startsWith", "a\\\\").await, ids(&["1"]));
		assert_eq!(named(&scratch, &schema, "includes", "%").await, ids(&["2", "3", "6"]));
		assert_eq!(named(&scratch, &schema, "includes", "_").await, ids(&["4"]));
		scratch.remove().await;
	}

	/// The `aggregates` filter of a relation compares a sum as the number it is: a sum of 10 is
	/// greater than 9. The plugin compares the text it casts the sum to, where `"10" > "9"` is
	/// false.
	#[tokio::test]
	async fn an_aggregates_filter_compares_a_sum_as_a_number() {
		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}.parents (id text PRIMARY KEY); \
			CREATE TABLE {s}.kids (id text PRIMARY KEY, \
			  parent_id text NOT NULL REFERENCES {s}.parents (id), qty int NOT NULL, price numeric); \
			INSERT INTO {s}.parents VALUES ('a'), ('b'), ('c'); \
			INSERT INTO {s}.kids VALUES ('1', 'a', 4, 9.50), ('2', 'a', 6, 0.50), \
			  ('3', 'b', 9, 100), ('4', 'c', 3, 5);";
		let Some(scratch) = Scratch::create("aggfilter", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let parents = |aggregate: &str| {
			let (scratch, schema) = (&scratch, &schema);
			let query = format!(
				"{{ parents(orderBy: ID_ASC, filter: {{ childKids: {{ aggregates: {{ {aggregate} }} }} }}) {{ nodes {{ id }} }} }}"
			);
			async move {
				let answer = scratch.query(schema, &query).await;
				let nodes = answer["data"]["parents"]["nodes"]
					.as_array()
					.unwrap_or_else(|| panic!("{query}: {answer}"));
				nodes.iter().map(|n| n["id"].as_str().unwrap().to_string()).collect::<Vec<_>>()
			}
		};
		// The sums are 10, 9 and 3 (`a`, `b`, `c`).
		assert_eq!(parents(r#"sum: { qty: { greaterThan: "9" } }"#).await, ["a"]);
		assert_eq!(parents(r#"sum: { qty: { lessThan: "9" } }"#).await, ["c"]);
		assert_eq!(parents(r#"sum: { price: { equalTo: "10" } }"#).await, ["a"]);
		assert_eq!(parents(r#"max: { price: { greaterThan: "20" } }"#).await, ["b"]);
		assert_eq!(parents(r#"min: { price: { lessThan: "6" } }"#).await, ["a", "c"]);
		assert_eq!(parents(r#"average: { qty: { greaterThan: "4" } }"#).await, ["a", "b"]);
		scratch.remove().await;
	}
}
