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

use std::collections::HashMap;

use async_graphql::{
	Name, Positioned, ServerError, Value as GqlValue, Variables,
	parser::types::{
		Directive, ExecutableDocument, Field, FragmentDefinition, OperationType, Selection,
		SelectionSet,
	},
	registry::{MetaType, MetaTypeName, Registry},
};
use serde_json::{Map, Value};

use super::{INTERNAL_SERVER_ERROR, coded, variables::coerce_variable_values};

/// Port of `QueryComplexityPlugin` over `graphql-query-complexity` 0.11 with
/// `simpleEstimator({ defaultComplexity: 1 })`.
///
/// What it counts, as the TypeScript code does:
///
/// - a field costs 1 plus the cost of its sub-selection; `__typename`, `__schema` and `__type` are
///   not in a type's field map and cost nothing, nested fields included;
/// - the fields of one object type add up; on an interface the cost is the largest over its
///   possible types, so `... on A` fragments compete with each other;
/// - `@skip` / `@include` are evaluated with the coerced variables, defaults included;
/// - `first` / `last` do not multiply anything;
/// - with an `operation_name` only that operation counts, otherwise every operation in the document
///   is added up, which is what the TypeScript plugin passes to the library.
///
/// `variables` are the raw JSON variables of the request. They are coerced per operation; when
/// that fails the variables count as absent, exactly as the library falls back to `{}`.
pub fn query_complexity(
	registry: &Registry,
	doc: &ExecutableDocument,
	operation_name: Option<&str>,
	variables: &Map<String, Value>,
) -> Result<usize, ServerError> {
	let mut total = 0usize;
	let mut walker = Walker { registry, fragments: &doc.fragments, vars: Variables::default() };
	let mut last_error = None;
	for (name, op) in doc.operations.iter() {
		if operation_name.is_some_and(|wanted| name.map(Name::as_str) != Some(wanted)) {
			continue;
		}
		walker.vars = coerce_variable_values(registry, &op.node.variable_definitions, variables)
			.unwrap_or_default();
		let root = match op.node.ty {
			OperationType::Query => Some(registry.query_type.as_str()),
			OperationType::Mutation => registry.mutation_type.as_deref(),
			OperationType::Subscription => registry.subscription_type.as_deref(),
		};
		let Some(root) = root else {
			return Err(coded(
				format!("Schema is not configured for {}s.", op.node.ty),
				Some(op.pos),
				INTERNAL_SERVER_ERROR,
			));
		};
		total += walker.node_complexity(&op.node.selection_set.node, root, &mut last_error)?;
	}
	match last_error {
		Some(error) => Err(error),
		None => Ok(total),
	}
}

struct Walker<'a> {
	registry: &'a Registry,
	fragments: &'a HashMap<Name, Positioned<FragmentDefinition>>,
	vars: Variables,
}

/// Complexity added to each possible type name.
type Costs = HashMap<String, usize>;

impl Walker<'_> {
	fn possible_types(&self, ty: &MetaType) -> Vec<String> {
		match ty.possible_types() {
			Some(types) => types.iter().cloned().collect(),
			None => vec![ty.name().to_string()],
		}
	}

	/// `nodeComplexity`. Recursion follows selection nesting and fragment spreads, bounded by
	/// [`super::guard::check_expansion`].
	fn node_complexity(
		&self,
		set: &SelectionSet,
		type_name: &str,
		collected: &mut Option<ServerError>,
	) -> Result<usize, ServerError> {
		let Some(ty) = self.registry.types.get(type_name) else { return Ok(0) };
		let fields = ty.fields();
		let mut costs = Costs::new();
		let own_types = self.possible_types(ty);
		for item in &set.items {
			let directives = match &item.node {
				Selection::Field(f) => &f.node.directives,
				Selection::InlineFragment(f) => &f.node.directives,
				Selection::FragmentSpread(f) => &f.node.directives,
			};
			if is_skipped(directives, &self.vars)? {
				continue;
			}
			match &item.node {
				Selection::Field(f) => {
					// `__typename` & co. are not in the field map: no cost, and not looked into.
					let name = f.node.name.node.as_str();
					let Some(def) = fields
						.filter(|_| !name.starts_with("__"))
						.and_then(|fields| fields.get(name))
					else {
						continue;
					};
					if let Some(error) = self.argument_error(&f.node, def) {
						*collected = Some(error);
						continue;
					}
					let field_type = MetaTypeName::concrete_typename(&def.ty);
					let child = match self.registry.types.get(field_type) {
						Some(t) if t.is_composite() =>
							self.node_complexity(&f.node.selection_set.node, field_type, collected)?,
						_ => 0,
					};
					add(&mut costs, 1 + child, &own_types);
				},
				Selection::FragmentSpread(s) => {
					let Some(fragment) = self.fragments.get(&s.node.fragment_name.node) else {
						continue;
					};
					let on = fragment.node.type_condition.node.on.node.as_str();
					let Some(target) = self.registry.types.get(on).filter(|t| t.is_composite())
					else {
						continue;
					};
					let cost =
						self.node_complexity(&fragment.node.selection_set.node, on, collected)?;
					add(&mut costs, cost, &self.possible_types(target));
				},
				Selection::InlineFragment(f) => {
					let on = f
						.node
						.type_condition
						.as_ref()
						.map(|c| c.node.on.node.as_str())
						.unwrap_or(type_name);
					let Some(target) = self.registry.types.get(on).filter(|t| t.is_composite())
					else {
						continue;
					};
					let cost = self.node_complexity(&f.node.selection_set.node, on, collected)?;
					add(&mut costs, cost, &self.possible_types(target));
				},
			}
		}
		Ok(costs.into_values().max().unwrap_or(0))
	}

	/// The variable-related failures of `getArgumentValues` for a field. Anything else it
	/// checks is already a validation error by the time this runs.
	fn argument_error(
		&self,
		field: &Field,
		def: &async_graphql::registry::MetaField,
	) -> Option<ServerError> {
		for (name, arg_def) in &def.args {
			let Some(arg) = field.get_argument(name) else { continue };
			let non_null = arg_def.ty.ends_with('!');
			let is_null = match arg
				.node
				.clone()
				.into_const_with(|name| self.vars.get(&name).cloned().ok_or(name))
			{
				Err(var) => {
					if arg_def.default_value.is_none() && non_null {
						return Some(coded(
							format!(
								"Argument \"{name}\" of required type \"{}\" was provided the variable \"${var}\" which was not provided a runtime value.",
								arg_def.ty
							),
							Some(arg.pos),
							INTERNAL_SERVER_ERROR,
						));
					}
					continue;
				},
				Ok(value) => value == GqlValue::Null,
			};
			if is_null && non_null {
				return Some(null_argument(name, &arg_def.ty, arg.pos));
			}
		}
		None
	}
}

/// Whether `@skip` / `@include` on a node exclude it. A directive whose `if` cannot be resolved is
/// an error that aborts the whole computation, as `getDirectiveValues` throws.
pub fn is_skipped(
	directives: &[Positioned<Directive>],
	vars: &Variables,
) -> Result<bool, ServerError> {
	let (mut include, mut skip) = (true, false);
	for (name, slot) in [("include", &mut include), ("skip", &mut skip)] {
		// graphql-js looks at the first directive of that name only.
		let Some(directive) = directives.iter().find(|d| d.node.name.node == name) else {
			continue;
		};
		let Some(arg) = directive.node.get_argument("if") else { continue };
		// Variables are replaced by their coerced values; a literal or a variable, null is null.
		let value = match arg
			.node
			.clone()
			.into_const_with(|name| vars.get(&name).cloned().ok_or(name))
		{
			Err(var) => {
				return Err(coded(
					format!(
						"Argument \"if\" of required type \"Boolean!\" was provided the variable \"${var}\" which was not provided a runtime value."
					),
					Some(arg.pos),
					INTERNAL_SERVER_ERROR,
				));
			},
			Ok(GqlValue::Null) => return Err(null_argument("if", "Boolean!", arg.pos)),
			Ok(GqlValue::Boolean(b)) => Some(b),
			Ok(_) => None,
		};
		if let Some(value) = value {
			*slot = value;
		}
	}
	Ok(!include || skip)
}

fn null_argument(name: &str, ty: &str, pos: async_graphql::Pos) -> ServerError {
	coded(
		format!("Argument \"{name}\" of non-null type \"{ty}\" must not be null."),
		Some(pos),
		INTERNAL_SERVER_ERROR,
	)
}

fn add(costs: &mut Costs, cost: usize, types: &[String]) {
	for ty in types {
		*costs.entry(ty.clone()).or_default() += cost;
	}
}

#[cfg(test)]
mod tests {
	use async_graphql::{
		dynamic::{
			Field, FieldFuture, FieldValue, InputValue, Interface, InterfaceField, Object, Schema,
			TypeRef,
		},
		parser::parse_query,
	};
	use serde_json::json;

	use super::*;

	/// `Query { a: A, b(first: Int): B, n: Node, flag(on: Boolean!): Int }`,
	/// `A { x y c: C }`, `B { x }`, `C { z }`, `interface Node { id }` implemented by A and B.
	fn schema() -> Schema {
		let leaf = |name: &str| {
			Field::new(name, TypeRef::named(TypeRef::INT), |_| {
				FieldFuture::new(async { Ok(None::<FieldValue>) })
			})
		};
		let object = |name: &str| {
			Field::new(name, TypeRef::named(name), |_| {
				FieldFuture::new(async { Ok(None::<FieldValue>) })
			})
		};
		Schema::build("Query", None, None)
			.register(
				Interface::new("Node")
					.field(InterfaceField::new("id", TypeRef::named(TypeRef::INT))),
			)
			.register(
				Object::new("A")
					.implement("Node")
					.field(leaf("id"))
					.field(leaf("x"))
					.field(leaf("y"))
					.field(object("C")),
			)
			.register(Object::new("B").implement("Node").field(leaf("id")).field(leaf("x")))
			.register(Object::new("C").field(leaf("z")))
			.register(
				Object::new("Query")
					.field(Field::new("a", TypeRef::named("A"), |_| {
						FieldFuture::new(async { Ok(None::<FieldValue>) })
					}))
					.field(
						Field::new("b", TypeRef::named("B"), |_| {
							FieldFuture::new(async { Ok(None::<FieldValue>) })
						})
						.argument(InputValue::new("first", TypeRef::named(TypeRef::INT))),
					)
					.field(Field::new("n", TypeRef::named("Node"), |_| {
						FieldFuture::new(async { Ok(None::<FieldValue>) })
					}))
					.field(
						Field::new("flag", TypeRef::named(TypeRef::INT), |_| {
							FieldFuture::new(async { Ok(None::<FieldValue>) })
						})
						.argument(InputValue::new("on", TypeRef::named_nn(TypeRef::BOOLEAN))),
					),
			)
			.finish()
			.unwrap()
	}

	fn cost(q: &str) -> usize {
		cost_with(q, None, json!({})).unwrap()
	}

	fn cost_with(q: &str, op: Option<&str>, vars: Value) -> Result<usize, String> {
		let Value::Object(vars) = vars else { panic!() };
		query_complexity(schema().registry(), &parse_query(q).unwrap(), op, &vars)
			.map_err(|e| e.message)
	}

	#[test]
	fn every_field_costs_one() {
		assert_eq!(cost("{ a { x y } }"), 3);
		assert_eq!(cost("{ a { x C { z } } b { x } }"), 6);
	}

	#[test]
	fn first_does_not_multiply() {
		assert_eq!(cost("{ b(first: 1000) { x } }"), 2);
	}

	#[test]
	fn meta_fields_are_free() {
		assert_eq!(cost("{ __typename }"), 0);
		assert_eq!(cost("{ __schema { types { name fields { name } } } }"), 0);
		assert_eq!(cost("{ a { __typename x } }"), 2);
	}

	#[test]
	fn named_fragments_and_inline_fragments_add_to_their_type() {
		assert_eq!(cost("{ a { ...F } } fragment F on A { x y }"), 3);
		assert_eq!(cost("{ a { ... on A { x y } } }"), 3);
		assert_eq!(cost("{ a { ... { x y } } }"), 3);
	}

	#[test]
	fn interface_takes_the_largest_possible_type() {
		// n(1) + max(A: id(1) + x y(2) = 3, B: id(1) + x(1) = 2) = 1 + 3
		assert_eq!(cost("{ n { id ... on A { x y } ... on B { x } } }"), 4);
		// Fields on the interface itself add to every possible type.
		assert_eq!(cost("{ n { id id } }"), 3);
	}

	#[test]
	fn only_the_selected_operation_counts() {
		let q = "query A { a { x } } query B { b { x } a { x y } }";
		assert_eq!(cost_with(q, Some("A"), json!({})).unwrap(), 2);
		assert_eq!(cost_with(q, Some("B"), json!({})).unwrap(), 5);
		assert_eq!(cost_with(q, None, json!({})).unwrap(), 7);
		assert_eq!(cost_with(q, Some("nope"), json!({})).unwrap(), 0);
	}

	#[test]
	fn skip_and_include_use_variables_and_their_defaults() {
		let q = "query($s: Boolean!) { a @skip(if: $s) { x y } b { x } }";
		assert_eq!(cost_with(q, None, json!({"s": true})).unwrap(), 2);
		assert_eq!(cost_with(q, None, json!({"s": false})).unwrap(), 5);
		let d = "query($w: Boolean = false) { a @include(if: $w) { x } b { x } }";
		assert_eq!(cost_with(d, None, json!({})).unwrap(), 2);
		assert_eq!(cost_with(d, None, json!({"w": true})).unwrap(), 4);
		assert_eq!(cost("{ a @skip(if: true) { x } b @include(if: true) { x } }"), 2);
	}

	#[test]
	fn a_missing_directive_variable_is_an_error() {
		let q = "query($w: Boolean!) { a @include(if: $w) { x } }";
		assert!(
			cost_with(q, None, json!({}))
				.unwrap_err()
				.contains("was provided the variable \"$w\"")
		);
		// A variable that fails coercion counts as absent, which is the same error.
		assert!(cost_with(q, None, json!({"w": "true"})).is_err());
	}

	#[test]
	fn null_for_a_required_argument_is_an_error() {
		let q = "query($on: Boolean) { flag(on: $on) }";
		assert_eq!(
			cost_with(q, None, json!({"on": null})).unwrap_err(),
			"Argument \"on\" of non-null type \"Boolean!\" must not be null."
		);
	}

	#[test]
	fn mutation_without_a_root_type_is_an_error() {
		assert_eq!(
			cost_with("mutation { x }", None, json!({})).unwrap_err(),
			"Schema is not configured for mutations."
		);
	}
}
