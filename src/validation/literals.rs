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

//! `Int` literals outside 32 bits, which graphql-js rejects when it validates a document and the
//! engine accepts.

use async_graphql::{
	ServerError, Value,
	parser::types::{ExecutableDocument, Selection, SelectionSet},
	registry::{MetaType, MetaTypeName, Registry},
};

use super::coded;

/// Reject the first argument literal, or default value of a variable, that is an integer too
/// large for a GraphQL `Int`.
///
/// Walks every operation and every fragment definition once, looking at each field's arguments
/// against the argument's declared type, through lists and input objects. Variables are not
/// literals; their values are checked when the variables are coerced. The default of a variable
/// is a literal, and is the variable's value when none is sent.
pub fn check_int_literals(
	registry: &Registry,
	doc: &ExecutableDocument,
) -> Result<(), ServerError> {
	for (_, op) in doc.operations.iter() {
		for def in &op.node.variable_definitions {
			if let Some(default) = &def.node.default_value {
				check_value(registry, &default.node, &def.node.var_type.node.to_string())?;
			}
		}
		walk(registry, &op.node.selection_set.node, &registry.query_type)?;
	}
	for fragment in doc.fragments.values() {
		let on = fragment.node.type_condition.node.on.node.as_str();
		walk(registry, &fragment.node.selection_set.node, on)?;
	}
	Ok(())
}

/// Recursion follows selection nesting, bounded by [`super::guard`].
fn walk(registry: &Registry, set: &SelectionSet, type_name: &str) -> Result<(), ServerError> {
	let fields = registry.types.get(type_name).and_then(MetaType::fields);
	for item in &set.items {
		match &item.node {
			Selection::Field(f) => {
				let Some(def) = fields.and_then(|fields| fields.get(f.node.name.node.as_str()))
				else {
					continue;
				};
				for (name, value) in &f.node.arguments {
					let Some(arg) = def.args.get(name.node.as_str()) else { continue };
					let literal = value.node.clone().into_const_with(|_| Ok::<_, ()>(Value::Null));
					if let Ok(literal) = literal {
						check_value(registry, &literal, &arg.ty)?;
					}
				}
				walk(
					registry,
					&f.node.selection_set.node,
					MetaTypeName::concrete_typename(&def.ty),
				)?;
			},
			Selection::InlineFragment(f) => {
				let on = f.node.type_condition.as_ref().map(|c| c.node.on.node.as_str());
				walk(registry, &f.node.selection_set.node, on.unwrap_or(type_name))?;
			},
			Selection::FragmentSpread(_) => {},
		}
	}
	Ok(())
}

fn check_value(registry: &Registry, value: &Value, ty: &str) -> Result<(), ServerError> {
	match (MetaTypeName::create(ty), value) {
		(MetaTypeName::NonNull(inner), _) => check_value(registry, value, inner),
		(MetaTypeName::List(inner), Value::List(items)) =>
			items.iter().try_for_each(|item| check_value(registry, item, inner)),
		(MetaTypeName::List(inner), single) => check_value(registry, single, inner),
		(MetaTypeName::Named("Int"), Value::Number(n)) => {
			let outside = match n.as_i64() {
				Some(i) => i32::try_from(i).is_err(),
				None => n.is_u64(),
			};
			if outside {
				Err(coded(
					format!("Int cannot represent non 32-bit signed integer value: {n}"),
					None,
					"GRAPHQL_VALIDATION_FAILED",
				))
			} else {
				Ok(())
			}
		},
		(MetaTypeName::Named(name), Value::Object(fields)) => {
			let Some(MetaType::InputObject { input_fields, .. }) = registry.types.get(name) else {
				return Ok(());
			};
			for (key, value) in fields {
				if let Some(field) = input_fields.get(key.as_str()) {
					check_value(registry, value, &field.ty)?;
				}
			}
			Ok(())
		},
		_ => Ok(()),
	}
}

#[cfg(test)]
mod tests {
	use async_graphql::{
		dynamic::{
			Field, FieldFuture, FieldValue, InputObject, InputValue, Object, Schema, TypeRef,
		},
		parser::parse_query,
	};

	use super::*;

	fn schema() -> Schema {
		Schema::build("Query", None, None)
			.register(
				InputObject::new("F")
					.field(InputValue::new("n", TypeRef::named_list(TypeRef::INT))),
			)
			.register(
				Object::new("Query").field(
					Field::new("f", TypeRef::named(TypeRef::INT), |_| {
						FieldFuture::new(async { Ok(None::<FieldValue>) })
					})
					.argument(InputValue::new("first", TypeRef::named(TypeRef::INT)))
					.argument(InputValue::new("filter", TypeRef::named("F"))),
				),
			)
			.finish()
			.unwrap()
	}

	fn check(q: &str) -> Result<(), String> {
		check_int_literals(schema().registry(), &parse_query(q).unwrap()).map_err(|e| e.message)
	}

	#[test]
	fn the_32_bit_edges() {
		assert!(check("{ f(first: 2147483647) }").is_ok());
		assert!(check("{ f(first: -2147483648) }").is_ok());
		assert_eq!(
			check("{ f(first: 2147483648) }").unwrap_err(),
			"Int cannot represent non 32-bit signed integer value: 2147483648"
		);
		assert!(check("{ f(first: -2147483649) }").is_err());
	}

	#[test]
	fn nested_in_lists_and_input_objects() {
		assert!(check("{ f(filter: { n: [1, 99999999999] }) }").is_err());
		assert!(check("{ f(filter: { n: 99999999999 }) }").is_err());
		assert!(check("{ f(filter: { n: [1, 2] }) }").is_ok());
	}

	#[test]
	fn variables_and_fragments_are_walked_too() {
		assert!(check("query($v: Int) { f(first: $v) }").is_ok());
		assert!(check("{ ...F } fragment F on Query { f(first: 4294967296) }").is_err());
	}

	/// A default is a literal of the document, and the value the variable has when none is sent.
	#[test]
	fn the_default_of_a_variable_is_checked_like_a_sent_value() {
		assert!(check("query($v: Int = 2147483647) { f(first: $v) }").is_ok());
		assert!(check("query($v: Int = -2147483648) { f(first: $v) }").is_ok());
		for default in [
			"query($v: Int = 9223372036854775807) { f(first: $v) }",
			"query($v: Int = 2147483648) { f(first: $v) }",
			"query($v: [Int] = [1, 99999999999]) { f(first: $v) }",
			"query($v: [Int!]! = [99999999999]) { f(first: $v) }",
			"query($v: F = { n: [1, 99999999999] }) { f(filter: $v) }",
			"query A { f } query B($v: Int = 4294967296) { f(first: $v) }",
		] {
			assert_eq!(
				check(default).unwrap_err().split(':').next(),
				Some("Int cannot represent non 32-bit signed integer value"),
				"{default}"
			);
		}
	}
}
