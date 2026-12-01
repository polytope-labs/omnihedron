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

//! Port of graphql-js `getVariableValues` / `coerceInputValue` (v15), which the TypeScript
//! service runs when it executes an operation.
//!
//! The GraphQL engine used here validates variable values too, but with its own rules and
//! wording. Coercing first gives the TypeScript behaviour where a client can see it:
//!
//! - an `Int` must be a 32-bit integer, and `1.0` is a fine `Int`;
//! - a variable that is not sent takes its declared default, so `@include(if: $v)` sees it;
//! - a single value is accepted where a list is expected;
//! - the error is `BAD_USER_INPUT` and names the variable.

use std::fmt::Write;

use async_graphql::{
	Name, Positioned, ServerError, Value as GqlValue, Variables,
	parser::types::VariableDefinition,
	registry::{MetaType, MetaTypeName, Registry},
};
use serde_json::{Map, Value};

use super::coded;

const BAD_USER_INPUT: &str = "BAD_USER_INPUT";

/// Coerce the request's variables against the operation's variable definitions.
///
/// On success the result holds every variable that was sent or has a default, with sent values
/// normalised the way graphql-js does. On failure it holds one error per problem.
pub fn coerce_variable_values(
	registry: &Registry,
	defs: &[Positioned<VariableDefinition>],
	input: &Map<String, Value>,
) -> Result<Variables, Vec<ServerError>> {
	let mut coerced = Variables::default();
	let mut errors = Vec::new();
	for def in defs {
		let name = def.node.name.node.as_str();
		let ty = def.node.var_type.node.to_string();
		let Some(base) = registry.types.get(MetaTypeName::concrete_typename(&ty)) else {
			errors.push(coded(
				format!(
					"Variable \"${name}\" expected value of type \"{ty}\" which cannot be used as an input type."
				),
				Some(def.pos),
				BAD_USER_INPUT,
			));
			continue;
		};
		if !base.is_input() {
			errors.push(coded(
				format!(
					"Variable \"${name}\" expected value of type \"{ty}\" which cannot be used as an input type."
				),
				Some(def.pos),
				BAD_USER_INPUT,
			));
			continue;
		}
		let Some(value) = input.get(name) else {
			if let Some(default) = &def.node.default_value {
				coerced.insert(Name::new(name), default.node.clone());
			} else if !def.node.var_type.node.nullable {
				errors.push(coded(
					format!("Variable \"${name}\" of required type \"{ty}\" was not provided."),
					Some(def.pos),
					BAD_USER_INPUT,
				));
			}
			continue;
		};
		if value.is_null() && !def.node.var_type.node.nullable {
			errors.push(coded(
				format!("Variable \"${name}\" of non-null type \"{ty}\" must not be null."),
				Some(def.pos),
				BAD_USER_INPUT,
			));
			continue;
		}
		let mut path = Vec::new();
		let before = errors.len();
		let result = coerce(registry, value, &ty, &mut path, &mut |path, invalid, message| {
			let mut text = format!("Variable \"${name}\" got invalid value {}", inspect(invalid));
			if !path.is_empty() {
				let _ = write!(text, " at \"{name}{}\"", print_path(path));
			}
			errors.push(coded(format!("{text}; {message}"), Some(def.pos), BAD_USER_INPUT));
		});
		if errors.len() == before {
			if let Some(result) = result {
				coerced.insert(Name::new(name), result);
			}
		}
	}
	if errors.is_empty() { Ok(coerced) } else { Err(errors) }
}

/// A step from a value into one of its parts, for error paths.
#[derive(Clone)]
enum Step {
	Field(String),
	Index(usize),
}

fn print_path(path: &[Step]) -> String {
	path.iter()
		.map(|s| match s {
			Step::Field(f) => format!(".{f}"),
			Step::Index(i) => format!("[{i}]"),
		})
		.collect()
}

type OnError<'a> = dyn FnMut(&[Step], &Value, String) + 'a;

/// `coerceInputValue`. Returns `None` after reporting through `on_error`.
fn coerce(
	registry: &Registry,
	value: &Value,
	ty: &str,
	path: &mut Vec<Step>,
	on_error: &mut OnError<'_>,
) -> Option<GqlValue> {
	let parsed = MetaTypeName::create(ty);
	if let MetaTypeName::NonNull(inner) = parsed {
		if value.is_null() {
			on_error(path, value, format!("Expected non-nullable type \"{ty}\" not to be null."));
			return None;
		}
		return coerce(registry, value, inner, path, on_error);
	}
	if value.is_null() {
		return Some(GqlValue::Null);
	}
	match parsed {
		MetaTypeName::List(item) => {
			// Lists accept a non-list value as a list of one.
			let one = std::slice::from_ref(value);
			let (items, indexed) = match value {
				Value::Array(items) => (items.as_slice(), true),
				_ => (one, false),
			};
			let mut list = Vec::with_capacity(items.len());
			let mut ok = true;
			for (i, element) in items.iter().enumerate() {
				if indexed {
					path.push(Step::Index(i));
				}
				match coerce(registry, element, item, path, on_error) {
					Some(v) => list.push(v),
					None => ok = false,
				}
				if indexed {
					path.pop();
				}
			}
			ok.then_some(GqlValue::List(list))
		},
		MetaTypeName::Named(name) => match registry.types.get(name)? {
			MetaType::InputObject { input_fields, .. } => {
				let Value::Object(object) = value else {
					on_error(path, value, format!("Expected type \"{name}\" to be an object."));
					return None;
				};
				let mut out = async_graphql::indexmap::IndexMap::new();
				let mut ok = true;
				for (field, def) in input_fields {
					match object.get(field) {
						None =>
							if def.default_value.is_none() && def.ty.ends_with('!') {
								on_error(
									path,
									value,
									format!(
										"Field \"{field}\" of required type \"{}\" was not provided.",
										def.ty
									),
								);
								ok = false;
							},
						Some(v) => {
							path.push(Step::Field(field.clone()));
							match coerce(registry, v, &def.ty, path, on_error) {
								Some(v) => {
									out.insert(Name::new(field), v);
								},
								None => ok = false,
							}
							path.pop();
						},
					}
				}
				for key in object.keys() {
					if !input_fields.contains_key(key) {
						let known: Vec<&str> = input_fields.keys().map(String::as_str).collect();
						on_error(
							path,
							value,
							format!(
								"Field \"{key}\" is not defined by type \"{name}\".{}",
								did_you_mean(key, &known)
							),
						);
						ok = false;
					}
				}
				ok.then_some(GqlValue::Object(out))
			},
			MetaType::Enum { enum_values, .. } => {
				let Value::String(s) = value else {
					on_error(
						path,
						value,
						format!(
							"Enum \"{name}\" cannot represent non-string value: {}.",
							inspect(value)
						),
					);
					return None;
				};
				if enum_values.contains_key(s.as_str()) {
					Some(GqlValue::String(s.clone()))
				} else {
					let known: Vec<&str> = enum_values.keys().map(String::as_str).collect();
					on_error(
						path,
						value,
						format!(
							"Value \"{s}\" does not exist in \"{name}\" enum.{}",
							did_you_mean(s, &known)
						),
					);
					None
				}
			},
			MetaType::Scalar { .. } => match parse_scalar(name, value) {
				Ok(v) => Some(v),
				Err(message) => {
					on_error(path, value, message);
					None
				},
			},
			_ => None,
		},
		MetaTypeName::NonNull(_) => unreachable!("handled above"),
	}
}

/// `parseValue` of the built-in scalars. Every other scalar takes any JSON value, as the custom
/// scalars of the TypeScript schema do.
fn parse_scalar(name: &str, value: &Value) -> Result<GqlValue, String> {
	let json = || GqlValue::from_json(value.clone()).unwrap_or(GqlValue::Null);
	match name {
		"Int" => match value {
			Value::Number(n) => {
				let f =
					n.as_f64().filter(|f| f.is_finite() && f.fract() == 0.0).ok_or_else(|| {
						format!("Int cannot represent non-integer value: {}", inspect(value))
					})?;
				if (i32::MIN as f64..=i32::MAX as f64).contains(&f) {
					Ok(GqlValue::from(f as i64))
				} else {
					Err(format!(
						"Int cannot represent non 32-bit signed integer value: {}",
						inspect(value)
					))
				}
			},
			_ => Err(format!("Int cannot represent non-integer value: {}", inspect(value))),
		},
		"Float" => match value {
			Value::Number(_) => Ok(json()),
			_ => Err(format!("Float cannot represent non numeric value: {}", inspect(value))),
		},
		"String" => match value {
			Value::String(_) => Ok(json()),
			_ => Err(format!("String cannot represent a non string value: {}", inspect(value))),
		},
		"Boolean" => match value {
			Value::Bool(_) => Ok(json()),
			_ => Err(format!("Boolean cannot represent a non boolean value: {}", inspect(value))),
		},
		"ID" => match value {
			Value::String(_) => Ok(json()),
			Value::Number(n) if n.as_f64().is_some_and(|f| f.is_finite() && f.fract() == 0.0) =>
				Ok(GqlValue::String(js_number(n.as_f64().unwrap_or_default()))),
			_ => Err(format!("ID cannot represent value: {}", inspect(value))),
		},
		_ => Ok(json()),
	}
}

/// graphql-js `didYouMean(suggestionList(input, options))`, without the ranking: the options
/// within a small edit distance, in the order they are declared.
fn did_you_mean(input: &str, options: &[&str]) -> String {
	let threshold = (input.chars().count() as f64 * 0.4).floor() as usize + 1;
	let found: Vec<String> = options
		.iter()
		.filter(|o| edit_distance(&o.to_lowercase(), &input.to_lowercase()) <= threshold)
		.take(5)
		.map(|o| format!("\"{o}\""))
		.collect();
	match found.as_slice() {
		[] => String::new(),
		[one] => format!(" Did you mean {one}?"),
		[init @ .., last] => format!(" Did you mean {} or {last}?", init.join(", ")),
	}
}

fn edit_distance(a: &str, b: &str) -> usize {
	let b: Vec<char> = b.chars().collect();
	let mut previous: Vec<usize> = (0..=b.len()).collect();
	for (i, ca) in a.chars().enumerate() {
		let mut row = vec![i + 1];
		for (j, cb) in b.iter().enumerate() {
			let cost = usize::from(ca != *cb);
			row.push((previous[j] + cost).min(previous[j + 1] + 1).min(row[j] + 1));
		}
		previous = row;
	}
	previous[b.len()]
}

/// A number the way JavaScript prints it.
pub fn js_number(f: f64) -> String {
	if f.fract() == 0.0 && f.abs() < 1e21 { format!("{}", f as i128) } else { format!("{f}") }
}

/// graphql-js `inspect`: how a value is quoted in an error message.
pub fn inspect(value: &Value) -> String {
	inspect_at(value, 0)
}

fn inspect_at(value: &Value, depth: usize) -> String {
	match value {
		Value::Null => "null".into(),
		Value::Bool(b) => b.to_string(),
		Value::Number(n) => js_number(n.as_f64().unwrap_or_default()),
		Value::String(s) => serde_json::to_string(s).unwrap_or_default(),
		Value::Array(items) => {
			if items.is_empty() {
				return "[]".into();
			}
			if depth > 2 {
				return "[Array]".into();
			}
			let mut parts: Vec<String> =
				items.iter().take(10).map(|v| inspect_at(v, depth + 1)).collect();
			match items.len().saturating_sub(10) {
				0 => {},
				1 => parts.push("... 1 more item".into()),
				n => parts.push(format!("... {n} more items")),
			}
			format!("[{}]", parts.join(", "))
		},
		Value::Object(map) => {
			if map.is_empty() {
				return "{}".into();
			}
			if depth > 2 {
				return "[Object]".into();
			}
			let parts: Vec<String> =
				map.iter().map(|(k, v)| format!("{k}: {}", inspect_at(v, depth + 1))).collect();
			format!("{{ {} }}", parts.join(", "))
		},
	}
}

#[cfg(test)]
mod tests {
	use async_graphql::{
		dynamic::{
			Enum, Field, FieldFuture, FieldValue, InputObject, InputValue, Object, Scalar, Schema,
			TypeRef,
		},
		parser::{parse_query, types::DocumentOperations},
	};
	use serde_json::json;

	use super::*;

	/// Schema with `input F { n: Int!, tags: [String!], sub: F }` and `enum E { A B }`.
	fn schema() -> Schema {
		Schema::build("Query", None, None)
			.register(Scalar::new("BigInt"))
			.register(
				InputObject::new("F")
					.field(InputValue::new("n", TypeRef::named_nn(TypeRef::INT)))
					.field(InputValue::new("tags", TypeRef::named_nn_list(TypeRef::STRING)))
					.field(InputValue::new("sub", TypeRef::named("F"))),
			)
			.register(Enum::new("E").item("A").item("B"))
			.register(Object::new("Query").field(Field::new(
				"f",
				TypeRef::named(TypeRef::INT),
				|_| FieldFuture::new(async { Ok(None::<FieldValue>) }),
			)))
			.finish()
			.unwrap()
	}

	fn run(defs: &str, input: Value) -> Result<Vec<(String, String)>, Vec<String>> {
		let doc = parse_query(format!("query {defs} {{ __typename }}")).unwrap();
		let DocumentOperations::Multiple(ops) = &doc.operations else { panic!() };
		let op = ops.values().next().unwrap();
		let Value::Object(map) = input else { panic!() };
		coerce_variable_values(schema().registry(), &op.node.variable_definitions, &map)
			.map(|v| v.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect())
			.map_err(|e| e.into_iter().map(|e| e.message).collect())
	}

	#[test]
	fn whole_float_is_an_int() {
		let raw: Value = serde_json::from_str(r#"{"f": 2.0}"#).unwrap();
		assert_eq!(run("Q($f: Int)", raw).unwrap(), [("f".to_string(), "2".to_string())]);
	}

	#[test]
	fn int_outside_32_bits_is_rejected() {
		let errors = run("Q($f: Int)", json!({"f": 99999999999_i64})).unwrap_err();
		assert_eq!(
			errors,
			[
				"Variable \"$f\" got invalid value 99999999999; Int cannot represent non 32-bit signed integer value: 99999999999"
			]
		);
		assert!(run("Q($f: Int)", json!({"f": 2147483647})).is_ok());
		assert!(run("Q($f: Int)", json!({"f": -2147483648_i64})).is_ok());
		assert!(run("Q($f: Int)", json!({"f": 2147483648_i64})).is_err());
	}

	#[test]
	fn non_integers_are_rejected_with_the_graphql_js_wording() {
		for (input, shown) in
			[(json!("abc"), "\"abc\""), (json!(1.5), "1.5"), (json!(true), "true")]
		{
			let errors = run("Q($f: Int)", json!({ "f": input })).unwrap_err();
			assert_eq!(
				errors,
				[format!(
					"Variable \"$f\" got invalid value {shown}; Int cannot represent non-integer value: {shown}"
				)]
			);
		}
	}

	#[test]
	fn defaults_fill_in_missing_variables() {
		assert_eq!(
			run("Q($w: Boolean = true)", json!({})).unwrap(),
			[("w".to_string(), "true".to_string())]
		);
		assert_eq!(
			run("Q($w: Boolean = true)", json!({"w": null})).unwrap(),
			[("w".to_string(), "null".to_string())]
		);
	}

	#[test]
	fn missing_and_null_required_variables() {
		assert_eq!(
			run("Q($f: Int!)", json!({})).unwrap_err(),
			["Variable \"$f\" of required type \"Int!\" was not provided."]
		);
		assert_eq!(
			run("Q($f: Int!)", json!({"f": null})).unwrap_err(),
			["Variable \"$f\" of non-null type \"Int!\" must not be null."]
		);
	}

	#[test]
	fn a_single_value_is_a_list_of_one() {
		assert_eq!(
			run("Q($t: [String!])", json!({"t": "x"})).unwrap(),
			[("t".to_string(), "[\"x\"]".to_string())]
		);
	}

	#[test]
	fn nested_errors_carry_a_path() {
		let errors = run("Q($f: F)", json!({"f": {"n": 1, "tags": ["a", 2]}})).unwrap_err();
		assert_eq!(
			errors,
			[
				"Variable \"$f\" got invalid value 2 at \"f.tags[1]\"; String cannot represent a non string value: 2"
			]
		);
	}

	#[test]
	fn input_objects_check_required_and_unknown_fields() {
		assert_eq!(
			run("Q($f: F)", json!({"f": {}})).unwrap_err(),
			[
				"Variable \"$f\" got invalid value {}; Field \"n\" of required type \"Int!\" was not provided."
			]
		);
		let errors = run("Q($f: F)", json!({"f": {"n": 1, "nope": 1}})).unwrap_err();
		assert!(errors[0].contains("Field \"nope\" is not defined by type \"F\"."), "{errors:?}");
	}

	#[test]
	fn enums_take_member_names() {
		assert!(run("Q($e: E)", json!({"e": "A"})).is_ok());
		let errors = run("Q($e: E)", json!({"e": "C"})).unwrap_err();
		assert!(errors[0].contains("Value \"C\" does not exist in \"E\" enum."), "{errors:?}");
		assert!(run("Q($e: E)", json!({"e": 1})).is_err());
	}

	#[test]
	fn extra_variables_are_ignored() {
		assert!(run("Q($f: Int)", json!({"f": 1, "zz": 2})).is_ok());
	}

	#[test]
	fn inspect_matches_graphql_js() {
		assert_eq!(inspect(&json!({"a": [1, "x"], "b": null})), "{ a: [1, \"x\"], b: null }");
		assert_eq!(inspect(&json!([[[[1]]]])), "[[[[Array]]]]");
		assert_eq!(inspect(&json!(1e10)), "10000000000");
	}
}
