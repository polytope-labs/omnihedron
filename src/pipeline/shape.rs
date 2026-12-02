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

//! Shaping the engine's result into what graphql-js would have produced.

use std::collections::HashSet;

use async_graphql::{
	ErrorExtensions, Name, PathSegment, Pos, Positioned, ServerError, Value, Variables,
	indexmap::IndexMap,
	parser::types::{ExecutableDocument, Selection, SelectionSet},
};

use crate::validation::complexity::is_skipped;

/// The extension key that marks an error as one PostGraphile would have found while it compiled
/// the root field's SQL.
const LOOKAHEAD: &str = "lookahead";

/// Mark `error` as a failure of the *root field* it happened below.
///
/// PostGraphile reads the whole selection ahead and builds one SQL statement for a root field, so
/// an argument it cannot use anywhere inside (a bad cursor on a nested connection, `having`
/// without `groupBy`) fails that root field, not the nested one: the root field is `null` and the
/// error's path is the root field's. Resolvers that run nested fields report such an error
/// through this, and [`lift_to_root`] moves it.
pub fn lookahead(error: async_graphql::Error) -> async_graphql::Error {
	error.extend_with(|_, extensions| extensions.set(LOOKAHEAD, true))
}

/// Move every [`lookahead`] error to its root field: the field becomes `null` (or `data` does,
/// when the root field is non-null), the error takes the field's path and position, and a root
/// field is reported once however many nested fields failed. `root` finds a root field by response
/// key: its position and whether its type is non-null.
pub fn lift_to_root(
	data: &mut Value,
	errors: Vec<ServerError>,
	root: impl Fn(&str) -> Option<(Pos, bool)>,
) -> Vec<ServerError> {
	let mut lifted: Vec<String> = Vec::new();
	let mut kept = Vec::with_capacity(errors.len());
	for mut error in errors {
		let marked = error.extensions.as_mut().is_some_and(|e| {
			let marked = e.get(LOOKAHEAD).is_some();
			e.unset(LOOKAHEAD);
			marked
		});
		let key = match error.path.first() {
			Some(PathSegment::Field(key)) if marked => key.clone(),
			_ => {
				kept.push(error);
				continue;
			},
		};
		if lifted.contains(&key) {
			continue;
		}
		let (pos, non_null) = root(&key).unwrap_or_default();
		match data {
			Value::Object(map) if !non_null => {
				map.insert(Name::new(&key), Value::Null);
			},
			_ => *data = Value::Null,
		}
		error.path = vec![PathSegment::Field(key.clone())];
		error.locations = vec![pos];
		lifted.push(key);
		kept.push(error);
	}
	kept
}

/// The first root field with the response key `key`, in document order and through fragments.
///
/// Recursion follows selection nesting and fragment spreads, bounded by
/// [`crate::validation::guard`].
pub fn root_field<'a>(
	doc: &'a ExecutableDocument,
	set: &'a SelectionSet,
	key: &str,
) -> Option<&'a Positioned<async_graphql::parser::types::Field>> {
	set.items.iter().find_map(|item| match &item.node {
		Selection::Field(f) if f.node.response_key().node == key => Some(f),
		Selection::Field(_) => None,
		Selection::InlineFragment(f) => root_field(doc, &f.node.selection_set.node, key),
		Selection::FragmentSpread(s) => doc
			.fragments
			.get(&s.node.fragment_name.node)
			.and_then(|fragment| root_field(doc, &fragment.node.selection_set.node, key)),
	})
}

/// The root fields the operation selects, in the order graphql-js emits them, and whether any of
/// them is not a meta field.
///
/// This is `collectFields` for the root type: fragments are followed once each, `@skip` /
/// `@include` are evaluated, and fields sharing a response key merge into the first.
pub fn root_keys(
	doc: &ExecutableDocument,
	set: &Positioned<SelectionSet>,
	vars: &Variables,
) -> (Vec<Name>, bool) {
	let mut keys: Vec<Name> = Vec::new();
	let mut real = false;
	let mut visited: HashSet<&Name> = HashSet::new();
	collect(doc, &set.node, vars, &mut keys, &mut real, &mut visited);
	(keys, real)
}

fn collect<'a>(
	doc: &'a ExecutableDocument,
	set: &'a SelectionSet,
	vars: &Variables,
	keys: &mut Vec<Name>,
	real: &mut bool,
	visited: &mut HashSet<&'a Name>,
) {
	for item in &set.items {
		let directives = match &item.node {
			Selection::Field(f) => &f.node.directives,
			Selection::InlineFragment(f) => &f.node.directives,
			Selection::FragmentSpread(f) => &f.node.directives,
		};
		// A directive that cannot be evaluated was reported before execution started.
		if is_skipped(directives, vars).unwrap_or(false) {
			continue;
		}
		match &item.node {
			Selection::Field(f) => {
				let key = f.node.response_key().node.clone();
				if !f.node.name.node.starts_with("__") {
					*real = true;
				}
				if !keys.contains(&key) {
					keys.push(key);
				}
			},
			Selection::InlineFragment(f) =>
				collect(doc, &f.node.selection_set.node, vars, keys, real, visited),
			Selection::FragmentSpread(s) => {
				let name = &s.node.fragment_name.node;
				if let Some(fragment) = doc.fragments.get(name) &&
					visited.insert(name)
				{
					collect(doc, &fragment.node.selection_set.node, vars, keys, real, visited);
				}
			},
		}
	}
}

/// Put the root fields of `data` in query order.
///
/// The engine resolves root fields concurrently and inserts each result as it completes. An
/// operation whose fields are all skipped selects nothing, which graphql-js answers with `{}`
/// where the engine answers `null`.
pub fn order_root(data: &mut Value, keys: &[Name]) {
	match data {
		Value::Object(map) => {
			let mut ordered = IndexMap::with_capacity(map.len());
			for key in keys {
				if let Some(value) = map.shift_remove(key) {
					ordered.insert(key.clone(), value);
				}
			}
			ordered.extend(std::mem::take(map));
			*map = ordered;
		},
		Value::Null if keys.is_empty() => *data = Value::Object(IndexMap::new()),
		_ => {},
	}
}

/// Apply the effect of fields that failed although their type is non-null: graphql-js nulls the
/// object that holds them, or the whole `data` when it is a root field.
///
/// The engine drops such a field's key and keeps going, so the holder is found by the path of the
/// error. An error whose field is still there, with a `null`, belongs to a nullable field that was
/// already handled. A holder that is itself non-null would propagate further; the schema has few of
/// those and the only way to reach one is a failing database, so the null stops at the first
/// holder.
pub fn null_holders(data: &mut Value, errors: &[ServerError]) {
	for error in errors {
		let n = error.path.len();
		if n == 0 || descend(data, &error.path).is_some() {
			continue;
		}
		if n == 1 {
			*data = Value::Null;
		} else if let Some(slot) = descend(data, &error.path[..n - 1]) {
			*slot = Value::Null;
		}
	}
}

/// The value at `path`, if all of it is still there.
fn descend<'a>(data: &'a mut Value, path: &[PathSegment]) -> Option<&'a mut Value> {
	let mut current = data;
	for segment in path {
		current = match (segment, current) {
			(PathSegment::Field(key), Value::Object(map)) => map.get_mut(key.as_str())?,
			(PathSegment::Index(i), Value::List(items)) => items.get_mut(*i)?,
			_ => return None,
		};
	}
	Some(current)
}

#[cfg(test)]
mod tests {
	use async_graphql::{parser::parse_query, value};

	use super::*;

	fn keys(q: &str, vars: Variables) -> (Vec<String>, bool) {
		let doc = parse_query(q).unwrap();
		let (_, op) = doc.operations.iter().next().unwrap();
		let (keys, real) = root_keys(&doc, &op.node.selection_set, &vars);
		(keys.into_iter().map(|k| k.to_string()).collect(), real)
	}

	#[test]
	fn keys_follow_the_query_through_fragments() {
		let q = "{ a: x ...F ... { c: z } b: y } fragment F on Query { d: w a: x2 }";
		assert_eq!(keys(q, Variables::default()).0, ["a", "d", "c", "b"]);
	}

	#[test]
	fn a_fragment_is_followed_once() {
		let q = "{ ...F x ...F } fragment F on Query { f }";
		assert_eq!(keys(q, Variables::default()).0, ["f", "x"]);
	}

	#[test]
	fn skipped_fields_have_no_key() {
		let q = "{ a @skip(if: true) b @include(if: false) c d @include(if: true) }";
		assert_eq!(keys(q, Variables::default()).0, ["c", "d"]);
	}

	#[test]
	fn meta_fields_are_not_real_fields() {
		assert_eq!(
			keys("{ __typename }", Variables::default()),
			(vec!["__typename".into()], false)
		);
		assert!(keys("{ __typename a }", Variables::default()).1);
	}

	#[test]
	fn root_fields_are_reordered() {
		let mut data = value!({ "b": 1, "c": 2, "a": 3 });
		order_root(&mut data, &[Name::new("a"), Name::new("b"), Name::new("c")]);
		assert_eq!(data.to_string(), r#"{a: 3, b: 1, c: 2}"#);
	}

	#[test]
	fn selecting_nothing_gives_an_empty_object() {
		let mut data = Value::Null;
		order_root(&mut data, &[]);
		assert_eq!(data.to_string(), "{}");
	}

	fn error_at(path: Vec<PathSegment>) -> ServerError {
		ServerError { path, ..ServerError::new("boom", None) }
	}

	#[test]
	fn a_non_null_failure_nulls_its_holder() {
		let mut data = value!({ "a": { "nodes": [ { "id": 1 }, { "id": 2 } ] } });
		let path = vec![
			PathSegment::Field("a".into()),
			PathSegment::Field("nodes".into()),
			PathSegment::Index(1),
			PathSegment::Field("name".into()),
		];
		null_holders(&mut data, &[error_at(path)]);
		assert_eq!(data.to_string(), r#"{a: {nodes: [{id: 1}, null]}}"#);
		let mut data = value!({ "a": 1 });
		null_holders(&mut data, &[error_at(vec![PathSegment::Field("b".into())])]);
		assert_eq!(data, Value::Null);
	}

	fn marked(path: Vec<PathSegment>) -> ServerError {
		let mut error = error_at(path);
		let mut extensions = async_graphql::ErrorExtensionValues::default();
		extensions.set(LOOKAHEAD, true);
		error.extensions = Some(extensions);
		error
	}

	#[test]
	fn a_lookahead_error_fails_the_root_field_once() {
		let mut data = value!({ "a": { "x": null, "y": null }, "b": 1 });
		let at = Pos { line: 1, column: 3 };
		let errors = vec![
			marked(vec![PathSegment::Field("a".into()), PathSegment::Field("x".into())]),
			marked(vec![PathSegment::Field("a".into()), PathSegment::Field("y".into())]),
			error_at(vec![PathSegment::Field("b".into())]),
		];
		let errors = lift_to_root(&mut data, errors, |_| Some((at, false)));
		assert_eq!(data.to_string(), "{a: null, b: 1}");
		assert_eq!(errors.len(), 2);
		assert_eq!(errors[0].path, [PathSegment::Field("a".into())]);
		assert_eq!(errors[0].locations, [at]);
		assert!(errors[0].extensions.as_ref().is_none_or(|e| e.get(LOOKAHEAD).is_none()));
	}

	#[test]
	fn a_lookahead_error_under_a_non_null_root_field_nulls_the_data() {
		let mut data = value!({ "a": { "x": null }, "b": 1 });
		let errors =
			vec![marked(vec![PathSegment::Field("a".into()), PathSegment::Field("x".into())])];
		lift_to_root(&mut data, errors, |_| Some((Pos::default(), true)));
		assert_eq!(data, Value::Null);
	}

	#[test]
	fn a_nullable_failure_that_is_already_null_changes_nothing() {
		let mut data = value!({ "a": null, "b": 1 });
		null_holders(&mut data, &[error_at(vec![PathSegment::Field("a".into())])]);
		assert_eq!(data.to_string(), "{a: null, b: 1}");
	}
}
