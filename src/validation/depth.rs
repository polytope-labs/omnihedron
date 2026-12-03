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
	Name, Pos, Positioned, ServerError,
	parser::types::{ExecutableDocument, FragmentDefinition, Selection, SelectionSet},
};

use super::{INTERNAL_SERVER_ERROR, coded};

/// Port of `QueryDepthLimitPlugin`: reject the document when any field sits below more than
/// `max_depth` ancestor fields.
///
/// Root fields have depth 0. Fragments and inline fragments add nothing, `__typename` counts like
/// any other leaf, and every operation in the document is checked whichever one runs, except an
/// introspection query: one named `IntrospectionQuery` that selects nothing but `__schema`,
/// `__type` and `__typename`. The plugin skips any operation with that name, which lets a client
/// name a query for the data after it and have no depth limit at all.
pub fn validate_depth(doc: &ExecutableDocument, max_depth: usize) -> Result<(), ServerError> {
	for (name, op) in doc.operations.iter() {
		if name.map(|n| n.as_str()) == Some("IntrospectionQuery") &&
			only_meta_fields(&op.node.selection_set.node, &doc.fragments)
		{
			continue;
		}
		if let Some(pos) = too_deep(&op.node.selection_set.node, &doc.fragments, 0, max_depth) {
			return Err(coded(
				format!("Query is too deep. Maximum depth allowed is {max_depth}."),
				Some(pos),
				INTERNAL_SERVER_ERROR,
			));
		}
	}
	Ok(())
}

/// Whether `set`, fragments followed, selects nothing but `__schema`, `__type` and `__typename`.
///
/// Recursion follows selection nesting and fragment chains, both bounded by
/// [`super::guard::check_expansion`].
fn only_meta_fields(
	set: &SelectionSet,
	fragments: &HashMap<Name, Positioned<FragmentDefinition>>,
) -> bool {
	set.items.iter().all(|item| match &item.node {
		Selection::Field(f) =>
			matches!(f.node.name.node.as_str(), "__schema" | "__type" | "__typename"),
		Selection::InlineFragment(f) => only_meta_fields(&f.node.selection_set.node, fragments),
		Selection::FragmentSpread(s) => fragments
			.get(&s.node.fragment_name.node)
			.is_some_and(|f| only_meta_fields(&f.node.selection_set.node, fragments)),
	})
}

/// Position of the first selection, in document order, that is deeper than `max`.
///
/// Recursion follows selection nesting and fragment chains, both bounded by
/// [`super::guard::check_expansion`].
fn too_deep(
	set: &SelectionSet,
	fragments: &HashMap<Name, Positioned<FragmentDefinition>>,
	depth: usize,
	max: usize,
) -> Option<Pos> {
	for item in &set.items {
		if depth > max {
			return Some(item.pos);
		}
		let found = match &item.node {
			Selection::Field(f) => too_deep(&f.node.selection_set.node, fragments, depth + 1, max),
			Selection::InlineFragment(f) =>
				too_deep(&f.node.selection_set.node, fragments, depth, max),
			Selection::FragmentSpread(s) => fragments
				.get(&s.node.fragment_name.node)
				.and_then(|f| too_deep(&f.node.selection_set.node, fragments, depth, max)),
		};
		if found.is_some() {
			return found;
		}
	}
	None
}

#[cfg(test)]
mod tests {
	use async_graphql::parser::parse_query;

	use super::*;

	fn depth_ok(q: &str, max: usize) -> bool {
		validate_depth(&parse_query(q).unwrap(), max).is_ok()
	}

	#[test]
	fn root_fields_have_depth_zero() {
		// items=0, nodes=1, id=2
		let q = "{ items { nodes { id } } }";
		assert!(depth_ok(q, 2));
		assert!(!depth_ok(q, 1));
	}

	#[test]
	fn one_below_the_limit_and_one_above() {
		let q = "{ a { b { c { d } } } }";
		assert!(depth_ok(q, 3));
		assert!(!depth_ok(q, 2));
	}

	#[test]
	fn fragments_and_inline_fragments_add_no_depth() {
		let q = "{ a { ...F ... on T { c } } } fragment F on T { b }";
		assert!(depth_ok(q, 1));
		assert!(!depth_ok(q, 0));
	}

	#[test]
	fn typename_counts_like_any_leaf() {
		assert!(!depth_ok("{ a { b { __typename } } }", 1));
		assert!(depth_ok("{ a { b { __typename } } }", 2));
	}

	#[test]
	fn every_operation_is_checked() {
		assert!(!depth_ok("query A { a } query B { a { b { c } } }", 1));
	}

	#[test]
	fn introspection_query_is_exempt_by_name() {
		assert!(depth_ok("query IntrospectionQuery { __schema { types { name } } }", 0));
		assert!(!depth_ok("query Other { __schema { types { name } } }", 0));
	}

	/// The name alone is not enough: the operation must be introspection.
	#[test]
	fn only_introspection_is_exempt() {
		// What a client's introspection query looks like, through fragments.
		let q = "query IntrospectionQuery { __schema { types { ...F } } } \
		         fragment F on __Type { name fields { name type { ofType { name } } } }";
		assert!(depth_ok(q, 0));
		assert!(depth_ok(
			"query IntrospectionQuery { __type(name: \"A\") { name } __typename }",
			0
		));
		assert!(depth_ok("query IntrospectionQuery { ... { __schema { types { name } } } }", 0));
		assert!(depth_ok(
			"query IntrospectionQuery { ...M } fragment M on Query { __schema { types { name } } }",
			0
		));
		// Data under that name is limited like any other.
		assert!(!depth_ok(
			"query IntrospectionQuery { items { nodes { fills { nodes { id } } } } }",
			3
		));
		assert!(!depth_ok(
			"query IntrospectionQuery { __schema { types { name } } items { nodes { id } } }",
			1
		));
		assert!(!depth_ok("query IntrospectionQuery { ... { items { nodes { id } } } }", 1));
		assert!(!depth_ok(
			"query IntrospectionQuery { ...D } fragment D on Query { items { nodes { id } } }",
			1
		));
	}

	#[test]
	fn skip_and_include_do_not_matter() {
		assert!(!depth_ok("{ a @skip(if: true) { b { c } } }", 1));
	}

	#[test]
	fn error_names_the_first_offending_field() {
		let doc = parse_query("{ a { b { c } } }").unwrap();
		let error = validate_depth(&doc, 1).unwrap_err();
		assert_eq!(error.message, "Query is too deep. Maximum depth allowed is 1.");
		assert_eq!((error.locations[0].line, error.locations[0].column), (1, 11));
	}
}
