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

//! Request validation: the TypeScript service's query limits, variable coercion, and the bounds
//! that keep hostile documents from exhausting the stack.
//!
//! Each limit is a port of the plugin the TypeScript service runs, including what it does *not*
//! do (`--unsafe` never disables them, `__typename` counts as a leaf, and so on):
//!
//! - [`guard`]      — bounds on document nesting and fragment expansion (no TypeScript equivalent)
//! - [`depth`]      — `QueryDepthLimitPlugin`, `--query-depth-limit`
//! - [`aliases`]    — `QueryAliasLimitPlugin`, `--query-alias-limit`
//! - [`complexity`] — `QueryComplexityPlugin` over `graphql-query-complexity`, `--query-complexity`
//! - [`literals`]   — graphql-js's `Int` range check on argument literals
//! - [`variables`]  — graphql-js `getVariableValues`, which TypeScript runs when it executes

pub mod aliases;
pub mod complexity;
pub mod depth;
pub mod guard;
pub mod literals;
pub mod variables;

use async_graphql::{
	Pos, ServerError,
	parser::types::{ExecutableDocument, Selection, SelectionSet},
};

/// A GraphQL error carrying an Apollo `extensions.code`.
pub fn coded(message: impl Into<String>, pos: Option<Pos>, code: &str) -> ServerError {
	let mut error = ServerError::new(message, pos);
	error.extensions = Some({
		let mut extensions = async_graphql::ErrorExtensionValues::default();
		extensions.set("code", code);
		extensions
	});
	error
}

/// Apollo Server's `NoIntrospection` rule, which it adds when `NODE_ENV` is `production`: a query
/// that selects `__schema` or `__type` is refused. `__typename` is not introspection.
pub fn forbid_introspection(doc: &ExecutableDocument) -> Result<(), ServerError> {
	fn selects(set: &SelectionSet) -> Option<Pos> {
		set.items.iter().find_map(|item| match &item.node {
			Selection::Field(f) if matches!(f.node.name.node.as_str(), "__schema" | "__type") =>
				Some(item.pos),
			Selection::Field(f) => selects(&f.node.selection_set.node),
			Selection::InlineFragment(f) => selects(&f.node.selection_set.node),
			Selection::FragmentSpread(_) => None,
		})
	}
	let found = doc
		.operations
		.iter()
		.map(|(_, op)| &op.node.selection_set.node)
		.chain(doc.fragments.values().map(|f| &f.node.selection_set.node))
		.find_map(selects);
	match found {
		Some(pos) => Err(coded(
			"GraphQL introspection is not allowed by Apollo Server, but the query contained __schema or __type. To enable introspection, pass introspection: true to ApolloServer in production",
			Some(pos),
			"GRAPHQL_VALIDATION_FAILED",
		)),
		None => Ok(()),
	}
}

/// The code Apollo gives an error that has none.
pub const INTERNAL_SERVER_ERROR: &str = "INTERNAL_SERVER_ERROR";

#[cfg(test)]
mod tests {
	use async_graphql::parser::parse_query;

	use super::*;

	#[test]
	fn introspection_is_refused_wherever_it_is_selected() {
		for q in [
			"{ __schema { types { name } } }",
			"{ __type(name: \"Query\") { name } }",
			"query { a { ... { __schema { queryType { name } } } } }",
			"{ ...F } fragment F on Query { __type(name: \"X\") { name } }",
		] {
			assert!(forbid_introspection(&parse_query(q).unwrap()).is_err(), "{q}");
		}
		assert!(
			forbid_introspection(&parse_query("{ __typename a { __typename } }").unwrap()).is_ok()
		);
	}
}
