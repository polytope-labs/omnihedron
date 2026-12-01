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


use async_graphql::{
	ServerError,
	parser::types::{ExecutableDocument, Selection, SelectionSet},
};

use super::{INTERNAL_SERVER_ERROR, coded};

/// Port of `QueryAliasLimitPlugin`: count every aliased field in the document and reject it when
/// there are more than `limit`.
///
/// The TypeScript plugin visits the document once. A fragment's fields are counted where the
/// fragment is *defined*, once, however many times it is spread.
pub fn validate_aliases(doc: &ExecutableDocument, limit: usize) -> Result<(), ServerError> {
	let mut count = 0usize;
	for (_, op) in doc.operations.iter() {
		count += count_aliases(&op.node.selection_set.node);
	}
	for fragment in doc.fragments.values() {
		count += count_aliases(&fragment.node.selection_set.node);
	}
	if count > limit {
		return Err(coded("Alias limit exceeded", None, INTERNAL_SERVER_ERROR));
	}
	Ok(())
}

fn count_aliases(set: &SelectionSet) -> usize {
	set.items
		.iter()
		.map(|item| match &item.node {
			Selection::Field(f) =>
				usize::from(f.node.alias.is_some()) + count_aliases(&f.node.selection_set.node),
			Selection::InlineFragment(f) => count_aliases(&f.node.selection_set.node),
			Selection::FragmentSpread(_) => 0,
		})
		.sum()
}

#[cfg(test)]
mod tests {
	use async_graphql::parser::parse_query;

	use super::*;

	fn aliases_ok(q: &str, limit: usize) -> bool {
		validate_aliases(&parse_query(q).unwrap(), limit).is_ok()
	}

	#[test]
	fn limit_is_inclusive() {
		assert!(aliases_ok("{ x: a y: b z: c }", 3));
		assert!(!aliases_ok("{ x: a y: b z: c }", 2));
	}

	#[test]
	fn unaliased_fields_are_free() {
		assert!(aliases_ok("{ a { x: b } }", 1));
		assert!(!aliases_ok("{ a { x: b } }", 0));
	}

	#[test]
	fn a_fragment_counts_once_however_often_it_is_spread() {
		let q = "fragment F on T { a: id b: name } { x: items { nodes { ...F } } y: items { nodes { ...F } } }";
		// x, y, a, b
		assert!(aliases_ok(q, 4));
		assert!(!aliases_ok(q, 3));
	}

	#[test]
	fn every_operation_counts() {
		assert!(!aliases_ok("query A { x: a } query B { y: b }", 1));
	}

	#[test]
	fn error_message_matches_the_reference() {
		let doc = parse_query("{ x: a }").unwrap();
		assert_eq!(validate_aliases(&doc, 0).unwrap_err().message, "Alias limit exceeded");
	}
}
