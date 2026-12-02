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

//! Hard bounds on the shape of a request document.
//!
//! Everything that walks a document recurses, so request content must never be able to choose
//! the depth of that recursion. Two checks run before anything else sees the document:
//!
//! - [`check_source_nesting`] looks at the raw text, iteratively, and bounds how deeply brackets
//!   nest. It runs before the parser, whose recursion follows the nesting of input values.
//! - [`check_fragments`] looks at the parsed document, iteratively, and rejects fragment cycles,
//!   documents that expand to an unreasonable number of selections, and spread chains deeper than
//!   [`MAX_RECURSION_DEPTH`]. It runs before any walker follows fragment spreads.
//!
//! After both pass, the nesting of selections, literals and spreads is bounded, so the recursive
//! walkers elsewhere in this crate (and in the GraphQL engine) are bounded too.

use std::collections::{HashMap, HashSet};

use async_graphql::{
	Name, Pos, Positioned, ServerError,
	parser::types::{ExecutableDocument, FragmentDefinition, Selection, SelectionSet},
};

use super::coded;

/// Deepest bracket nesting `{ [ (` accepted in a request's text.
///
/// The parser recurses once per nested value, and a few hundred levels are enough to overflow a
/// worker thread's stack. Legitimate queries stay far below this: a selection can be nested at
/// most [`MAX_RECURSION_DEPTH`] levels and filters rarely go past a dozen.
pub const MAX_NESTING: usize = 128;

/// Deepest selection nesting, counting fragment spreads, that the engine is configured to accept.
pub const MAX_RECURSION_DEPTH: usize = 64;

/// Most selections a document may expand to once fragment spreads are replaced by their bodies.
///
/// A chain of fragments that each spread the next one twice doubles the work at every level while
/// staying tiny on the wire.
pub const MAX_EXPANDED_SELECTIONS: usize = 100_000;

/// Reject a query whose brackets nest deeper than [`MAX_NESTING`].
///
/// Strings, block strings and comments are skipped, so the count follows what the parser sees.
pub fn check_source_nesting(source: &str) -> Result<(), ServerError> {
	let bytes = source.as_bytes();
	let (mut depth, mut i) = (0usize, 0usize);
	while i < bytes.len() {
		match bytes[i] {
			b'{' | b'[' | b'(' => {
				depth += 1;
				if depth > MAX_NESTING {
					return Err(coded(
						format!(
							"Syntax Error: Query nesting exceeds the maximum depth of {MAX_NESTING}."
						),
						None,
						"GRAPHQL_PARSE_FAILED",
					));
				}
			},
			b'}' | b']' | b')' => depth = depth.saturating_sub(1),
			b'#' =>
				while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
					i += 1;
				},
			b'"' => {
				if bytes[i..].starts_with(b"\"\"\"") {
					i += 3;
					while i < bytes.len() && !bytes[i..].starts_with(b"\"\"\"") {
						// `\"""` is an escaped terminator inside a block string.
						i += if bytes[i..].starts_with(b"\\\"\"\"") { 4 } else { 1 };
					}
					i += 2;
				} else {
					i += 1;
					while i < bytes.len() && bytes[i] != b'"' && bytes[i] != b'\n' {
						i += if bytes[i] == b'\\' { 2 } else { 1 };
					}
				}
			},
			_ => {},
		}
		i += 1;
	}
	Ok(())
}

/// What a fragment contributes to the document that spreads it.
#[derive(Clone, Copy, Default)]
struct Shape {
	/// Selections it expands to, counting every nested fragment spread in full.
	size: usize,
	/// Deepest selection nesting inside it, counting nested fragment spreads in full.
	depth: usize,
}

/// Reject fragment cycles, documents that expand too far, and spread chains that run too deep.
pub fn check_fragments(doc: &ExecutableDocument) -> Result<(), Vec<ServerError>> {
	let mut names: Vec<(&Name, &Positioned<FragmentDefinition>)> = doc.fragments.iter().collect();
	// `HashMap` order is arbitrary; definition order makes the reported cycles stable.
	names.sort_by_key(|(_, f)| (f.pos.line, f.pos.column));

	let spreads: HashMap<&Name, Vec<(&Name, Pos)>> = names
		.iter()
		.map(|(name, def)| {
			let mut found = Vec::new();
			collect_spreads(&def.node.selection_set.node, &mut found);
			(*name, found)
		})
		.collect();

	let mut cycles = find_cycles(&names, &spreads);
	if !cycles.is_empty() {
		// A document with a cycle fails the other rules too, and a fragment that only a cycle
		// refers to is one of the things they find.
		cycles.extend(unused_fragments(doc, &names, &spreads));
		return Err(cycles);
	}

	// Without cycles, a fragment's shape depends only on the fragments it spreads, so computing in
	// post-order visits each fragment once however many places spread it.
	let mut shapes: HashMap<&Name, Shape> = HashMap::new();
	let mut stack: Vec<(&Name, usize)> = Vec::new();
	for (root, _) in &names {
		stack.push((root, 0));
		while let Some((name, next)) = stack.pop() {
			if shapes.contains_key(name) {
				continue;
			}
			let children = spreads.get(name).map(Vec::as_slice).unwrap_or_default();
			if let Some((child, _)) = children.get(next) &&
				doc.fragments.contains_key(*child)
			{
				stack.push((name, next + 1));
				if !shapes.contains_key(*child) {
					stack.push((child, 0));
				}
				continue;
			}
			if next < children.len() {
				// Unknown fragment: the engine reports it, nothing to expand here.
				stack.push((name, next + 1));
				continue;
			}
			let def = &doc.fragments[name].node.selection_set.node;
			shapes.insert(name, shape_of(def, &shapes));
		}
	}

	let (mut total, mut deepest) = (0usize, 0usize);
	for (_, op) in doc.operations.iter() {
		let shape = shape_of(&op.node.selection_set.node, &shapes);
		total = total.saturating_add(shape.size);
		deepest = deepest.max(shape.depth);
	}
	if total > MAX_EXPANDED_SELECTIONS {
		return Err(vec![coded(
			format!(
				"Query expands to more than {MAX_EXPANDED_SELECTIONS} selections once fragments are inlined."
			),
			None,
			"GRAPHQL_VALIDATION_FAILED",
		)]);
	}
	if deepest > MAX_RECURSION_DEPTH {
		return Err(vec![coded(
			format!(
				"The recursion depth of the query cannot be greater than `{MAX_RECURSION_DEPTH}`"
			),
			None,
			"GRAPHQL_VALIDATION_FAILED",
		)]);
	}
	Ok(())
}

/// Size and depth of a selection set, given the shapes of the fragments it may spread.
///
/// Recursion follows the nesting of the set itself, which the parser bounds.
fn shape_of(set: &SelectionSet, fragments: &HashMap<&Name, Shape>) -> Shape {
	let mut shape = Shape::default();
	for item in &set.items {
		let (size, depth) = match &item.node {
			Selection::Field(f) => {
				let inner = shape_of(&f.node.selection_set.node, fragments);
				let nested = !f.node.selection_set.node.items.is_empty();
				(1 + inner.size, if nested { 1 + inner.depth } else { 0 })
			},
			Selection::InlineFragment(f) => {
				let inner = shape_of(&f.node.selection_set.node, fragments);
				(inner.size, 1 + inner.depth)
			},
			Selection::FragmentSpread(s) => {
				let inner = fragments.get(&s.node.fragment_name.node).copied().unwrap_or_default();
				(inner.size, 1 + inner.depth)
			},
		};
		shape.size = shape.size.saturating_add(size);
		shape.depth = shape.depth.max(depth);
	}
	shape
}

fn collect_spreads<'a>(set: &'a SelectionSet, out: &mut Vec<(&'a Name, Pos)>) {
	for item in &set.items {
		match &item.node {
			Selection::Field(f) => collect_spreads(&f.node.selection_set.node, out),
			Selection::InlineFragment(f) => collect_spreads(&f.node.selection_set.node, out),
			Selection::FragmentSpread(s) => out.push((&s.node.fragment_name.node, item.pos)),
		}
	}
}

/// Port of graphql-js `NoUnusedFragmentsRule`: fragments no operation reaches, in the order they
/// are defined.
fn unused_fragments(
	doc: &ExecutableDocument,
	names: &[(&Name, &Positioned<FragmentDefinition>)],
	spreads: &HashMap<&Name, Vec<(&Name, Pos)>>,
) -> Vec<ServerError> {
	let mut reached: HashSet<&Name> = HashSet::new();
	let mut pending: Vec<&Name> = Vec::new();
	for (_, op) in doc.operations.iter() {
		let mut found = Vec::new();
		collect_spreads(&op.node.selection_set.node, &mut found);
		pending.extend(found.into_iter().map(|(name, _)| name));
	}
	while let Some(name) = pending.pop() {
		if let Some((name, children)) = spreads.get_key_value(name) &&
			reached.insert(name)
		{
			pending.extend(children.iter().map(|(child, _)| *child));
		}
	}
	names
		.iter()
		.filter(|(name, _)| !reached.contains(*name))
		.map(|(name, def)| {
			coded(
				format!("Fragment \"{name}\" is never used."),
				Some(def.pos),
				"GRAPHQL_VALIDATION_FAILED",
			)
		})
		.collect()
}

/// Port of graphql-js `NoFragmentCyclesRule`, with an explicit stack.
fn find_cycles(
	names: &[(&Name, &Positioned<FragmentDefinition>)],
	spreads: &HashMap<&Name, Vec<(&Name, Pos)>>,
) -> Vec<ServerError> {
	let mut errors = Vec::new();
	let mut visited: HashSet<&Name> = HashSet::new();
	for (root, _) in names {
		if visited.contains(root) {
			continue;
		}
		// One frame per fragment on the current path: its name, the next spread to look at.
		let mut frames: Vec<(&Name, usize)> = vec![(root, 0)];
		// The spreads taken to get from the root to the current fragment.
		let mut path: Vec<(&Name, Pos)> = Vec::new();
		visited.insert(root);
		while let Some((name, next)) = frames.last().copied() {
			let children = spreads.get(name).map(Vec::as_slice).unwrap_or_default();
			let Some(&(spread, pos)) = children.get(next) else {
				frames.pop();
				path.pop();
				continue;
			};
			frames.last_mut().expect("frame was just read").1 += 1;
			if let Some(at) = frames.iter().position(|(n, _)| *n == spread) {
				// `path[i]` is the spread that led into `frames[i + 1]`.
				let mut cycle: Vec<(&Name, Pos)> = path[at..].to_vec();
				cycle.push((spread, pos));
				let via = cycle[..cycle.len() - 1]
					.iter()
					.map(|(n, _)| format!("\"{n}\""))
					.collect::<Vec<_>>()
					.join(", ");
				let message = if via.is_empty() {
					format!("Cannot spread fragment \"{spread}\" within itself.")
				} else {
					format!("Cannot spread fragment \"{spread}\" within itself via {via}.")
				};
				let mut error = coded(message, Some(cycle[0].1), "GRAPHQL_VALIDATION_FAILED");
				error.locations = cycle.iter().map(|(_, p)| *p).collect();
				errors.push(error);
			} else if !visited.contains(&spread) && spreads.contains_key(spread) {
				visited.insert(spread);
				path.push((spread, pos));
				frames.push((spread, 0));
			}
		}
	}
	errors
}

#[cfg(test)]
mod tests {
	use async_graphql::parser::parse_query;

	use super::*;

	fn fragments(q: &str) -> Result<(), Vec<String>> {
		check_fragments(&parse_query(q).unwrap())
			.map_err(|e| e.into_iter().map(|e| e.message).collect())
	}

	#[test]
	fn nesting_counts_every_bracket_kind() {
		let ok = format!("{}1{}", "[".repeat(MAX_NESTING), "]".repeat(MAX_NESTING));
		assert!(check_source_nesting(&ok).is_ok());
		let bad = format!("{}1{}", "[".repeat(MAX_NESTING + 1), "]".repeat(MAX_NESTING + 1));
		assert!(check_source_nesting(&bad).is_err());
		let mixed = "{(".repeat(MAX_NESTING / 2 + 1);
		assert!(check_source_nesting(&mixed).is_err());
	}

	#[test]
	fn nesting_ignores_strings_and_comments() {
		let q = format!("{{ a(x: \"{}\") }} # {}\n{{ b }}", "[".repeat(500), "{".repeat(500));
		assert!(check_source_nesting(&q).is_ok());
		let block = format!("{{ a(x: \"\"\"{}\"\"\") }}", "[".repeat(500));
		assert!(check_source_nesting(&block).is_ok());
		let escaped = format!("{{ a(x: \"\\\"{}\") }}", "[".repeat(500));
		assert!(check_source_nesting(&escaped).is_ok());
	}

	#[test]
	fn nesting_resumes_after_a_string_ends() {
		let q = format!("{{ a(x: \"s\") b(y: {}1{}) }}", "[".repeat(200), "]".repeat(200));
		assert!(check_source_nesting(&q).is_err());
	}

	#[test]
	fn nesting_survives_unterminated_input() {
		assert!(check_source_nesting("{ a(x: \"abc").is_ok());
		assert!(check_source_nesting("{ a(x: \"\"\"abc").is_ok());
		assert!(check_source_nesting("\"\"").is_ok());
	}

	#[test]
	fn self_spread_is_a_cycle() {
		let errors = fragments("{ ...A } fragment A on T { id ...A }").unwrap_err();
		assert_eq!(errors, ["Cannot spread fragment \"A\" within itself."]);
	}

	#[test]
	fn two_fragment_cycle_names_the_route() {
		let errors =
			fragments("{ ...A } fragment A on T { ...B } fragment B on T { ...A }").unwrap_err();
		assert_eq!(errors, ["Cannot spread fragment \"A\" within itself via \"B\"."]);
	}

	#[test]
	fn a_cycle_reports_the_fragments_nothing_reaches_too() {
		let q = "{ ...C } fragment A on T { ...B } fragment B on T { ...A } fragment C on T { id }";
		assert_eq!(
			fragments(q).unwrap_err(),
			[
				"Cannot spread fragment \"A\" within itself via \"B\".",
				"Fragment \"A\" is never used.",
				"Fragment \"B\" is never used."
			]
		);
		// A cycle the operation reaches leaves nothing unused.
		let q = "{ ...A } fragment A on T { ...B } fragment B on T { ...A }";
		assert_eq!(fragments(q).unwrap_err().len(), 1);
	}

	#[test]
	fn acyclic_diamond_is_fine() {
		let q = "{ ...A ...B } fragment A on T { ...C } fragment B on T { ...C } fragment C on T { id }";
		assert!(fragments(q).is_ok());
	}

	#[test]
	fn doubling_fragments_are_rejected_by_size() {
		let mut q = String::from("{ ...F0 }");
		for i in 0..40 {
			q += &format!(" fragment F{i} on T {{ ...F{} ...F{} }}", i + 1, i + 1);
		}
		q += " fragment F40 on T { id }";
		let errors = fragments(&q).unwrap_err();
		assert!(errors[0].contains("selections"), "{errors:?}");
	}

	#[test]
	fn long_spread_chain_is_rejected_without_recursing() {
		let mut q = String::from("{ ...F0 }");
		for i in 0..5000 {
			q += &format!(" fragment F{i} on T {{ ...F{} }}", i + 1);
		}
		q += " fragment F5000 on T { id }";
		assert!(fragments(&q).unwrap_err()[0].contains("recursion depth"));
	}

	#[test]
	fn long_cycle_is_found_without_recursing() {
		let mut q = String::from("{ ...F0 }");
		for i in 0..5000 {
			q += &format!(" fragment F{i} on T {{ ...F{} }}", (i + 1) % 5000);
		}
		assert!(fragments(&q).unwrap_err()[0].starts_with("Cannot spread fragment"));
	}
}
