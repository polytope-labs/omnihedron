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
//! Everything that walks a document recurses, and everything that copies one multiplies, so
//! request content must never be able to choose the depth of that recursion or the size of those
//! copies. Two checks run before anything else sees the document:
//!
//! - [`check_source_nesting`] looks at the raw text, iteratively, and bounds how deeply brackets
//!   nest. It runs before the parser, whose recursion follows the nesting of input values.
//! - [`check_expansion`] looks at the parsed document, iteratively, and rejects fragment cycles,
//!   documents that expand to an unreasonable number of selections or of argument values, and
//!   spread chains deeper than [`MAX_RECURSION_DEPTH`]. It runs before any walker follows fragment
//!   spreads or substitutes a variable.
//!
//! After both pass, the nesting of selections, literals and spreads is bounded, and so is the
//! number of nodes a walker visits, so the recursive walkers elsewhere in this crate (and in the
//! GraphQL engine) are bounded too.

use std::collections::{HashMap, HashSet};

use async_graphql::{
	Name, Pos, Positioned, ServerError,
	parser::types::{Directive, ExecutableDocument, FragmentDefinition, Selection, SelectionSet},
};
use async_graphql_value::Value as Literal;
use serde_json::{Map, Value as Json};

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
/// A selection is a field, an inline fragment or a spread: the nodes the engine visits, and it
/// visits a fragment once per spread. A chain of fragments that each spread the next one twice
/// doubles the work at every level while staying tiny on the wire, whatever it ends in. The
/// widest document a client application sends has 40 aliases and the introspection query expands
/// to a few hundred selections; a document at this size is a request for twenty thousand
/// resolver calls.
pub const MAX_EXPANDED_SELECTIONS: usize = 20_000;

/// Most nodes the arguments of a document may expand to once variables are substituted.
///
/// A literal, a list or an object is a node; a variable counts as every node of its value, once
/// per place that refers to it. The engine copies a variable at each of those places, several
/// times, so `or: [$f, $f, $f, …]` is as large as `$f` times the number of references and is
/// bounded here, before anything is copied. A request body is at most 100 kB, so a variable has
/// at most about 50,000 nodes; this is twice that. The largest list a client application sends has
/// 32 items.
pub const MAX_EXPANDED_VALUES: usize = 100_000;

/// Most argument values a request may resolve, the arguments of a field counting once for every
/// row the field is resolved under.
///
/// The engine copies the arguments of a field, variables substituted, each time it resolves the
/// field, and it resolves a field for every row of a list at once: a filter of ten thousand
/// values under a thousand rows is ten million values held while the fields wait for their
/// statements. [`MAX_EXPANDED_VALUES`] bounds the document; this bounds the document times the
/// rows. It is fifty values for each of the 10,000 statements a request may run. In the documents
/// of the client applications the largest arguments of a root field hold 99 values, and all the
/// fields under one row together hold 8.
pub const MAX_RESOLVED_VALUES: usize = 500_000;

/// Reject a query whose brackets nest deeper than [`MAX_NESTING`].
///
/// Strings, block strings and comments are skipped exactly as the parser's grammar reads them,
/// so the count is the nesting the parser will recurse through.
pub fn check_source_nesting(source: &str) -> Result<(), ServerError> {
	if deepest_nesting(source) <= MAX_NESTING {
		return Ok(());
	}
	Err(coded(
		format!("Syntax Error: Query nesting exceeds the maximum depth of {MAX_NESTING}."),
		None,
		"GRAPHQL_PARSE_FAILED",
	))
}

/// The deepest nesting of `{ [ (` in `source`, outside strings and comments.
///
/// The guard may skip only what the grammar is certain to read as one token. Where text is not a
/// well-formed token (a string that is not closed, a bad escape) the parser stops with a syntax
/// error at that point, so counting on from there can only over-count, which is safe.
fn deepest_nesting(source: &str) -> usize {
	let bytes = source.as_bytes();
	let (mut depth, mut deepest, mut i) = (0usize, 0usize, 0usize);
	// Whether a search for the end of a block string has run to the end of the text.
	let mut no_block_end = false;
	while i < bytes.len() {
		match bytes[i] {
			b'{' | b'[' | b'(' => {
				depth += 1;
				deepest = deepest.max(depth);
			},
			b'}' | b']' | b')' => depth = depth.saturating_sub(1),
			b'#' =>
				while i < bytes.len() && !matches!(bytes[i], b'\n' | b'\r') {
					i += 1;
				},
			b'"' => {
				i = skip_string(bytes, i, &mut no_block_end);
				continue;
			},
			_ => {},
		}
		i += 1;
	}
	deepest
}

/// The index after the string token that starts at `at`, a `"`, as the `string` rule of the
/// parser's grammar reads it:
///
/// ```text
/// string = ("\"\"\"" ~ block_string_content ~ "\"\"\"") | ("\"" ~ string_content ~ "\"")
/// ```
fn skip_string(bytes: &[u8], at: usize, no_block_end: &mut bool) -> usize {
	if bytes[at..].starts_with(b"\"\"\"") {
		if !*no_block_end {
			let mut i = at + 3;
			while i < bytes.len() {
				if bytes[i..].starts_with(b"\"\"\"") {
					return i + 3;
				}
				// `\"""` is an escaped terminator inside a block string.
				i += if bytes[i..].starts_with(b"\\\"\"\"") { 4 } else { 1 };
			}
			// The scan steps over the same positions wherever it starts, apart from the inside of
			// an escape, which no `"""` can start in, so no later block string has an end either.
			*no_block_end = true;
		}
		// With no closing `"""` the first alternative fails, and the second reads the first two
		// quotes as the empty string `""`. Parsing goes on from the third quote.
		return at + 2;
	}
	let mut i = at + 1;
	while i < bytes.len() {
		match bytes[i] {
			b'"' => return i + 1,
			b'\\'
				if matches!(
					bytes.get(i + 1),
					Some(b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' | b'u')
				) =>
				i += 2,
			// A line end, or an escape the grammar does not know, ends the string without a
			// closing quote: a syntax error, and the text from here on is code.
			b'\n' | b'\r' | b'\\' => return i,
			_ => i += 1,
		}
	}
	bytes.len()
}

/// What a fragment contributes to the document that spreads it.
#[derive(Clone, Copy, Default)]
struct Shape {
	/// Selections it expands to, counting every nested fragment spread in full.
	size: usize,
	/// Deepest selection nesting inside it, counting nested fragment spreads in full.
	depth: usize,
	/// Nodes its arguments expand to, variables substituted, counting every nested fragment
	/// spread in full.
	values: usize,
}

/// Reject fragment cycles, documents that expand too far, and spread chains that run too deep.
///
/// `variables` are the request's variables as sent: a variable counts as the size of its value
/// (or of its default) wherever the document refers to it.
pub fn check_expansion(
	doc: &ExecutableDocument,
	variables: &Map<String, Json>,
) -> Result<(), Vec<ServerError>> {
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
		cycles.extend(unreached_fragments(doc, &names, &spreads).into_iter().map(|(name, def)| {
			coded(
				format!("Fragment \"{name}\" is never used."),
				Some(def.pos),
				"GRAPHQL_VALIDATION_FAILED",
			)
		}));
		return Err(cycles);
	}

	let sizes = variable_sizes(doc, variables);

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
			shapes.insert(name, shape_of(def, &shapes, &sizes));
		}
	}

	// The engine validates a fragment that no operation reaches before it says that it is never
	// used, following its spreads like any other, so it counts as if it were spread once.
	let unreached = unreached_fragments(doc, &names, &spreads);
	let roots = doc
		.operations
		.iter()
		.map(|(_, op)| shape_of(&op.node.selection_set.node, &shapes, &sizes))
		.chain(unreached.iter().map(|(name, _)| shapes[*name]));
	let (mut total, mut values, mut deepest) = (0usize, 0usize, 0usize);
	for shape in roots {
		total = total.saturating_add(shape.size);
		values = values.saturating_add(shape.values);
		deepest = deepest.max(shape.depth);
	}
	// The directives on a definition are read once, wherever the definition is used.
	let on_definitions = doc
		.operations
		.iter()
		.map(|(_, op)| &op.node.directives)
		.chain(names.iter().map(|(_, def)| &def.node.directives));
	for directives in on_definitions {
		values = values.saturating_add(directive_nodes(directives, &sizes));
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
	if values > MAX_EXPANDED_VALUES {
		return Err(vec![coded(
			format!(
				"The arguments of the query expand to more than {MAX_EXPANDED_VALUES} values once fragments are inlined and variables are substituted."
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

/// Size, depth and argument values of a selection set, given the shapes of the fragments it may
/// spread and the sizes of the variables.
///
/// Every selection counts, a spread of a fragment that does not exist included: the engine visits
/// it, and nothing makes it cheaper than a field. Recursion follows the nesting of the set itself,
/// which the parser bounds.
fn shape_of(
	set: &SelectionSet,
	fragments: &HashMap<&Name, Shape>,
	variables: &HashMap<String, usize>,
) -> Shape {
	let mut shape = Shape::default();
	for item in &set.items {
		let (inner, depth, values) = match &item.node {
			Selection::Field(f) => {
				let inner = shape_of(&f.node.selection_set.node, fragments, variables);
				let nested = !f.node.selection_set.node.items.is_empty();
				let values = argument_nodes(&f.node.arguments, variables)
					.saturating_add(directive_nodes(&f.node.directives, variables));
				(inner, if nested { 1 + inner.depth } else { 0 }, values)
			},
			Selection::InlineFragment(f) => {
				let inner = shape_of(&f.node.selection_set.node, fragments, variables);
				(inner, 1 + inner.depth, directive_nodes(&f.node.directives, variables))
			},
			Selection::FragmentSpread(s) => {
				let inner = fragments.get(&s.node.fragment_name.node).copied().unwrap_or_default();
				(inner, 1 + inner.depth, directive_nodes(&s.node.directives, variables))
			},
		};
		shape.size = shape.size.saturating_add(1).saturating_add(inner.size);
		shape.depth = shape.depth.max(depth);
		shape.values = shape.values.saturating_add(values).saturating_add(inner.values);
	}
	shape
}

/// The nodes of the arguments of `directives`, variables substituted.
fn directive_nodes(
	directives: &[Positioned<Directive>],
	variables: &HashMap<String, usize>,
) -> usize {
	directives
		.iter()
		.map(|d| argument_nodes(&d.node.arguments, variables))
		.fold(0, usize::saturating_add)
}

/// The nodes of the arguments of a field or of a directive, variables substituted: what the
/// engine holds each time it resolves them. `variables` is [`variable_sizes`].
pub fn argument_nodes(
	arguments: &[(Positioned<Name>, Positioned<Literal>)],
	variables: &HashMap<String, usize>,
) -> usize {
	arguments
		.iter()
		.map(|(_, value)| literal_nodes(&value.node, variables))
		.fold(0, usize::saturating_add)
}

/// The nodes of a literal: itself and, for a list or an object, everything inside. A variable is
/// every node of its value, which is what the engine makes of it.
///
/// Recursion follows the nesting of the literal, which [`check_source_nesting`] bounds.
fn literal_nodes(value: &Literal, variables: &HashMap<String, usize>) -> usize {
	let nodes = |v| literal_nodes(v, variables);
	match value {
		Literal::Variable(name) => variables.get(name.as_str()).copied().unwrap_or(1),
		Literal::List(items) => items.iter().map(nodes).fold(1, usize::saturating_add),
		Literal::Object(fields) => fields.values().map(nodes).fold(1, usize::saturating_add),
		_ => 1,
	}
}

/// The nodes of a JSON value.
///
/// Recursion follows the nesting of the value, which the JSON parser bounds.
fn json_nodes(value: &Json) -> usize {
	match value {
		Json::Array(items) => items.iter().map(json_nodes).fold(1, usize::saturating_add),
		Json::Object(fields) => fields.values().map(json_nodes).fold(1, usize::saturating_add),
		_ => 1,
	}
}

/// What each variable the document can refer to is worth: its value as sent, else its default.
/// Variables of different operations share names, and the engine does not tell them apart.
pub fn variable_sizes(
	doc: &ExecutableDocument,
	variables: &Map<String, Json>,
) -> HashMap<String, usize> {
	let mut sizes: HashMap<String, usize> = variables
		.iter()
		.map(|(name, value)| (name.clone(), json_nodes(value)))
		.collect();
	let mut defaults: HashMap<&str, usize> = HashMap::new();
	for (_, op) in doc.operations.iter() {
		for def in &op.node.variable_definitions {
			if let Some(default) = &def.node.default_value {
				let size = literal_nodes(&Literal::from(default.node.clone()), &HashMap::new());
				let slot = defaults.entry(def.node.name.node.as_str()).or_default();
				*slot = (*slot).max(size);
			}
		}
	}
	for (name, size) in defaults {
		sizes.entry(name.to_owned()).or_insert(size);
	}
	sizes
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

/// The fragments no operation reaches, in the order they are defined: the ones graphql-js
/// `NoUnusedFragmentsRule` reports.
fn unreached_fragments<'a>(
	doc: &'a ExecutableDocument,
	names: &[(&'a Name, &'a Positioned<FragmentDefinition>)],
	spreads: &HashMap<&'a Name, Vec<(&'a Name, Pos)>>,
) -> Vec<(&'a Name, &'a Positioned<FragmentDefinition>)> {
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
	names.iter().filter(|(name, _)| !reached.contains(*name)).copied().collect()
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
	use serde_json::json;

	use super::*;

	fn expansion(q: &str, variables: Json) -> Result<(), Vec<String>> {
		let Json::Object(variables) = variables else { panic!("variables are an object") };
		check_expansion(&parse_query(q).unwrap(), &variables)
			.map_err(|e| e.into_iter().map(|e| e.message).collect())
	}

	fn fragments(q: &str) -> Result<(), Vec<String>> {
		expansion(q, json!({}))
	}

	/// `query { items(a: <argument>) }`, which the parser must accept as it stands.
	fn nesting_of(argument: &str) -> usize {
		let q = format!("{{ a(x: {argument}) }}");
		assert!(parse_query(&q).is_ok(), "the parser must read {q:?}");
		deepest_nesting(&q)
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

	/// The parser reads `"""x"` with no `"""` after it as the two strings `""` and `"x"`, and
	/// goes on: whatever follows is code, not string.
	#[test]
	fn an_unterminated_block_string_is_the_empty_string_and_what_follows_counts() {
		let deep = format!("{}1{}", "[".repeat(200), "]".repeat(200));
		let q = format!("{{ a(x: [\"\"\"x\" {deep}]) }}");
		assert!(parse_query(&q).is_ok(), "the parser reads it");
		assert!(check_source_nesting(&q).is_err());
		// Not closed at all: the parser recurses on the way in, before it can complain.
		let open = format!("{{ a(x: [\"\"\"x\" {}", "[".repeat(200));
		assert!(check_source_nesting(&open).is_err());
		// The same with the quote at the end of a line, as a client might write it.
		assert!(check_source_nesting(&format!("{{ a(x: [\"\"\"\n{}", "[".repeat(200))).is_err());
	}

	/// Where the guard and the grammar could part ways, and what each one reads. Every document
	/// parses, so the nesting the guard counts is the nesting the parser goes through.
	#[test]
	fn the_guard_reads_every_kind_of_string_as_the_grammar_does() {
		let (open, close) = ("[[[", "]]]");
		for (argument, depth) in [
			// Nothing inside a string or a comment counts: only the list around it.
			("[\"[[[\"]".to_string(), 1),
			("[\"a\\\"b [[[\"]".to_string(), 1),
			("[\"# [[[\"]".to_string(), 1),
			("[\"\"\" [[[ \"\" \" \"\"\"]".to_string(), 1),
			("[\"\"\" [[[ \\\"\"\" [[[ \"\"\"]".to_string(), 1),
			("[\"\"\"\\\\\"\"\" [[[ \"\"\"]".to_string(), 1),
			// A backslash before the closing quote of a block string escapes nothing there, and
			// one before the closing quote of a string is itself escaped.
			(format!("[\"a\\\\\" {open}1{close}]"), 4),
			(format!("[\"\"\"a\\\\\"\"\" {open}1{close}]"), 4),
			// What follows a string that has ended is code.
			(format!("[\"a\" {open}1{close} \"b\"]"), 4),
			(format!("[\"\"\"a\"\"\" {open}1{close}]"), 4),
			(format!("[\"\" {open}1{close}]"), 4),
			(format!("[\"a\"\"\"\"b\"\"\" {open}1{close}]"), 4),
			(format!("[\"\"\"\"\"\" {open}1{close}]"), 4),
			// A block string with no end is `""` and then whatever it was.
			(format!("[\"\"\"x\" {open}1{close}]"), 4),
			// The third quote then opens an ordinary string.
			(format!("[\"\"\" {open}1{close} \"]"), 1),
			(format!("[\"\"\"\"\" {open}1{close} \"]"), 1),
			// A comment ends at either kind of line end.
			(format!("[1 # [[[ \r{open}1{close}]"), 4),
			(format!("[1 # [[[ \n{open}1{close}]"), 4),
			(format!("[1 # [[[ \r\n{open}1{close}]"), 4),
		] {
			assert_eq!(nesting_of(&argument), 2 + depth, "{argument:?}"); // `{` and `(` too
		}
	}

	/// What the parser refuses is a syntax error whatever the guard thinks, so the guard only has
	/// to not be fooled by it: the text after a broken string counts.
	#[test]
	fn text_after_a_broken_string_counts() {
		let deep = "[".repeat(MAX_NESTING + 1);
		for broken in ["\"abc", "\"abc\\", "\"a\\qb", "\"a\\u12", "\"abc\r", "\"abc\n"] {
			let q = format!("{{ a(x: {broken}\n{deep}");
			assert!(parse_query(&q).is_err(), "{broken:?}");
			assert!(check_source_nesting(&q).is_err(), "{broken:?}");
		}
	}

	/// A small deterministic generator, so a failure repeats.
	struct Rng(u64);

	impl Rng {
		fn below(&mut self, n: usize) -> usize {
			self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
			((self.0 >> 33) as usize) % n
		}
	}

	/// A value of lists and objects whose leaves are strings of every shape; returns its depth.
	///
	/// `trick` says whether the one string with no closing `"""` has been written: after it no
	/// `"""` may appear, or it would be the end the string lacks.
	fn value(rng: &mut Rng, levels: usize, trick: &mut bool, out: &mut String) -> usize {
		let container = levels > 0 && rng.below(3) > 0;
		if !container {
			let leaf = match rng.below(if *trick { 4 } else { 6 }) {
				0 => "1",
				1 => "\"plain\"",
				2 => "\"a\\\"b [[[ {{{\"",
				3 => "\"# [[[ ((( \"",
				4 => "\"\"\" [[[ \\\"\"\" ((( \"\"\"",
				_ => "\"\"\" [[[ ((( \"\"\"",
			};
			out.push_str(leaf);
			return 0;
		}
		let list = rng.below(2) == 0;
		out.push_str(if list { "[" } else { "{" });
		let mut deepest = 0;
		for i in 0..1 + rng.below(4) {
			out.push(' ');
			if !list {
				out.push_str(&format!("k{i}: "));
			} else if !*trick && rng.below(8) == 0 {
				// `""` and `"x"`, two values, as the parser reads it.
				*trick = true;
				out.push_str("\"\"\"x\"");
				continue;
			}
			deepest = deepest.max(value(rng, levels - 1, trick, out));
		}
		out.push_str(if list { " ]" } else { " }" });
		1 + deepest
	}

	/// Random documents: the guard must count exactly the nesting the generator wrote, and the
	/// parser must accept them, so that nothing is nested that the guard does not see.
	#[test]
	fn the_guard_counts_what_the_parser_parses() {
		let mut rng = Rng(7);
		for case in 0..2000 {
			let (mut text, mut trick) = (String::new(), false);
			let depth = value(&mut rng, 6, &mut trick, &mut text);
			let q = format!("{{ a(x: {text}) }}");
			assert!(parse_query(&q).is_ok(), "case {case}: {q}");
			assert_eq!(deepest_nesting(&q), 2 + depth, "case {case}: {q}");
		}
	}

	#[test]
	fn a_long_run_of_block_string_openers_is_scanned_once() {
		// No `"""` here has an end, and every one of them used to ask for a search to the end.
		let q = format!("{{ a(x: [{}", "\"\"\"x \\\"\"\" ".repeat(10_000));
		let start = std::time::Instant::now();
		assert!(check_source_nesting(&q).is_ok());
		let q = "\"\"\"x\" ".repeat(50_000);
		assert!(check_source_nesting(&q).is_ok());
		assert!(start.elapsed() < std::time::Duration::from_secs(2));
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

	/// Fragments that spread the next one twice, `levels` deep, ending in `last`.
	fn doubling(levels: usize, last: &str) -> String {
		let mut q = String::from("{ ...F0 }");
		for i in 0..levels {
			q += &format!(" fragment F{i} on T {{ ...F{} ...F{} }}", i + 1, i + 1);
		}
		q + &format!(" fragment F{levels} on T {{ {last} }}")
	}

	#[test]
	fn doubling_fragments_are_rejected_by_size() {
		let errors = fragments(&doubling(40, "id")).unwrap_err();
		assert!(errors[0].contains("selections"), "{errors:?}");
	}

	/// Spreads of a fragment that does not exist have no body, but the engine visits each of them
	/// as often as it visits the spread that leads there: 2^60 times for this document.
	#[test]
	fn doubling_fragments_that_end_in_nothing_are_rejected_by_size() {
		for last in ["...Nope", "... { ...Nope }", "... on T { ...Nope ...Nope }"] {
			let errors = fragments(&doubling(60, last)).unwrap_err();
			assert!(errors[0].contains("selections"), "{last}: {errors:?}");
		}
	}

	#[test]
	fn the_expanded_size_counts_every_selection() {
		let fields = |n: usize| format!("{{ {} }}", "a ".repeat(n));
		assert!(fragments(&fields(MAX_EXPANDED_SELECTIONS)).is_ok());
		assert!(fragments(&fields(MAX_EXPANDED_SELECTIONS + 1)).unwrap_err()[0].contains("20000"));
		// An inline fragment is a selection and so is what is in it.
		let inline = |n: usize| format!("{{ {} }}", "... on T { a } ".repeat(n));
		assert!(fragments(&inline(MAX_EXPANDED_SELECTIONS / 2)).is_ok());
		assert!(fragments(&inline(MAX_EXPANDED_SELECTIONS / 2 + 1)).is_err());
		// So is a spread, and the fragment it leads to is visited at each of them.
		let spreads = |n: usize| format!("{{ {} }} fragment F on T {{ a b }}", "...F ".repeat(n));
		assert!(fragments(&spreads(MAX_EXPANDED_SELECTIONS / 3)).is_ok());
		assert!(fragments(&spreads(MAX_EXPANDED_SELECTIONS / 3 + 1)).is_err());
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

	/// `{ items(filter: {or: [$f, $f, …]}) }` with `references` references to `$f`.
	fn references(references: usize) -> String {
		format!("query($f: F) {{ items(filter: {{ or: [{}] }}) }}", "$f ".repeat(references))
	}

	/// A variable whose value has `nodes` nodes: a list of `nodes - 1` numbers.
	fn variable(nodes: usize) -> Json {
		json!({ "f": vec![1; nodes - 1] })
	}

	#[test]
	fn a_variable_counts_once_for_every_place_that_refers_to_it() {
		// The object and the list around the references are two nodes more.
		let fits = MAX_EXPANDED_VALUES / 1000;
		assert!(expansion(&references(fits - 1), variable(1000)).is_ok());
		let errors = expansion(&references(fits), variable(1000)).unwrap_err();
		assert_eq!(
			errors,
			[format!(
				"The arguments of the query expand to more than {MAX_EXPANDED_VALUES} values once fragments are inlined and variables are substituted."
			)]
		);
		// The same variable, once, is as large as it is.
		assert!(expansion(&references(1), variable(MAX_EXPANDED_VALUES - 2)).is_ok());
		assert!(expansion(&references(1), variable(MAX_EXPANDED_VALUES - 1)).is_err());
	}

	#[test]
	fn a_variable_that_is_not_sent_is_worth_its_default() {
		let list = vec!["1"; 999].join(",");
		let q = |references: usize| references_with_default(references, &format!("[{list}]"));
		assert!(expansion(&q(99), json!({})).is_ok());
		assert!(expansion(&q(100), json!({})).is_err());
		// A value that is sent replaces the default.
		assert!(expansion(&q(100), json!({ "f": 1 })).is_ok());
		// A variable nothing defines is a node.
		let q = "{ items(filter: { or: [$a, $b] }) }";
		assert!(expansion(q, json!({})).is_ok());
	}

	fn references_with_default(references: usize, default: &str) -> String {
		format!(
			"query($f: F = {default}) {{ items(filter: {{ or: [{}] }}) }}",
			"$f ".repeat(references)
		)
	}

	#[test]
	fn the_values_of_a_fragment_count_at_every_spread() {
		let q = |spreads: usize| {
			format!(
				"query($f: F) {{ {} }} fragment F on T {{ items(filter: $f) }}",
				"...F ".repeat(spreads)
			)
		};
		assert!(expansion(&q(99), variable(1000)).is_ok());
		assert!(expansion(&q(101), variable(1000)).is_err());
		// Nothing is shared between aliases: each is its own argument.
		let aliases = |n: usize| {
			let fields: String = (0..n).map(|i| format!("a{i}: items(filter: $f) ")).collect();
			format!("query($f: F) {{ {fields} }}")
		};
		assert!(expansion(&aliases(99), variable(1000)).is_ok());
		assert!(expansion(&aliases(101), variable(1000)).is_err());
	}

	#[test]
	fn directive_arguments_count_too() {
		let q = |n: usize| format!("query($f: F) {{ {} }}", "a @include(if: $f) ".repeat(n));
		assert!(expansion(&q(99), variable(1000)).is_ok());
		assert!(expansion(&q(101), variable(1000)).is_err());
	}

	/// The engine validates what no operation reaches before it says so, so that is bounded like
	/// the rest: by its size, by how deep its spreads go and by its values.
	#[test]
	fn a_fragment_that_nothing_reaches_is_bounded_too() {
		// A small one is left for the engine to report.
		assert!(fragments("{ a } fragment A on T { b }").is_ok());
		let unreached = |q: String| q.replacen("{ ...F0 }", "{ a }", 1);
		let errors = fragments(&unreached(doubling(40, "id"))).unwrap_err();
		assert!(errors[0].contains("selections"), "{errors:?}");

		let mut chain = String::from("{ ...F0 }");
		for i in 0..100 {
			chain += &format!(" fragment F{i} on T {{ ...F{} }}", i + 1);
		}
		chain += " fragment F100 on T { id }";
		let errors = fragments(&unreached(chain)).unwrap_err();
		assert!(errors[0].contains("recursion depth"), "{errors:?}");

		let q = |n: usize| {
			let fields = "items(filter: $f) ".repeat(n);
			format!("query($f: F) {{ a }} fragment A on T {{ {fields} }}")
		};
		assert!(expansion(&q(99), variable(1000)).is_ok());
		assert!(expansion(&q(101), variable(1000)).is_err());
	}

	#[test]
	fn the_directives_of_a_definition_count_too() {
		let on_operation =
			|n: usize| format!("query($f: F) {} {{ a }}", "@skip(if: $f) ".repeat(n));
		assert!(expansion(&on_operation(99), variable(1000)).is_ok());
		assert!(expansion(&on_operation(101), variable(1000)).is_err());
		let on_fragment = |n: usize| {
			let directives = "@skip(if: $f) ".repeat(n);
			format!("query($f: F) {{ ...A }} fragment A on T {directives} {{ a }}")
		};
		assert!(expansion(&on_fragment(99), variable(1000)).is_ok());
		assert!(expansion(&on_fragment(101), variable(1000)).is_err());
	}

	/// What the client applications send is far inside every bound.
	#[test]
	fn every_document_a_client_application_sends_passes_the_guards() {
		let fixture: Json =
			serde_json::from_str(include_str!("../../tests/fixtures/omniplex_client_queries.json"))
				.unwrap();
		let queries = fixture["queries"].as_object().unwrap();
		let cases = fixture["cases"].as_array().unwrap();
		assert!(cases.len() > 100);
		for case in cases {
			let name = case["query"].as_str().unwrap();
			let text = queries[name].as_str().unwrap();
			let variables = case["variables"].as_object().cloned().unwrap_or_default();
			assert!(check_source_nesting(text).is_ok(), "{name}");
			let doc = parse_query(text).unwrap_or_else(|e| panic!("{name}: {e}"));
			assert!(check_expansion(&doc, &variables).is_ok(), "{name}");
		}
	}
}
