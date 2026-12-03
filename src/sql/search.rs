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

//! The `search` argument of full-text connections.
//!
//! `PgSearchPlugin.ts` runs the argument through `pg-tsquery` before it reaches the
//! search function, so a client can write `two | three`, `book !three`, `thr:*` or
//! `(two | three) & book`. [`parse`] is a port of `pg-tsquery` 8.4 with its default
//! options: the same grammar (`|` binds loosest, then `&`, then followed-by `>`), the
//! same tolerance of stray operators, and the same text for PostgreSQL's `to_tsquery`.

use anyhow::bail;

const PRECEDENCE_OR: u8 = 0;
const PRECEDENCE_AND: u8 = 1;
const PRECEDENCE_FOLLOWED_BY: u8 = 2;

/// `\s` of a JavaScript regular expression.
fn is_space(c: char) -> bool {
	(c.is_whitespace() && c != '\u{85}') || c == '\u{feff}'
}

/// A character of `[\s*&+<:,|]`.
fn is_separator(c: char) -> bool {
	is_space(c) || matches!(c, '*' | '&' | '+' | '<' | ':' | ',' | '|')
}

/// A character of `[\s!-]`.
fn is_negation(c: char) -> bool {
	is_space(c) || c == '!' || c == '-'
}

/// A character of `[^\s,|&+<>:*()[\]!]`.
fn is_word(c: char) -> bool {
	!is_space(c) &&
		!matches!(c, ',' | '|' | '&' | '+' | '<' | '>' | ':' | '*' | '(' | ')' | '[' | ']' | '!')
}

/// `.` of a JavaScript regular expression does not match these.
fn is_line_end(c: char) -> bool {
	matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}')
}

#[derive(Debug)]
enum Kind {
	Word { value: String, prefix: bool, quoted: bool },
	Operator { symbol: &'static str, precedence: u8, left: Box<Node>, right: Box<Node> },
}

#[derive(Debug)]
struct Node {
	kind: Kind,
	negated: bool,
	/// Where what remains to be parsed starts, as an index into the characters of the input.
	rest: usize,
}

impl Node {
	fn operator(symbol: &'static str, precedence: u8, left: Node, right: Node) -> Node {
		let rest = right.rest;
		Node {
			kind: Kind::Operator {
				symbol,
				precedence,
				left: Box::new(left),
				right: Box::new(right),
			},
			negated: false,
			rest,
		}
	}

	fn text(&self) -> String {
		match &self.kind {
			Kind::Word { value, prefix, quoted } => {
				if value.is_empty() {
					return String::new();
				}
				let prefixed = format!("{value}{}", if *prefix { ":*" } else { "" });
				match (self.negated, quoted) {
					(true, true) => format!("!({prefixed})"),
					(true, false) => format!("!{prefixed}"),
					_ => prefixed,
				}
			},
			Kind::Operator { symbol, precedence, left, right } => {
				let side = |node: &Node| {
					let wrap = match &node.kind {
						Kind::Operator { precedence: inner, .. } =>
							precedence > inner && !node.negated,
						Kind::Word { .. } => false,
					};
					if wrap { format!("({})", node.text()) } else { node.text() }
				};
				let content = format!("{}{symbol}{}", side(left), side(right));
				if self.negated { format!("!({content})") } else { content }
			},
		}
	}
}

/// Most characters of a search. A search is a few words; this is room for a sentence of them.
pub const MAX_CHARS: usize = 500;

/// Deepest nesting of groups, `(…)` and `[…]`, in a search. The parser recurses once for each.
pub const MAX_NESTING: usize = 16;

/// Parse a search string the way `pg-tsquery` does. `None` when nothing in it is a
/// search term. A search over [`MAX_CHARS`] characters, or nesting groups deeper than
/// [`MAX_NESTING`], is an error.
pub fn parse(input: &str) -> anyhow::Result<Option<String>> {
	if input.chars().nth(MAX_CHARS).is_some() {
		bail!("The search is longer than {MAX_CHARS} characters.");
	}
	let chars: Vec<char> = input.chars().collect();
	let mut parser = Parser::new(&chars);
	let Some(mut node) = parser.or(0)? else { return Ok(None) };
	// The tail operator: whatever could not be parsed is skipped, one character at a
	// time, and parsing resumes and is joined with `&`.
	let mut at = node.rest;
	while at < chars.len() {
		at += 1;
		if let Some(right) = parser.or(at)? {
			node = Node::operator("&", PRECEDENCE_AND, node, right);
			at = node.rest;
		}
	}
	Ok(Some(node.text()))
}

/// The input as characters, which every function reads from an index: a node points into the
/// input instead of holding a copy of what remains of it.
struct Parser<'a> {
	chars: &'a [char],
	/// How many characters from each index on are `[\s*&+<:,|]`, and `[\s!-]`: what `match_word`
	/// asks about a run at every split of the run before it. The last index is one past the end.
	separators: Vec<usize>,
	negations: Vec<usize>,
	/// Groups open where the parser is.
	depth: usize,
}

/// For each index, how many characters from there on satisfy `test`.
fn runs(chars: &[char], test: fn(char) -> bool) -> Vec<usize> {
	let mut runs = vec![0; chars.len() + 1];
	for i in (0..chars.len()).rev() {
		if test(chars[i]) {
			runs[i] = runs[i + 1] + 1;
		}
	}
	runs
}

impl<'a> Parser<'a> {
	fn new(chars: &'a [char]) -> Self {
		Self {
			chars,
			separators: runs(chars, is_separator),
			negations: runs(chars, is_negation),
			depth: 0,
		}
	}

	/// The index of the first character from `at` on that is not a space.
	fn skip_spaces(&self, mut at: usize) -> usize {
		while self.chars.get(at).is_some_and(|c| is_space(*c)) {
			at += 1;
		}
		at
	}

	/// `/^\s*(?:[|,]|or)/i`: the length of the match at `at`, in characters.
	fn match_or(&self, at: usize) -> Option<usize> {
		let start = self.skip_spaces(at) - at;
		match self.chars.get(at + start)? {
			'|' | ',' => Some(start + 1),
			'o' | 'O' if matches!(self.chars.get(at + start + 1), Some('r' | 'R')) =>
				Some(start + 2),
			_ => None,
		}
	}

	fn or(&mut self, at: usize) -> anyhow::Result<Option<Node>> {
		let Some(mut node) = self.and(at)? else { return Ok(None) };
		while node.rest < self.chars.len() {
			let Some(len) = self.match_or(node.rest) else { break };
			let Some(right) = self.and(node.rest + len)? else { break };
			node = Node::operator("|", PRECEDENCE_OR, node, right);
		}
		Ok(Some(node))
	}

	/// `/^(?!\s*(?:[|,]|or))(?:[\s&+:|,!-]|and)*/i`: the separator between two terms, which is
	/// an `or` instead when the input starts with one. Returns the length of the match and
	/// whether it ends in `!` or `-` (a negation of the next term).
	fn match_and(&self, at: usize) -> Option<(usize, bool)> {
		if self.match_or(at).is_some() {
			return None;
		}
		let mut end = at;
		loop {
			match self.chars.get(end) {
				Some(c) if is_space(*c) || matches!(c, '&' | '+' | ':' | '|' | ',' | '!' | '-') =>
					end += 1,
				Some('a' | 'A')
					if matches!(self.chars.get(end + 1), Some('n' | 'N')) &&
						matches!(self.chars.get(end + 2), Some('d' | 'D')) =>
					end += 3,
				_ => break,
			}
		}
		let negated = end > at && matches!(self.chars[end - 1], '!' | '-');
		Some((end - at, negated))
	}

	fn and(&mut self, at: usize) -> anyhow::Result<Option<Node>> {
		let Some(mut node) = self.followed_by(at)? else { return Ok(None) };
		while node.rest < self.chars.len() {
			let Some((len, negated)) = self.match_and(node.rest) else { break };
			let Some(mut right) = self.followed_by(node.rest + len)? else { break };
			right.negated |= negated;
			node = Node::operator("&", PRECEDENCE_AND, node, right);
		}
		Ok(Some(node))
	}

	fn followed_by(&mut self, at: usize) -> anyhow::Result<Option<Node>> {
		let Some(mut node) = self.word(at)? else { return Ok(None) };
		while node.rest < self.chars.len() {
			// `/^\s*>/`
			let rest = self.skip_spaces(node.rest);
			if self.chars.get(rest) != Some(&'>') {
				break;
			}
			let Some(right) = self.word(rest + 1)? else { break };
			node = Node::operator("<->", PRECEDENCE_FOLLOWED_BY, node, right);
		}
		Ok(Some(node))
	}

	fn word(&mut self, at: usize) -> anyhow::Result<Option<Node>> {
		let start = self.skip_spaces(at);

		// `/^\s*[!-]*[([]/`: a group.
		let opening = self.chars[start..].iter().take_while(|c| matches!(c, '!' | '-')).count();
		if let Some('(' | '[') = self.chars.get(start + opening) {
			if self.depth == MAX_NESTING {
				bail!("The search nests groups more than {MAX_NESTING} deep.");
			}
			self.depth += 1;
			let inner = self.or(start + opening + 1);
			self.depth -= 1;
			let Some(mut node) = inner? else { return Ok(None) };
			node.negated |= opening > 0;
			let rest = self.skip_spaces(node.rest);
			node.rest = match self.chars.get(rest) {
				Some(')' | ']') => rest + 1,
				_ => rest,
			};
			return Ok(Some(node));
		}

		let Some(found) = self.match_word(start) else { return Ok(None) };
		// `/^(\*|:\*)*/`: any number of `*` and `:*` mark a prefix match.
		let mut end = found.end;
		loop {
			match (self.chars.get(end), self.chars.get(end + 1)) {
				(Some('*'), _) => end += 1,
				(Some(':'), Some('*')) => end += 2,
				_ => break,
			}
		}

		let value = match found.text {
			Text::Word(word) => word.replace('\'', ""),
			Text::Phrase(phrase) => format!("\"{}\"", split_phrase(&phrase).join("<->")),
		};
		Ok(Some(Node {
			kind: Kind::Word { value, prefix: end > found.end, quoted: found.quoted },
			negated: found.negated,
			rest: end,
		}))
	}

	/// The `word` expression of `pg-tsquery`:
	///
	/// ```text
	/// ^[\s*&+<:,|]*(?<negated>[\s!-]*)[\s*&+<:,|]*
	///  (?:(?<quote>["'])(?<phrase>.*?)\k<quote>|(?<word>[^\s,|&+<>:*()[\]!]+))
	/// ```
	///
	/// Each of the three leading runs takes as much as it can and gives characters back when
	/// no term follows, as a backtracking matcher does (a `-` can end up as the term).
	fn match_word(&self, start: usize) -> Option<WordMatch> {
		for first in (0..=self.separators[start]).rev() {
			let negations_at = start + first;
			for second in (0..=self.negations[negations_at]).rev() {
				// The characters of the third run cannot start a term, so only its full length
				// can be followed by one.
				let third_at = negations_at + second;
				let at = third_at + self.separators[third_at];
				if let Some((end, quoted, text)) = self.match_term(at) {
					return Some(WordMatch { end, negated: second > 0, quoted, text });
				}
			}
		}
		None
	}

	/// The term at `at`: a quoted phrase, or else a word (which may start with a quote when
	/// there is no closing one). Returns the index it ends at.
	fn match_term(&self, at: usize) -> Option<(usize, bool, Text)> {
		let first = *self.chars.get(at)?;
		if first == '"' || first == '\'' {
			let closing = self.chars[at + 1..]
				.iter()
				.take_while(|c| !is_line_end(**c))
				.position(|c| *c == first);
			if let Some(offset) = closing {
				let phrase: String = self.chars[at + 1..at + 1 + offset].iter().collect();
				return Some((at + offset + 2, true, Text::Phrase(phrase)));
			}
		}
		let len = self.chars[at..].iter().take_while(|c| is_word(**c)).count();
		if len == 0 {
			return None;
		}
		Some((at + len, false, Text::Word(self.chars[at..at + len].iter().collect())))
	}
}

enum Text {
	Word(String),
	Phrase(String),
}

struct WordMatch {
	/// The index the term ends at.
	end: usize,
	negated: bool,
	quoted: bool,
	text: Text,
}

/// `phrase.split(/(?:[\s<()|&!]|:\*)+/)`.
fn split_phrase(phrase: &str) -> Vec<String> {
	let chars: Vec<char> = phrase.chars().collect();
	let mut parts = vec![String::new()];
	let mut at = 0;
	while at < chars.len() {
		let separator_len = {
			let mut len = 0;
			loop {
				match (chars.get(at + len), chars.get(at + len + 1)) {
					(Some(c), _)
						if is_space(*c) || matches!(c, '<' | '(' | ')' | '|' | '&' | '!') =>
						len += 1,
					(Some(':'), Some('*')) => len += 2,
					_ => break,
				}
			}
			len
		};
		if separator_len > 0 {
			parts.push(String::new());
			at += separator_len;
		} else {
			parts.last_mut().unwrap().push(chars[at]);
			at += 1;
		}
	}
	parts
}

#[cfg(test)]
mod tests {
	use super::{MAX_CHARS, MAX_NESTING, parse};

	/// Every case is the output of `pg-tsquery` 8.4.2 for the same input.
	#[test]
	fn matches_pg_tsquery() {
		let cases = [
			("hello", "hello"),
			("hello world", "hello&world"),
			("two | three", "two|three"),
			("two,three", "two|three"),
			("two or three", "two|three"),
			("book !three", "book&!three"),
			("book -three", "book&!three"),
			("thr:*", "thr:*"),
			("boo*", "boo:*"),
			("(two | three) & book", "(two|three)&book"),
			("a b | c", "a&b|c"),
			("a | b c", "a|b&c"),
			("!(a | b)", "!(a|b)"),
			("foo > bar", "foo<->bar"),
			("foo bar>baz", "foo&bar<->baz"),
			("\"quoted phrase\"", "\"quoted<->phrase\""),
			("o'brien", "obrien"),
			("a and b", "a&b"),
			("a AND b", "a&b"),
			("café über", "café&über"),
			("a & & b", "a&b"),
			("-", "-"),
			("a:b", "a&b"),
			("a<->b", "a&-<->b"),
			("a <2> b", "a&2<->b"),
			("!a", "!a"),
			("- a", "!a"),
			("a !!b", "a&!b"),
			("'x y' z", "\"x<->y\"&z"),
			("(a", "a"),
			("a)", "a"),
			("[a|b]", "a|b"),
			("a ~ b", "a&~&b"),
			("\"abc", "\"abc"),
			("a  b", "a&b"),
			("a&&b", "a&b"),
			("a ||b", "a|b"),
			("foo*bar", "foo:*&bar"),
			("foo:*:*", "foo:*"),
			("(a b) c", "a&b&c"),
			("a (b c)", "a&b&c"),
			("!a | !b", "!a|!b"),
			("a !(b|c)", "a&!(b|c)"),
			("  leading", "leading"),
			("trailing  ", "trailing"),
			("orange apple", "orange&apple"),
			("a or", "a&or"),
			("or a", "or&a"),
			("andy", "andy"),
			("a andy", "a&y"),
			("x:*y", "x:*&y"),
			("he said \"hi there\" ok", "he&said&\"hi<->there\"&ok"),
			("a - b", "a&b"),
			("a -b", "a&!b"),
			("-a -b", "!a&!b"),
			("(a | b) c | d", "(a|b)&c|d"),
			("a | (b c) d", "a|b&c&d"),
			("!(a b) | c", "!(a&b)|c"),
			("a&!b", "a&!b"),
			("a & !(b | c) d", "a&!(b|c)&d"),
			("w1 w2 w3 | w4 w5", "w1&w2&w3|w4&w5"),
			("a<b", "a&b"),
			("a>b>c", "a<->b<->c"),
			("a > > b", "a&b"),
			("foo(bar)", "foo&bar"),
			("x ,, y", "x|y"),
			("\"a b\" | \"c d\"", "\"a<->b\"|\"c<->d\""),
			("\"a (b) c\"", "\"a<->b<->c\""),
			("\"a:*b\"", "\"a<->b\""),
			("!\"a b\"", "!(\"a<->b\")"),
			("-\"a b\"", "!(\"a<->b\")"),
			("a OR b", "a|b"),
			("A Or B", "A|B"),
			("a oR b", "a|b"),
			("ab or cd", "ab|cd"),
			("tom&jerry", "tom&jerry"),
			("tom + jerry", "tom&jerry"),
			("nested ((a|b)&(c|d))", "nested&(a|b)&(c|d)"),
			("'", ""),
			("''", "\"\""),
			("\"\"", "\"\""),
			("a'", "a"),
			("'a", "a"),
			("!-!a", "!a"),
		];
		for (input, expected) in cases {
			assert_eq!(parse(input).unwrap().as_deref(), Some(expected), "{input:?}");
		}
	}

	#[test]
	fn nothing_to_search_for() {
		for input in ["", "   ", "&&", "|||", "()", "!", "!!"] {
			assert_eq!(parse(input).unwrap(), None, "{input:?}");
		}
	}

	/// The cap is on characters, and it is an error, not a cut.
	#[test]
	fn a_search_has_at_most_500_characters() {
		assert_eq!(parse(&"a".repeat(MAX_CHARS)).unwrap(), Some("a".repeat(MAX_CHARS)));
		let error = parse(&"a".repeat(MAX_CHARS + 1)).unwrap_err();
		assert_eq!(error.to_string(), "The search is longer than 500 characters.");
		// 500 characters of two bytes each are under it.
		assert!(parse(&"é".repeat(MAX_CHARS)).is_ok());
		assert!(parse(&"é".repeat(MAX_CHARS + 1)).is_err());
		// So is a long input that is nothing but spaces.
		assert!(parse(&" ".repeat(100_000)).is_err());
	}

	#[test]
	fn groups_nest_at_most_16_deep() {
		for (open, close) in [('(', ')'), ('[', ']')] {
			let nested = |n: usize| {
				format!("{}a{}", open.to_string().repeat(n), close.to_string().repeat(n))
			};
			assert_eq!(parse(&nested(MAX_NESTING)).unwrap().as_deref(), Some("a"));
			let error = parse(&nested(MAX_NESTING + 1)).unwrap_err();
			assert_eq!(error.to_string(), "The search nests groups more than 16 deep.");
			// Nothing has to be closed for the parser to go in.
			assert!(parse(&open.to_string().repeat(MAX_NESTING + 1)).is_err());
		}
		// Many groups side by side are not nested, and a negation does not hide a group.
		assert!(parse(&"(a) ".repeat(100)).is_ok());
		assert!(parse(&format!("{}a", "!(".repeat(MAX_NESTING + 1))).is_err());
		// The parser starts over after what it cannot parse: each attempt is as deep as it goes.
		assert!(parse(&format!("a ) {}b", "(".repeat(MAX_NESTING))).is_ok());
	}

	/// The inputs that cost the old parser minutes, at the length it now allows. Each took a
	/// number of steps that grew with the cube of the length; now the whole lot is a few
	/// milliseconds, and the bound is only there to catch a return to that.
	#[test]
	fn the_worst_input_within_the_cap_is_fast() {
		let at_the_cap =
			|unit: &str| unit.repeat(MAX_CHARS).chars().take(MAX_CHARS).collect::<String>();
		let mut inputs = vec![
			format!("a{}", "<".repeat(MAX_CHARS - 1)),
			format!("a{}b", " ".repeat(MAX_CHARS - 2)),
			format!("&{}>", " ".repeat(MAX_CHARS - 2)),
			format!("<{}>", " ".repeat(MAX_CHARS - 2)),
			format!("<{}>", " <".repeat(MAX_CHARS / 2 - 1)),
			format!("{}a", "(".repeat(MAX_CHARS - 1)),
			format!("{}a", "!".repeat(MAX_CHARS - 1)),
			format!("{}a", "- ".repeat(MAX_CHARS / 2 - 1)),
		];
		for unit in [
			"a ",
			"a|",
			"a&",
			"a>",
			"a !",
			"a -",
			"(a ",
			"a) ",
			"<a",
			": ",
			"*:",
			"a and ",
			"a or ",
			"\"",
			"'a ",
			"\"a b\" ",
			"!(",
			"a:*",
			"a b | c d & ",
			"((a)) ",
			"( ",
			") ",
			"!!",
			"-",
			">",
			"|",
			"&",
			",",
			"or ",
			"and ",
		] {
			inputs.push(at_the_cap(unit));
		}
		let start = std::time::Instant::now();
		for input in &inputs {
			assert!(input.chars().count() <= MAX_CHARS);
			// The answer does not matter here: it may be a group nested too deeply.
			let _ = parse(input);
		}
		assert!(start.elapsed() < std::time::Duration::from_secs(5), "{:?}", start.elapsed());
	}
}
