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
	/// What remains to be parsed.
	input: String,
}

impl Node {
	fn operator(symbol: &'static str, precedence: u8, left: Node, right: Node) -> Node {
		let input = right.input.clone();
		Node {
			kind: Kind::Operator {
				symbol,
				precedence,
				left: Box::new(left),
				right: Box::new(right),
			},
			negated: false,
			input,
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

/// Parse a search string the way `pg-tsquery` does. `None` when nothing in it is a
/// search term.
pub fn parse(input: &str) -> Option<String> {
	let mut node = parse_or(input)?;
	// The tail operator: whatever could not be parsed is skipped, one character at a
	// time, and parsing resumes and is joined with `&`.
	let mut tail = node.input.clone();
	while !tail.is_empty() {
		tail = tail.chars().skip(1).collect();
		if let Some(right) = parse_or(&tail) {
			node = Node::operator("&", PRECEDENCE_AND, node, right);
			tail = node.input.clone();
		}
	}
	Some(node.text())
}

/// `/^\s*(?:[|,]|or)/i`: the length of the match, in characters.
fn match_or(input: &str) -> Option<usize> {
	let chars: Vec<char> = input.chars().collect();
	let start = chars.iter().take_while(|c| is_space(**c)).count();
	match chars.get(start)? {
		'|' | ',' => Some(start + 1),
		'o' | 'O' if matches!(chars.get(start + 1), Some('r' | 'R')) => Some(start + 2),
		_ => None,
	}
}

fn parse_or(input: &str) -> Option<Node> {
	let mut node = parse_and(input)?;
	while !node.input.is_empty() {
		let Some(len) = match_or(&node.input) else { return Some(node) };
		let Some(right) = parse_and(&drop(&node.input, len)) else { return Some(node) };
		node = Node::operator("|", PRECEDENCE_OR, node, right);
	}
	Some(node)
}

/// `/^(?!\s*(?:[|,]|or))(?:[\s&+:|,!-]|and)*/i`: the separator between two terms, which is
/// an `or` instead when the input starts with one. Returns the length of the match and
/// whether it ends in `!` or `-` (a negation of the next term).
fn match_and(input: &str) -> Option<(usize, bool)> {
	if match_or(input).is_some() {
		return None;
	}
	let chars: Vec<char> = input.chars().collect();
	let mut at = 0;
	loop {
		match chars.get(at) {
			Some(c) if is_space(*c) || matches!(c, '&' | '+' | ':' | '|' | ',' | '!' | '-') =>
				at += 1,
			Some('a' | 'A')
				if matches!(chars.get(at + 1), Some('n' | 'N')) &&
					matches!(chars.get(at + 2), Some('d' | 'D')) =>
				at += 3,
			_ => break,
		}
	}
	let negated = at > 0 && matches!(chars[at - 1], '!' | '-');
	Some((at, negated))
}

fn parse_and(input: &str) -> Option<Node> {
	let mut node = parse_followed_by(input)?;
	while !node.input.is_empty() {
		let Some((len, negated)) = match_and(&node.input) else { return Some(node) };
		let Some(mut right) = parse_followed_by(&drop(&node.input, len)) else {
			return Some(node);
		};
		right.negated |= negated;
		node = Node::operator("&", PRECEDENCE_AND, node, right);
	}
	Some(node)
}

fn parse_followed_by(input: &str) -> Option<Node> {
	let mut node = parse_word(input)?;
	while !node.input.is_empty() {
		// `/^\s*>/`
		let rest = node.input.trim_start_matches(is_space);
		let Some(after) = rest.strip_prefix('>') else { return Some(node) };
		let Some(right) = parse_word(after) else { return Some(node) };
		node = Node::operator("<->", PRECEDENCE_FOLLOWED_BY, node, right);
	}
	Some(node)
}

fn parse_word(input: &str) -> Option<Node> {
	let s = input.trim_start_matches(is_space);

	// `/^\s*[!-]*[([]/`: a group.
	let opening = s.chars().take_while(|c| matches!(c, '!' | '-')).count();
	if let Some('(' | '[') = s.chars().nth(opening) {
		let mut node = parse_or(&drop(s, opening + 1))?;
		node.negated |= opening + 1 > 1;
		let rest = node.input.trim_start_matches(is_space);
		node.input = match rest.chars().next() {
			Some(')' | ']') => drop(rest, 1),
			_ => rest.to_string(),
		};
		return Some(node);
	}

	let found = match_word(s)?;
	let after = drop(s, found.length);
	// `/^(\*|:\*)*/`: any number of `*` and `:*` mark a prefix match.
	let mut prefix_len = 0;
	let after_chars: Vec<char> = after.chars().collect();
	loop {
		match (after_chars.get(prefix_len), after_chars.get(prefix_len + 1)) {
			(Some('*'), _) => prefix_len += 1,
			(Some(':'), Some('*')) => prefix_len += 2,
			_ => break,
		}
	}

	let value = match found.text {
		Text::Word(word) => word.replace('\'', ""),
		Text::Phrase(phrase) => format!("\"{}\"", split_phrase(&phrase).join("<->")),
	};
	Some(Node {
		kind: Kind::Word { value, prefix: prefix_len > 0, quoted: found.quoted },
		negated: found.negated,
		input: drop(&after, prefix_len),
	})
}

enum Text {
	Word(String),
	Phrase(String),
}

struct WordMatch {
	length: usize,
	negated: bool,
	quoted: bool,
	text: Text,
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
fn match_word(s: &str) -> Option<WordMatch> {
	let chars: Vec<char> = s.chars().collect();
	let run = |from: usize, test: fn(char) -> bool| -> usize {
		chars[from.min(chars.len())..].iter().take_while(|c| test(**c)).count()
	};
	// Bounds the search for pathological input made only of separators.
	let mut budget = 1_000_000usize;

	for first in (0..=run(0, is_separator)).rev() {
		for second in (0..=run(first, is_negation)).rev() {
			let third_start = first + second;
			// The characters of the third run cannot start a term, so only its full length
			// can be followed by one.
			let third = run(third_start, is_separator);
			let at = third_start + third;
			budget = budget.saturating_sub(1);
			if budget == 0 {
				return None;
			}
			if let Some((length, quoted, text)) = match_term(&chars, at) {
				return Some(WordMatch { length, negated: second > 0, quoted, text });
			}
		}
	}
	None
}

/// The term at `at`: a quoted phrase, or else a word (which may start with a quote when
/// there is no closing one).
fn match_term(chars: &[char], at: usize) -> Option<(usize, bool, Text)> {
	let first = *chars.get(at)?;
	if first == '"' || first == '\'' {
		let closing = chars[at + 1..]
			.iter()
			.take_while(|c| !is_line_end(**c))
			.position(|c| *c == first);
		if let Some(offset) = closing {
			let phrase: String = chars[at + 1..at + 1 + offset].iter().collect();
			return Some((at + offset + 2, true, Text::Phrase(phrase)));
		}
	}
	let len = chars[at..].iter().take_while(|c| is_word(**c)).count();
	if len == 0 {
		return None;
	}
	Some((at + len, false, Text::Word(chars[at..at + len].iter().collect())))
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

/// The input without its first `n` characters.
fn drop(input: &str, n: usize) -> String {
	input.chars().skip(n).collect()
}

#[cfg(test)]
mod tests {
	use super::parse;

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
			assert_eq!(parse(input).as_deref(), Some(expected), "{input:?}");
		}
	}

	#[test]
	fn nothing_to_search_for() {
		for input in ["", "   ", "&&", "|||", "()", "!", "!!"] {
			assert_eq!(parse(input), None, "{input:?}");
		}
	}
}
