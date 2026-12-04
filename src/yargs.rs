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

//! The TypeScript service reads its command line with yargs, `.env('SUBQL_QUERY')`. Deployments
//! written for it use spellings clap does not know, so the command line is rewritten into the
//! canonical form clap parses before clap sees it:
//!
//! - a boolean is `--flag`, `--flag true`, `--flag false`, `--flag=true`, `--flag=false` or
//!   `--no-flag`; with an explicit value it is true only when the value is exactly `true`
//!   (`--flag=1`, `--flag=yes`, `--flag=TRUE` are false), and the last occurrence wins;
//! - an option can be spelled in camelCase (`--queryLimit`) and takes its value after `=` or as the
//!   next word, which may be a negative number;
//! - options nobody defined (`--bogus`, `-z`) and positional words are ignored, as they are not an
//!   error in yargs; the one positional that means something is the `healthcheck` subcommand;
//! - the environment supplies what the command line does not: `SUBQL_QUERY_QUERY_LIMIT` is
//!   `--query-limit`, and the same boolean rule applies to its value.
//!
//! Numbers are read the way JavaScript's `Number()` reads them (`1e3`, `0x10`, `010`), see
//! [`number`].

use std::collections::HashMap;

/// An option as the command line sees it.
struct Opt {
	long: String,
	short: Option<char>,
	boolean: bool,
}

fn options(cmd: &clap::Command) -> Vec<(Opt, Vec<String>)> {
	cmd.get_arguments()
		.filter_map(|arg| {
			let long = arg.get_long()?.to_owned();
			if matches!(long.as_str(), "help" | "version") {
				return None;
			}
			let aliases = arg
				.get_all_aliases()
				.unwrap_or_default()
				.into_iter()
				.map(str::to_owned)
				.collect();
			let boolean =
				arg.get_num_args().is_some_and(|n| n.min_values() == 0 && n.max_values() == 1);
			Some((Opt { long, short: arg.get_short(), boolean }, aliases))
		})
		.collect()
}

/// `queryLimit` is `query-limit`.
fn kebab(camel: &str) -> String {
	let mut out = String::new();
	for c in camel.chars() {
		if c.is_ascii_uppercase() {
			out.push('-');
			out.push(c.to_ascii_lowercase());
		} else {
			out.push(c);
		}
	}
	out
}

/// Whether yargs takes `word` as the value of the option before it. A word that starts with `-`
/// is another option, unless it is a negative number.
fn is_value(word: &str) -> bool {
	!word.starts_with('-') || word.len() > 1 && number(word).is_some()
}

/// A boolean's value in the form yargs reads it: only `true` is true.
fn truth(value: &str) -> &'static str {
	if value == "true" { "true" } else { "false" }
}

/// Rewrite `args` (with the program name first) into the form clap parses.
///
/// `command` is the clap definition, whose options say what exists and which are booleans;
/// `env` looks up an environment variable.
pub fn normalize(
	command: &clap::Command,
	args: &[String],
	env: &dyn Fn(&str) -> Option<String>,
) -> Vec<String> {
	read(command, args, env).0
}

/// The options yargs ignores because nobody defined them (`--bogus`, `--no-bogus`, `-z`), as they
/// were written. Ignoring them is what the TypeScript service does, and so a misspelt flag
/// (`--unsfae`) takes no effect and says nothing there: the caller can say so.
pub fn ignored_flags(command: &clap::Command, args: &[String]) -> Vec<String> {
	read(command, args, &|_| None).1
}

/// [`normalize`], and the options it ignored.
fn read(
	command: &clap::Command,
	args: &[String],
	env: &dyn Fn(&str) -> Option<String>,
) -> (Vec<String>, Vec<String>) {
	let Some((program, rest)) = args.split_first() else { return (Vec::new(), Vec::new()) };
	// A subcommand has its own options, and clap alone is right about them.
	if rest.first().is_some_and(|a| a == "healthcheck") {
		return (args.to_vec(), Vec::new());
	}
	let mut ignored: Vec<String> = Vec::new();
	let table = options(command);
	let find = |name: &str| -> Option<&Opt> {
		let name = if table.iter().any(|(o, a)| o.long == name || a.iter().any(|x| x == name)) {
			name.to_owned()
		} else {
			kebab(name)
		};
		table
			.iter()
			.find(|(o, a)| o.long == name || a.iter().any(|x| *x == name))
			.map(|(o, _)| o)
	};

	/// The options given so far, in the order they first appeared; a repeat replaces the value.
	#[derive(Default)]
	struct Given {
		values: HashMap<String, String>,
		order: Vec<String>,
	}
	impl Given {
		fn set(&mut self, long: &str, value: impl Into<String>) {
			if self.values.insert(long.to_owned(), value.into()).is_none() {
				self.order.push(long.to_owned());
			}
		}
	}

	let mut given = Given::default();
	let mut passthrough: Vec<String> = Vec::new();

	let mut i = 0;
	while i < rest.len() {
		let word = rest[i].as_str();
		i += 1;
		if word == "--" {
			break;
		}
		if matches!(word, "--help" | "-h" | "--version" | "-V") {
			passthrough.push(word.to_owned());
		} else if word == "healthcheck" {
			// Kept for clap, which rejects it next to the server's own options.
			passthrough.push(word.to_owned());
		} else if let Some(body) = word.strip_prefix("--") {
			let (name, inline) = match body.split_once('=') {
				Some((name, value)) => (name, Some(value)),
				None => (body, None),
			};
			let exact = find(name);
			let negated = match (exact, inline) {
				(None, None) => name.strip_prefix("no-").and_then(find).filter(|o| o.boolean),
				_ => None,
			};
			if let Some(opt) = negated {
				given.set(&opt.long, "false");
			} else if let Some(opt) = exact.filter(|o| o.boolean) {
				let value = match inline {
					Some(v) => truth(v),
					None => match rest.get(i).map(String::as_str) {
						Some(next @ ("true" | "false")) => {
							i += 1;
							truth(next)
						},
						_ => "true",
					},
				};
				given.set(&opt.long, value);
			} else if let Some(opt) = exact {
				match (inline, rest.get(i)) {
					(Some(v), _) => given.set(&opt.long, v),
					(None, Some(next)) if is_value(next) => {
						i += 1;
						given.set(&opt.long, next.as_str());
					},
					// No value at all leaves the option as it was.
					_ => {},
				}
			} else {
				ignored.push(format!("--{name}"));
				if inline.is_none() && rest.get(i).is_some_and(|next| is_value(next)) {
					// An option nobody defined takes the word after it, if that is not an option.
					i += 1;
				}
			}
		} else if word.len() > 1 &&
			word.starts_with('-') &&
			!word[1..].starts_with(|c: char| c.is_ascii_digit())
		{
			let letter = word[1..].chars().next();
			let Some(opt) = table.iter().map(|(o, _)| o).find(|o| o.short == letter) else {
				ignored.extend(letter.map(|letter| format!("-{letter}")));
				continue;
			};
			let attached = word[1 + letter.map_or(0, char::len_utf8)..].trim_start_matches('=');
			if !attached.is_empty() {
				given.set(&opt.long, attached);
			} else if word.ends_with('=') {
				given.set(&opt.long, "");
			} else if let Some(next) = rest.get(i).filter(|n| is_value(n)) {
				i += 1;
				given.set(&opt.long, next.as_str());
			}
		}
		// Anything else is a positional word, which yargs does not mind.
	}

	for (opt, _) in &table {
		if given.values.contains_key(&opt.long) {
			continue;
		}
		let upper = opt.long.to_ascii_uppercase();
		let names =
			[format!("SUBQL_QUERY_{}", upper.replace('-', "_")), format!("SUBQL_QUERY_{upper}")];
		if let Some(value) = names.iter().find_map(|n| env(n)) {
			given.set(&opt.long, if opt.boolean { truth(&value).to_owned() } else { value });
		}
	}

	let mut out = vec![program.clone()];
	out.extend(given.order.iter().map(|long| format!("--{long}={}", given.values[long])));
	out.extend(passthrough);
	(out, ignored)
}

/// JavaScript's `Number(text)`, which is what yargs applies to a numeric option: `1e3`, `0x10`
/// and `010` (ten) are numbers, an empty string is zero, and `abc` is not a number.
pub fn number(text: &str) -> Option<f64> {
	let text = text.trim();
	if text.is_empty() {
		return Some(0.0);
	}
	let radix = |digits: &str, radix| u64::from_str_radix(digits, radix).ok().map(|n| n as f64);
	match text.get(..2) {
		Some("0x" | "0X") => return radix(&text[2..], 16),
		Some("0o" | "0O") => return radix(&text[2..], 8),
		Some("0b" | "0B") => return radix(&text[2..], 2),
		_ => {},
	}
	let value: f64 = text.parse().ok()?;
	// Rust also reads `inf` and `nan`; JavaScript only reads `Infinity`.
	(value.is_finite() || text.trim_start_matches(['+', '-']) == "Infinity").then_some(value)
}

/// A clap value parser for a whole, non-negative number written the way yargs reads numbers.
pub fn whole<T: TryFrom<u64>>(text: &str) -> Result<T, String> {
	let value = number(text).ok_or_else(|| format!("`{text}` is not a number"))?;
	if value < 0.0 || value.fract() != 0.0 || value > u64::MAX as f64 {
		return Err(format!("`{text}` is not a whole number of at least 0"));
	}
	T::try_from(value as u64).map_err(|_| format!("`{text}` is out of range"))
}

/// [`whole`], but at least 1, for a setting where 0 has a meaning nobody means: PostgreSQL reads a
/// `statement_timeout` of 0 as no timeout, and a pool of no connections never answers. An empty
/// value is 0 to JavaScript's `Number`, and refused the same way.
pub fn positive<T: TryFrom<u64>>(text: &str) -> Result<T, String> {
	if whole::<u64>(text)? == 0 {
		return Err(format!("`{text}` is read as 0, and the value must be at least 1"));
	}
	whole(text)
}

/// JavaScript's `parseInt(text)`: the integer a string starts with, ignoring leading whitespace.
pub fn parse_int(text: &str) -> Option<i64> {
	let text = text.trim_start();
	let (sign, digits) = match text.strip_prefix('-') {
		Some(rest) => (-1, rest),
		None => (1, text.strip_prefix('+').unwrap_or(text)),
	};
	let end = digits.find(|c: char| !c.is_ascii_digit()).unwrap_or(digits.len());
	digits[..end].parse::<i64>().ok().map(|n| sign * n)
}

#[cfg(test)]
mod tests {
	use super::*;

	fn command() -> clap::Command {
		clap::Command::new("t")
			.arg(clap::Arg::new("name").long("name").short('n'))
			.arg(clap::Arg::new("port").long("port").short('p'))
			.arg(clap::Arg::new("query-limit").long("query-limit"))
			.arg(
				clap::Arg::new("unsafe")
					.long("unsafe")
					.alias("unsafe-mode")
					.num_args(0..=1)
					.default_missing_value("true"),
			)
			.arg(
				clap::Arg::new("aggregate")
					.long("aggregate")
					.num_args(0..=1)
					.default_missing_value("true"),
			)
			.arg(
				clap::Arg::new("no-historical")
					.long("no-historical")
					.num_args(0..=1)
					.default_missing_value("true"),
			)
	}

	fn run(args: &[&str], env: &[(&str, &str)]) -> Vec<String> {
		let args: Vec<String> =
			std::iter::once("t").chain(args.iter().copied()).map(Into::into).collect();
		let env: HashMap<String, String> =
			env.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
		normalize(&command(), &args, &|k| env.get(k).cloned())
	}

	/// What yargs ignores is reported, and what it understands is not: a misspelt flag takes no
	/// effect, and `--unsafe 0` is `--unsafe` and a word that is no flag (the recorded answer of
	/// the TypeScript service: `unsafe` true, `_` holding the word).
	#[test]
	fn the_options_yargs_ignores_are_reported() {
		let ignored = |args: &[&str]| {
			let args: Vec<String> =
				std::iter::once("t").chain(args.iter().copied()).map(Into::into).collect();
			ignored_flags(&command(), &args)
		};
		assert_eq!(ignored(&["--name", "app", "--unsfae"]), ["--unsfae"]);
		assert_eq!(
			ignored(&["--bogus=1", "-z", "--no-bogus", "--unsafe", "0", "--bogus", "5"]),
			["--bogus", "-z", "--no-bogus", "--bogus"]
		);
		assert!(
			ignored(&["--unsafe", "--queryLimit", "5", "--no-aggregate", "-n", "x"]).is_empty()
		);
		assert!(ignored(&["--unsafe", "0"]).is_empty());
		assert_eq!(run(&["--unsafe", "0"], &[]), ["t", "--unsafe=true"]);
	}

	#[test]
	fn boolean_forms() {
		for (args, expected) in [
			(&["--unsafe"][..], "--unsafe=true"),
			(&["--unsafe=true"], "--unsafe=true"),
			(&["--unsafe", "true"], "--unsafe=true"),
			(&["--unsafe=false"], "--unsafe=false"),
			(&["--unsafe", "false"], "--unsafe=false"),
			(&["--no-unsafe"], "--unsafe=false"),
			(&["--unsafe=1"], "--unsafe=false"),
			(&["--unsafe=yes"], "--unsafe=false"),
			(&["--unsafe=TRUE"], "--unsafe=false"),
			(&["--unsafe="], "--unsafe=false"),
			(&["--unsafe-mode"], "--unsafe=true"),
			(&["--unsafe", "--no-unsafe"], "--unsafe=false"),
			(&["--no-unsafe", "--unsafe"], "--unsafe=true"),
			(&["--no-aggregate"], "--aggregate=false"),
			(&["--aggregate=false"], "--aggregate=false"),
		] {
			assert_eq!(run(args, &[]), ["t", expected], "{args:?}");
		}
	}

	#[test]
	fn a_boolean_does_not_take_an_arbitrary_next_word() {
		assert_eq!(
			run(&["--unsafe", "extra", "--port", "1"], &[]),
			["t", "--unsafe=true", "--port=1"]
		);
	}

	#[test]
	fn an_option_that_starts_with_no_is_still_an_option() {
		assert_eq!(run(&["--no-historical"], &[]), ["t", "--no-historical=true"]);
		assert_eq!(run(&["--no-historical=false"], &[]), ["t", "--no-historical=false"]);
	}

	#[test]
	fn values_follow_the_option_in_any_form() {
		for args in [
			&["--port", "3001"][..],
			&["--port=3001"],
			&["-p", "3001"],
			&["-p=3001"],
			&["-p3001"],
			&["--port", "3001", "extra"],
		] {
			assert_eq!(run(args, &[]), ["t", "--port=3001"], "{args:?}");
		}
		assert_eq!(run(&["--query-limit", "-5"], &[]), ["t", "--query-limit=-5"]);
		assert_eq!(run(&["--queryLimit", "7"], &[]), ["t", "--query-limit=7"]);
		assert_eq!(run(&["-n", "app"], &[]), ["t", "--name=app"]);
	}

	#[test]
	fn the_last_occurrence_wins_but_keeps_its_place() {
		assert_eq!(
			run(&["--port", "1", "--name", "a", "--port", "2"], &[]),
			["t", "--port=2", "--name=a"]
		);
	}

	#[test]
	fn unknown_options_and_positionals_are_ignored() {
		assert_eq!(
			run(&["--bogus", "--bogus=1", "-z", "foo", "--port", "1"], &[]),
			["t", "--port=1"]
		);
		assert_eq!(run(&["--bogus", "value", "--port", "1"], &[]), ["t", "--port=1"]);
		assert_eq!(run(&["--QUERY-LIMIT", "7", "--query_limit", "7"], &[]), ["t"]);
		assert_eq!(run(&["--port", "1", "--", "--unsafe"], &[]), ["t", "--port=1"]);
	}

	#[test]
	fn the_environment_fills_in_what_the_command_line_leaves() {
		let env = [
			("SUBQL_QUERY_QUERY_LIMIT", "5"),
			("SUBQL_QUERY_UNSAFE", "true"),
			("SUBQL_QUERY_AGGREGATE", "1"),
		];
		assert_eq!(run(&[], &env), ["t", "--query-limit=5", "--unsafe=true", "--aggregate=false"]);
		assert_eq!(run(&["--query-limit", "9"], &env)[1], "--query-limit=9");
		assert_eq!(run(&[], &[("SUBQL_QUERY_QUERY-LIMIT", "5")]), ["t", "--query-limit=5"]);
		assert_eq!(run(&[], &[("subql_query_query_limit", "5")]), ["t"]);
	}

	#[test]
	fn help_and_version_and_the_subcommand_pass_through() {
		assert_eq!(run(&["--help"], &[]), ["t", "--help"]);
		assert_eq!(run(&["-V"], &[]), ["t", "-V"]);
		assert_eq!(run(&["healthcheck", "--url", "x"], &[]), ["t", "healthcheck", "--url", "x"]);
		// Where the server's own options precede the subcommand, clap rejects the combination.
		assert_eq!(run(&["--port", "1", "healthcheck"], &[]), ["t", "--port=1", "healthcheck"]);
	}

	#[test]
	fn numbers_read_like_javascript() {
		for (text, expected) in [
			("5", 5.0),
			("1e3", 1000.0),
			("0x10", 16.0),
			("010", 10.0),
			(" 7 ", 7.0),
			("", 0.0),
			("1.5", 1.5),
			("-5", -5.0),
		] {
			assert_eq!(number(text), Some(expected), "{text:?}");
		}
		for text in ["abc", "1 2", "inf", "nan", "0x", "1e"] {
			assert_eq!(number(text), None, "{text:?}");
		}
		assert_eq!(whole::<usize>("1e3"), Ok(1000));
		assert!(whole::<usize>("-1").is_err());
		assert!(whole::<usize>("1.5").is_err());
		assert!(whole::<u16>("99999").is_err());
		assert_eq!(whole::<u64>("0"), Ok(0));
		assert_eq!(positive::<u64>("1"), Ok(1));
		assert_eq!(positive::<usize>("1e3"), Ok(1000));
		for zero in ["0", "", " ", "0x0", "0.0", "0e5"] {
			assert!(positive::<u64>(zero).unwrap_err().ends_with("must be at least 1"), "{zero:?}");
		}
		assert!(positive::<u64>("-1").is_err());
	}

	#[test]
	fn parse_int_reads_a_leading_integer() {
		assert_eq!(parse_int("4000"), Some(4000));
		assert_eq!(parse_int(" 4000abc"), Some(4000));
		assert_eq!(parse_int("-3"), Some(-3));
		assert_eq!(parse_int("abc"), None);
		assert_eq!(parse_int(""), None);
	}
}
