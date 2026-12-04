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

//! HTTP request bodies and query strings, parsed the way the TypeScript service's Express stack
//! parses them.
//!
//! NestJS installs `body-parser`'s `json()` and `urlencoded({ extended: true })` with their
//! default 100 kB limit, and Apollo Server adds a second `json()`. This module reproduces what
//! they accept (`Content-Type`, charset, `Content-Encoding`, size), what they reject and with
//! which status, and the shape of the object they hand to Apollo.

use std::io::Read;

use bytes::Bytes;
use flate2::read::{GzDecoder, ZlibDecoder};
use serde_json::{Map, Value};

/// body-parser's default `limit` (`'100kb'`).
pub const BODY_LIMIT: usize = 100 * 1024;

/// body-parser's default `parameterLimit` for urlencoded bodies.
const PARAMETER_LIMIT: usize = 1000;

/// A request the body parsers rejected, as Nest's exception filter renders it.
#[derive(Debug, PartialEq, Eq)]
pub struct BodyError {
	pub status: u16,
	pub message: String,
	/// JSON syntax errors carry `"error": "Bad Request"`; the others do not.
	pub named: bool,
}

impl BodyError {
	fn new(status: u16, message: impl Into<String>) -> Self {
		Self { status, message: message.into(), named: false }
	}

	/// The JSON body the client receives.
	pub fn body(&self) -> String {
		let message = serde_json::to_string(&self.message).unwrap_or_default();
		let name = if self.named { ",\"error\":\"Bad Request\"" } else { "" };
		format!("{{\"statusCode\":{},\"message\":{message}{name}}}", self.status)
	}
}

impl BodyError {
	pub fn too_large() -> Self {
		Self::new(413, "request entity too large")
	}
}

/// The media type of a `Content-Type` header, lower-cased and without parameters.
fn essence(content_type: &str) -> String {
	content_type.split(';').next().unwrap_or_default().trim().to_ascii_lowercase()
}

/// A parameter of a `Content-Type` header, e.g. `charset`.
fn parameter(content_type: &str, name: &str) -> Option<String> {
	content_type.split(';').skip(1).find_map(|p| {
		let (key, value) = p.split_once('=')?;
		key.trim()
			.eq_ignore_ascii_case(name)
			.then(|| value.trim().trim_matches('"').to_owned())
	})
}

/// What `req.body` ends up holding after Nest's and Apollo's body parsers.
///
/// Anything they do not recognise leaves an empty object, which Apollo then rejects as a missing
/// body. `content_length` is the declared length, when there is one.
pub fn parse_body(
	content_type: Option<&str>,
	content_encoding: Option<&str>,
	content_length: Option<usize>,
	body: Bytes,
) -> Result<Value, BodyError> {
	let empty = || Value::Object(Map::new());
	let Some(content_type) = content_type else { return Ok(empty()) };
	let kind = essence(content_type);
	if kind != "application/json" && kind != "application/x-www-form-urlencoded" {
		return Ok(empty());
	}

	let charset = parameter(content_type, "charset").unwrap_or_else(|| "utf-8".into());
	if !charset.to_ascii_lowercase().starts_with("utf-") {
		return Err(BodyError::new(
			415,
			format!("unsupported charset \"{}\"", charset.to_ascii_uppercase()),
		));
	}

	let encoding = content_encoding.unwrap_or("identity").trim().to_ascii_lowercase();
	let raw = match encoding.as_str() {
		"identity" => {
			if content_length.is_some_and(|n| n > BODY_LIMIT) || body.len() > BODY_LIMIT {
				return Err(BodyError::too_large());
			}
			body.to_vec()
		},
		"gzip" | "x-gzip" => inflate(GzDecoder::new(&body[..]))?,
		"deflate" => inflate(ZlibDecoder::new(&body[..]))?,
		other => {
			return Err(BodyError::new(415, format!("unsupported content encoding \"{other}\"")));
		},
	};

	// Only UTF-8 is decoded; the other `utf-*` charsets the parser lets through would be decoded
	// by iconv, and nobody sends GraphQL that way.
	if charset.to_ascii_lowercase().replace('_', "-") != "utf-8" &&
		charset.to_ascii_lowercase() != "utf8"
	{
		return Err(syntax_error("Unexpected token in JSON"));
	}
	let text = String::from_utf8_lossy(&raw);
	let text = text.strip_prefix('\u{feff}').unwrap_or(&text);

	if kind == "application/json" {
		if text.is_empty() {
			return Ok(empty());
		}
		// `strict`: only objects and arrays are accepted at the top level.
		match text.trim_start_matches([' ', '\t', '\n', '\r']).chars().next() {
			Some('{') | Some('[') => {},
			Some(c) => {
				return Err(syntax_error(format!(
					"Unexpected token '{c}', \"{}\" is not valid JSON",
					text.chars().take(10).collect::<String>()
				)));
			},
			None => return Err(syntax_error("Unexpected end of JSON input")),
		}
		serde_json::from_str(text).map_err(|e| syntax_error(e.to_string()))
	} else {
		let pairs: Vec<(String, String)> = form_urlencoded::parse(text.as_bytes())
			.map(|(k, v)| (k.into_owned(), v.into_owned()))
			.collect();
		if pairs.len() > PARAMETER_LIMIT {
			return Err(BodyError::new(413, "too many parameters"));
		}
		Ok(Value::Object(qs(pairs)))
	}
}

fn syntax_error(message: impl Into<String>) -> BodyError {
	BodyError { status: 400, message: message.into(), named: true }
}

/// Inflate a request body, refusing to produce more than [`BODY_LIMIT`] bytes.
fn inflate(decoder: impl Read) -> Result<Vec<u8>, BodyError> {
	let mut out = Vec::new();
	let mut limited = decoder.take(BODY_LIMIT as u64 + 1);
	limited
		.read_to_end(&mut out)
		.map_err(|e| BodyError::new(400, zlib_message(&e)))?;
	if out.len() > BODY_LIMIT {
		return Err(BodyError::too_large());
	}
	Ok(out)
}

fn zlib_message(error: &std::io::Error) -> String {
	let text = error.to_string();
	if text.contains("header") || text.contains("magic") || text.contains("invalid gzip") {
		"incorrect header check".into()
	} else {
		text
	}
}

/// The query string of a request, as `req.query` (the `qs` module) hands it to Apollo.
pub fn parse_query_string(query: Option<&str>) -> Value {
	let pairs: Vec<(String, String)> = form_urlencoded::parse(query.unwrap_or_default().as_bytes())
		.take(PARAMETER_LIMIT)
		.map(|(k, v)| (k.into_owned(), v.into_owned()))
		.collect();
	Value::Object(qs(pairs))
}

/// `qs.parse` for the cases that matter here: a repeated key becomes an array, and `a[b]=1`
/// nests.
fn qs(pairs: Vec<(String, String)>) -> Map<String, Value> {
	let mut root = Map::new();
	for (key, value) in pairs {
		if key.is_empty() {
			continue;
		}
		let (base, rest) = match key.find('[') {
			Some(i) if i > 0 && key.ends_with(']') => (&key[..i], Some(&key[i + 1..key.len() - 1])),
			_ => (key.as_str(), None),
		};
		let value = Value::String(value);
		match rest {
			None => match root.get_mut(base) {
				Some(Value::Array(items)) => items.push(value),
				Some(existing) => {
					let first = existing.take();
					*existing = Value::Array(vec![first, value]);
				},
				None => {
					root.insert(base.to_owned(), value);
				},
			},
			Some(inner) => {
				let slot = root.entry(base.to_owned()).or_insert_with(|| Value::Object(Map::new()));
				if let Value::Object(object) = slot {
					// One level of nesting covers `variables[f]=1`; deeper keys stay literal.
					object.insert(inner.to_owned(), value);
				}
			},
		}
	}
	root
}

#[cfg(test)]
mod tests {
	use std::io::Write;

	use super::*;

	const JSON: Option<&str> = Some("application/json");

	fn body(
		content_type: Option<&str>,
		encoding: Option<&str>,
		data: &[u8],
	) -> Result<Value, BodyError> {
		parse_body(content_type, encoding, Some(data.len()), Bytes::copy_from_slice(data))
	}

	#[test]
	fn json_objects_and_arrays_parse() {
		assert_eq!(body(JSON, None, br#"{"query":"{a}"}"#).unwrap()["query"], "{a}");
		assert!(body(JSON, None, br#"[{"query":"{a}"}]"#).unwrap().is_array());
	}

	#[test]
	fn other_content_types_leave_an_empty_object() {
		for ct in [
			None,
			Some("text/plain"),
			Some("application/graphql"),
			Some("application/graphql+json"),
			Some("multipart/form-data; boundary=x"),
			Some("text/json"),
		] {
			assert_eq!(
				body(ct, None, br#"{"query":"{a}"}"#).unwrap(),
				serde_json::json!({}),
				"{ct:?}"
			);
		}
	}

	#[test]
	fn content_type_matching_ignores_case_and_parameters() {
		for ct in [
			"APPLICATION/JSON",
			"application/json; charset=utf-8",
			"application/json;charset=UTF-8",
		] {
			assert!(body(Some(ct), None, br#"{"a":1}"#).unwrap().is_object(), "{ct}");
		}
	}

	#[test]
	fn top_level_scalars_are_syntax_errors() {
		for data in [&b"null"[..], b"42", b"\"hello\"", b"true", b"query"] {
			let error = body(JSON, None, data).unwrap_err();
			assert_eq!((error.status, error.named), (400, true), "{data:?}");
		}
		assert_eq!(body(JSON, None, b"   ").unwrap_err().message, "Unexpected end of JSON input");
	}

	#[test]
	fn empty_body_is_an_empty_object() {
		assert_eq!(body(JSON, None, b"").unwrap(), serde_json::json!({}));
	}

	#[test]
	fn byte_order_mark_is_ignored() {
		assert!(body(JSON, None, b"\xef\xbb\xbf{\"a\":1}").unwrap().is_object());
	}

	#[test]
	fn size_limit_is_100_kib_inclusive() {
		let padded = |len: usize| {
			let mut data = br#"{"query":"{ a } #"#.to_vec();
			data.resize(len - 2, b'x');
			data.extend_from_slice(b"\"}");
			data
		};
		let data = padded(BODY_LIMIT + 1);
		assert_eq!(data.len(), BODY_LIMIT + 1);
		let error = body(JSON, None, &data).unwrap_err();
		assert_eq!(
			(error.status, error.body()),
			(413, r#"{"statusCode":413,"message":"request entity too large"}"#.into())
		);
		assert!(body(JSON, None, &padded(BODY_LIMIT)).is_ok());
	}

	#[test]
	fn unsupported_charset_and_encoding_are_415() {
		assert_eq!(
			body(Some("application/json; charset=latin1"), None, b"{}").unwrap_err().body(),
			r#"{"statusCode":415,"message":"unsupported charset \"LATIN1\""}"#
		);
		assert_eq!(body(JSON, Some("br"), b"{}").unwrap_err().status, 415);
		assert_eq!(
			body(JSON, Some("foo"), b"{}").unwrap_err().message,
			"unsupported content encoding \"foo\""
		);
	}

	fn gzip(data: &[u8]) -> Vec<u8> {
		let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
		e.write_all(data).unwrap();
		e.finish().unwrap()
	}

	#[test]
	fn gzip_and_deflate_bodies_are_inflated() {
		assert!(body(JSON, Some("gzip"), &gzip(br#"{"a":1}"#)).unwrap().is_object());
		let mut e = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
		e.write_all(br#"{"a":1}"#).unwrap();
		assert!(body(JSON, Some("deflate"), &e.finish().unwrap()).unwrap().is_object());
	}

	#[test]
	fn the_limit_applies_to_inflated_bytes() {
		let big = vec![b' '; BODY_LIMIT * 2];
		assert_eq!(body(JSON, Some("gzip"), &gzip(&big)).unwrap_err().status, 413);
	}

	#[test]
	fn corrupt_gzip_is_a_400_without_an_error_name() {
		let error = body(JSON, Some("gzip"), b"not gzip").unwrap_err();
		assert_eq!((error.status, error.named), (400, false));
	}

	#[test]
	fn urlencoded_bodies_become_objects() {
		let v = body(
			Some("application/x-www-form-urlencoded"),
			None,
			b"query=%7B+a+%7D&operationName=",
		)
		.unwrap();
		assert_eq!(v, serde_json::json!({"query": "{ a }", "operationName": ""}));
	}

	#[test]
	fn qs_nests_one_level_and_collects_repeats() {
		let v = parse_query_string(Some("variables[f]=1&a=1&a=2&b=x"));
		assert_eq!(v, serde_json::json!({"variables": {"f": "1"}, "a": ["1", "2"], "b": "x"}));
		assert_eq!(parse_query_string(None), serde_json::json!({}));
	}
}
