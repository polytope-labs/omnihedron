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

use anyhow::Result;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use serde_json::Value;

/// The identifier of a primary-key value in a `nodeId`.
///
/// The reference service writes a `bigint` as a number as long as it is a safe integer in
/// JavaScript, and as a string beyond that; every other type as its JSON form.
pub fn node_id_identifier(value: &Value, is_bigint: bool) -> Value {
	const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;
	if is_bigint {
		let integer = match value {
			Value::String(s) => s.parse::<i64>().ok(),
			Value::Number(n) => n.as_i64(),
			_ => None,
		};
		if let Some(n) = integer.filter(|n| n.abs() <= MAX_SAFE_INTEGER) {
			return Value::from(n);
		}
	}
	value.clone()
}

/// Encode a PostGraphile-compatible `nodeId`: the table's alias and the values of its primary
/// key, as `base64(JSON.stringify([alias, ...identifiers]))`.
///
/// e.g. "asset_teleporteds" + ["a3f2c1d8-..."] → base64('["asset_teleporteds","a3f2c1d8-..."]')
pub fn encode_node_id(alias: &str, identifiers: &[Value]) -> String {
	let mut parts = vec![Value::String(alias.to_string())];
	parts.extend(identifiers.iter().cloned());
	BASE64.encode(Value::Array(parts).to_string().as_bytes())
}

/// Node.js' `Buffer.from(text, "base64")`: lenient where the base64 crate is not. Characters
/// outside the alphabet are skipped, `-` and `_` count as `+` and `/`, padding is optional and
/// whatever follows a `=` is ignored.
fn node_base64_decode(text: &str) -> Vec<u8> {
	let mut bytes = Vec::with_capacity(text.len() * 3 / 4);
	let (mut accumulated, mut bits) = (0u32, 0);
	for c in text.chars() {
		let sextet = match c {
			'A'..='Z' => c as u32 - 'A' as u32,
			'a'..='z' => c as u32 - 'a' as u32 + 26,
			'0'..='9' => c as u32 - '0' as u32 + 52,
			'+' | '-' => 62,
			'/' | '_' => 63,
			'=' => break,
			_ => continue,
		};
		accumulated = (accumulated << 6) | sextet;
		bits += 6;
		if bits >= 8 {
			bits -= 8;
			bytes.push((accumulated >> bits) as u8);
			accumulated &= (1 << bits) - 1;
		}
	}
	bytes
}

/// Decode a `nodeId` into its table alias and primary-key identifiers.
///
/// `None` for anything that is not a JSON array that starts with a string, which the reference
/// service answers with `null` rather than an error.
pub fn decode_node_id(node_id: &str) -> Option<(String, Vec<Value>)> {
	let text = String::from_utf8_lossy(&node_base64_decode(node_id)).into_owned();
	let Value::Array(parts) = serde_json::from_str(&text).ok()? else { return None };
	let mut parts = parts.into_iter();
	let Value::String(alias) = parts.next()? else { return None };
	Some((alias, parts.collect()))
}

/// The message PostGraphile gives for a cursor it cannot read.
pub const INVALID_CURSOR: &str =
	"Invalid cursor, please enter a cursor from a previous request, or null.";

/// Encode a PostGraphile cursor: `base64(JSON.stringify([...prefix, [...values]]))`.
///
/// `prefix` names the ordering the cursor was made under (`["primary_key_asc"]`,
/// `["name_desc"]`, …) and `values` holds the value of every `ORDER BY` expression of
/// the row. A cursor is only meaningful under the ordering that made it, which is how
/// a cursor from another `orderBy` is told apart.
#[cfg(test)]
pub fn encode_cursor(prefix: &[String], values: &[Value]) -> String {
	let mut parts: Vec<Value> = prefix.iter().cloned().map(Value::String).collect();
	parts.push(Value::Array(values.to_vec()));
	encode_value(&Value::Array(parts))
}

/// `base64(JSON.stringify(cursor))` for a cursor already in its JSON form.
pub fn encode_value(cursor: &Value) -> String {
	BASE64.encode(cursor.to_string().as_bytes())
}

/// Decode a cursor the way PostGraphile does: `JSON.parse` of the Node.js
/// `Buffer.from(cursor, "base64")` text. The result is not checked to be an array here;
/// see [`crate::sql::pagination`].
pub fn decode_cursor(cursor: &str) -> Result<Value> {
	let text = String::from_utf8_lossy(&node_base64_decode(cursor)).into_owned();
	serde_json::from_str(&text).map_err(|_| anyhow::anyhow!(INVALID_CURSOR))
}

#[cfg(test)]
mod tests {
	use super::*;
	use serde_json::json;

	#[test]
	fn node_ids_round_trip() {
		let id = encode_node_id("test_authors", &[json!("a-1"), json!(5)]);
		assert_eq!(id, "WyJ0ZXN0X2F1dGhvcnMiLCJhLTEiLDVd");
		assert_eq!(
			decode_node_id(&id),
			Some(("test_authors".to_string(), vec![json!("a-1"), json!(5)]))
		);
	}

	#[test]
	fn node_ids_decode_like_node() {
		let expected = Some(("a".to_string(), vec![json!("1")]));
		// Padding, characters outside the alphabet, whitespace and the URL-safe alphabet are all
		// fine to Node's decoder.
		for id in [
			"WyJhIiwiMSJd",
			"WyJhIiwiMSJd=",
			"WyJh!IiwiMSJd",
			"WyJhIiwi\nMSJd",
			"WyJhIiwiMSJd=garbage",
		] {
			assert_eq!(decode_node_id(id), expected, "{id}");
		}
		// Anything else is not a node id.
		for id in ["", "garbage!!", "e30=", "WzEsMl0=", "W10=", "bnVsbA=="] {
			assert_eq!(decode_node_id(id), None, "{id}");
		}
	}

	#[test]
	fn bigint_identifiers_are_numbers_while_they_are_safe() {
		assert_eq!(node_id_identifier(&json!("42"), true), json!(42));
		assert_eq!(
			node_id_identifier(&json!("9007199254740991"), true),
			json!(9007199254740991i64)
		);
		assert_eq!(node_id_identifier(&json!("9007199254740992"), true), json!("9007199254740992"));
		assert_eq!(node_id_identifier(&json!("a-1"), false), json!("a-1"));
		assert_eq!(node_id_identifier(&json!(7), false), json!(7));
	}

	#[test]
	fn cursors_encode_as_postgraphile_does() {
		// `["id_asc",["author-bob"]]` — the cursor TS gives for `testAuthors(orderBy: ID_ASC)`.
		let cursor = encode_cursor(&["id_asc".to_string()], &[json!("author-bob")]);
		assert_eq!(cursor, "WyJpZF9hc2MiLFsiYXV0aG9yLWJvYiJdXQ==");
	}

	#[test]
	fn several_prefixes_come_before_the_values() {
		let prefix = ["chain_desc".to_string(), "amount_asc".to_string()];
		let cursor = encode_cursor(&prefix, &[json!("EVM-97"), json!(100), json!(null)]);
		let decoded = decode_cursor(&cursor).unwrap();
		assert_eq!(decoded, json!(["chain_desc", "amount_asc", ["EVM-97", 100, null]]));
	}

	#[test]
	fn cursors_decode_what_they_encode() {
		let values = [json!("a\"b"), json!(1.5), json!(true)];
		let decoded = decode_cursor(&encode_cursor(&["x".to_string()], &values)).unwrap();
		assert_eq!(decoded, json!(["x", ["a\"b", 1.5, true]]));
	}

	#[test]
	fn cursors_decode_like_node_buffers() {
		// Unpadded and with a stray character: Node reads both.
		let padded = "WyJpZF9hc2MiLFsiYXV0aG9yLWJvYiJdXQ==";
		let expected = json!(["id_asc", ["author-bob"]]);
		assert_eq!(decode_cursor(padded.trim_end_matches('=')).unwrap(), expected);
		assert_eq!(decode_cursor("WyJpZF9hc2Mi LFsiYXV0aG9yLWJvYiJdXQ==").unwrap(), expected);
	}

	#[test]
	fn garbage_is_an_invalid_cursor() {
		for bad in ["garbage", "e30x", "bm90LWpzb24="] {
			let err = decode_cursor(bad).unwrap_err().to_string();
			assert_eq!(err, INVALID_CURSOR, "{bad}");
		}
	}
}
