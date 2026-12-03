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

//! SubQuery's `hashName` and `blake2AsHex(text, 64)`, which name the metadata tables and the
//! PostgreSQL channels the indexer notifies (`@subql/utils` `query/metadata.js`).
//!
//! The `64` in `blake2AsHex(text, 64)` is a length in *bits*: the hash is 8 bytes, written as
//! `0x` and 16 hex digits.

use blake2::{
	Blake2b512, Blake2bVar, Digest,
	digest::{Update, VariableOutput},
};
use sha3::Keccak256;

/// The bytes `blake2AsHex` hashes for a string: a `0x`-prefixed string of whole hex bytes is
/// those bytes (a Substrate genesis hash), anything else is its UTF-8 text (an EVM chain id).
fn hash_input(text: &str) -> Vec<u8> {
	text.strip_prefix("0x")
		.filter(|digits| digits.len() % 2 == 0 && digits.bytes().all(|b| b.is_ascii_hexdigit()))
		.and_then(|digits| hex::decode(digits).ok())
		.unwrap_or_else(|| text.as_bytes().to_vec())
}

/// `blake2AsHex(text, 64)`: `0x` and the 64-bit BLAKE2b hash of `text`.
pub fn blake2_as_hex_64(text: &str) -> String {
	let mut hasher = Blake2bVar::new(8).expect("8 is a valid BLAKE2b output size");
	hasher.update(&hash_input(text));
	let mut hash = [0u8; 8];
	hasher.finalize_variable(&mut hash).expect("the output has the size asked for");
	format!("0x{}", hex::encode(hash))
}

/// `hashName(schema, type, tableName)`: the name of the PostgreSQL function, trigger or
/// notification channel SubQuery's indexer creates for a table, cut to the 63 characters an
/// identifier may have.
pub fn hash_name(schema: &str, channel_type: &str, table: &str) -> String {
	let mut name = blake2_as_hex_64(&format!("{schema}_{table}_{channel_type}"));
	name.truncate(63);
	name
}

/// What Omniplex names a chain's metadata table after: `0x` and the first 8 bytes of the
/// Keccak-256 hash of the chain's name (`table` in `omniplex/src/metadata.rs`). SubQuery uses
/// [`blake2_as_hex_64`] of the chain's id instead, so no SubQuery table has such a name.
pub fn keccak_as_hex_64(text: &str) -> String {
	format!("0x{}", hex::encode(&Keccak256::digest(text)[..8]))
}

/// The channel omnihedron 1.x listened on for schema changes: the 512-bit BLAKE2b hash of the
/// same text, in hex without `0x`, cut to 63 characters. SubQuery never notifies it, but Omniplex
/// was written against 1.x and announces its new tables there.
pub fn schema_channel_1x(schema: &str) -> String {
	let mut name = hex::encode(Blake2b512::digest(format!("{schema}__metadata_schema_channel")));
	name.truncate(63);
	name
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn keccak_names_match_the_ones_omniplex_creates() {
		// `cast keccak <chain>`, first 8 bytes, for an EVM chain id and a Substrate chain name.
		assert_eq!(keccak_as_hex_64("8453"), "0xdc6d870a204e4389");
		assert_eq!(keccak_as_hex_64("Hyperbridge (Nexus)"), "0x1867da0954c96ede");
	}

	#[test]
	fn the_1x_schema_channel_is_the_one_omniplex_notifies() {
		// The value Omniplex asserts in `omniplex/src/metadata.rs`.
		assert_eq!(
			schema_channel_1x("app"),
			"9d679a5c8ab87467a7e5a14e0e727eb318af1e19cdf781e2aafa793629461a4"
		);
	}

	#[test]
	fn channel_names_match_the_ones_the_indexer_notifies() {
		// Taken from the trigger functions in the database SubQuery's indexer prepared.
		assert_eq!(hash_name("app", "schema_channel", "_metadata"), "0x994027c3368521d2");
		assert_eq!(hash_name("edge", "schema_channel", "_metadata"), "0xbf10d136fe0348a3");
		assert_eq!(hash_name("edge", "notify_channel", "items"), "0x2675374927aececa");
	}

	#[test]
	fn whole_hex_bytes_are_hashed_as_bytes() {
		assert_eq!(hash_input("0x0102"), vec![1, 2]);
		assert_eq!(hash_input("0x"), Vec::<u8>::new());
		// Odd length, or not hex: the text.
		assert_eq!(hash_input("0x012"), b"0x012".to_vec());
		assert_eq!(hash_input("0xzz"), b"0xzz".to_vec());
		assert_eq!(hash_input("97"), b"97".to_vec());
	}
}
