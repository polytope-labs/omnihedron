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

//! The historical value of a request (`blockHeight` / `timestamp`).
//!
//! `PgBlockHeightPlugin.ts` passes the client's string to PostgreSQL as `$n::bigint`
//! without looking at it: an invalid value is a database error, `" 10 "` is 10 and an
//! explicit `null` matches no row (`_block_range @> NULL`). A [`Height`] keeps the raw
//! value for the same reason.

use serde_json::Value;

/// The default of the argument: the open end of every `_block_range`.
pub const LATEST: &str = "9223372036854775807";

/// Key under which an entity carries the height it was read at, so the relations below
/// it read at the same height.
pub const HEIGHT_KEY: &str = "_block_height";

/// The value of a historical argument.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Height {
	/// The string as sent.
	At(String),
	/// An explicit `null`.
	Null,
}

impl Height {
	pub fn latest() -> Self {
		Height::At(LATEST.to_string())
	}

	/// The parameter that binds this height, as an entity remembers it.
	pub fn param(&self) -> Value {
		match self {
			Height::At(raw) => Value::String(raw.clone()),
			Height::Null => Value::Null,
		}
	}

	/// The SQL for this height as a `bigint`. `bind` binds the client's string and returns its
	/// placeholder; PostgreSQL casts it, so an invalid value is an error. A `null` is written
	/// as such: a bound one would have the type of text, which `bigint` does not accept.
	pub fn sql(&self, bind: impl FnOnce(Value) -> String) -> String {
		match self {
			Height::At(raw) => format!("{}::bigint", bind(Value::String(raw.clone()))),
			Height::Null => "NULL::bigint".to_string(),
		}
	}

	/// The height an entity was read at, from its row (see [`HEIGHT_KEY`]).
	pub fn of_entity(entity: &Value) -> Option<Height> {
		match entity.get(HEIGHT_KEY)? {
			Value::String(raw) => Some(Height::At(raw.clone())),
			_ => Some(Height::Null),
		}
	}

	/// Remember this height on an entity.
	pub fn stamp(&self, entity: &mut Value) {
		if let Value::Object(map) = entity {
			map.insert(HEIGHT_KEY.to_string(), self.param());
		}
	}
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;

	#[test]
	fn an_entity_remembers_its_height() {
		let mut entity = json!({"id": "a"});
		assert_eq!(Height::of_entity(&entity), None);
		Height::At(" 10 ".into()).stamp(&mut entity);
		assert_eq!(Height::of_entity(&entity), Some(Height::At(" 10 ".into())));
		Height::Null.stamp(&mut entity);
		assert_eq!(Height::of_entity(&entity), Some(Height::Null));
	}
}
