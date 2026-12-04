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

//! Output types that exist only because of a column type: the `reg*` scalars and the
//! `{Subtype}Range` objects, as PostGraphile's `PgTypesPlugin` defines them.
//!
//! The other value types (`Interval`, `Point` and the filter inputs) are registered with the
//! scalar filters in [`super::filters`].

use async_graphql::dynamic::*;

use crate::{
	introspection::types::RANGE_TYPES,
	schema::{filters::object_field_resolver, registry::Types},
};

/// The scalars of PostgreSQL's object-identifier types, printed as text.
const REG_SCALARS: &[&str] = &[
	"RegProc",
	"RegProcedure",
	"RegOper",
	"RegOperator",
	"RegClass",
	"RegType",
	"RegRole",
	"RegNamespace",
	"RegConfig",
	"RegDictionary",
];

/// Register the `reg*` scalars and, for each built-in range type, its `{Subtype}Range` object
/// with its `{Subtype}RangeBound`: `{start: {value, inclusive}, end: {value, inclusive}}`.
///
/// A type nothing refers to is dropped from the schema, so a project without such a column
/// does not see them.
pub fn register_value_types(mut builder: Types) -> Types {
	for name in REG_SCALARS {
		builder = builder.register(Scalar::new(*name));
	}

	// `tsrange` and `tstzrange` share one `DatetimeRange`.
	let mut seen = std::collections::HashSet::new();
	for (_, subtype, _) in RANGE_TYPES.iter().filter(|(_, subtype, _)| seen.insert(*subtype)) {
		let bound = format!("{subtype}RangeBound");
		builder = builder
			.register(
				Object::new(&bound)
					.field(Field::new(
						"value",
						TypeRef::named_nn(*subtype),
						object_field_resolver("value"),
					))
					.field(Field::new(
						"inclusive",
						TypeRef::named_nn(TypeRef::BOOLEAN),
						object_field_resolver("inclusive"),
					)),
			)
			.register(
				Object::new(format!("{subtype}Range"))
					.field(Field::new(
						"start",
						TypeRef::named(&bound),
						object_field_resolver("start"),
					))
					.field(Field::new("end", TypeRef::named(&bound), object_field_resolver("end"))),
			);
	}
	builder
}
