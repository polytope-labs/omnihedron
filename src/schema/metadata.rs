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

//! `_Metadata` and `_Metadatas` GraphQL type registration.
//!
//! Registers the bespoke SubQuery metadata types that are always present in
//! the schema regardless of the indexed project's table structure.  These types
//! are not derived from introspection — their shape is fixed by the SubQuery
//! protocol, and they are the ones `GetMetadataPlugin.ts` declares.

use async_graphql::{Value as GqlValue, dynamic::*};
use serde_json::Value;

use crate::sql::values::output_value;

/// A field whose value is the key of the same name in the parent metadata object, converted the
/// way the GraphQL scalar `ty` converts it (a number is printed by `Date` and `BigInt`, an `Int`
/// must be whole and fit 32 bits). A key that is absent or `null` is `null`.
fn scalar_field(name: &'static str, ty: &'static str) -> Field {
	Field::new(name, TypeRef::named(ty), move |ctx| {
		FieldFuture::new(async move {
			let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
			match parent.get(name) {
				Some(value) => output_value(ty, false, false, value),
				None => Ok(None),
			}
		})
	})
}

/// `dynamicDatasources: [JSON]`: a list is returned as it is, `null` stays `null`. Anything else
/// is not iterable, and graphql-js refuses it.
fn dynamic_datasources_field() -> Field {
	Field::new("dynamicDatasources", TypeRef::named_list("JSON"), |ctx| {
		FieldFuture::new(async move {
			let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
			match parent.get("dynamicDatasources") {
				None | Some(Value::Null) => Ok(None),
				Some(Value::Array(items)) => Ok(Some(GqlValue::List(
					items
						.iter()
						.map(|item| GqlValue::from_json(item.clone()).unwrap_or_default())
						.collect(),
				))),
				Some(_) => Err(async_graphql::Error::new(
					"Expected Iterable, but did not find one for field \"_Metadata.dynamicDatasources\".",
				)),
			}
		})
	})
}

/// Register the `_Metadata` type and `_Metadatas` type into the schema builder.
pub fn register_metadata_types(builder: SchemaBuilder) -> SchemaBuilder {
	let table_estimate = Object::new("TableEstimate")
		.field(scalar_field("table", TypeRef::STRING))
		.field(scalar_field("estimate", TypeRef::INT));

	// The fields and their order are those of `_Metadata` in `GetMetadataPlugin.ts`.
	let metadata = Object::new("_Metadata")
		.field(scalar_field("lastProcessedHeight", TypeRef::INT))
		.field(scalar_field("lastProcessedTimestamp", "Date"))
		.field(scalar_field("targetHeight", TypeRef::INT))
		.field(scalar_field("chain", TypeRef::STRING))
		.field(scalar_field("specName", TypeRef::STRING))
		.field(scalar_field("genesisHash", TypeRef::STRING))
		.field(scalar_field("startHeight", TypeRef::INT))
		.field(scalar_field("indexerHealthy", TypeRef::BOOLEAN))
		.field(scalar_field("indexerNodeVersion", TypeRef::STRING))
		.field(scalar_field("queryNodeVersion", TypeRef::STRING))
		.field(Field::new("rowCountEstimate", TypeRef::named_list("TableEstimate"), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
				Ok(parent.get("rowCountEstimate").and_then(Value::as_array).map(|estimates| {
					FieldValue::list(estimates.iter().cloned().map(FieldValue::owned_any))
				}))
			})
		}))
		.field(dynamic_datasources_field())
		.field(scalar_field("evmChainId", TypeRef::STRING))
		.field(scalar_field("deployments", "JSON"))
		.field(scalar_field("lastFinalizedVerifiedHeight", TypeRef::INT))
		.field(scalar_field("unfinalizedBlocks", TypeRef::STRING))
		.field(scalar_field("lastCreatedPoiHeight", TypeRef::INT))
		.field(scalar_field("latestSyncedPoiHeight", TypeRef::INT))
		.field(scalar_field("dbSize", "BigInt"));

	// `GetMetadataPlugin.ts` declares `_MetadatasEdge` although `_Metadatas` has no `edges`, so the
	// type is listed by introspection and nothing can select it. async-graphql drops a type nothing
	// refers to, unless it has a federation key.
	let metadatas_edge = Object::new("_MetadatasEdge")
		.key("cursor")
		.field(scalar_field("cursor", "Cursor"))
		.field(Field::new("node", TypeRef::named("_Metadata"), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
				Ok(parent.get("node").cloned().map(FieldValue::owned_any))
			})
		}));

	let metadatas = Object::new("_Metadatas")
		.field(Field::new("totalCount", TypeRef::named_nn(TypeRef::INT), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
				let count = parent.get("totalCount").and_then(Value::as_i64).unwrap_or(0);
				Ok(Some(GqlValue::Number(count.into())))
			})
		}))
		.field(Field::new("nodes", TypeRef::named_list_nn("_Metadata"), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<Value>()?;
				let nodes =
					parent.get("nodes").and_then(Value::as_array).cloned().unwrap_or_default();
				Ok(Some(FieldValue::list(nodes.into_iter().map(FieldValue::owned_any))))
			})
		}));

	builder
		.register(table_estimate)
		.register(metadata)
		.register(metadatas_edge)
		.register(metadatas)
}
