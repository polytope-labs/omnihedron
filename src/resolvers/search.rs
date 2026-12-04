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

//! Fulltext search resolver.
//!
//! SubQuery's `@fullText` directive creates PostgreSQL functions of the form:
//! `search_{hash}(search text) RETURNS SETOF table`
//!
//! PostGraphile exposes such a function as a connection of the table that takes every
//! argument of the table's own connection (`PgSearchPlugin.ts` marks it sortable), so
//! the field is answered by the same engine as any other connection, with the function
//! as the source of rows.

use std::{collections::HashMap, sync::Arc};

use async_graphql::dynamic::ResolverContext;
use serde_json::Value;

use crate::{
	config::Config,
	introspection::model::TableInfo,
	resolvers::connection::{ConnectionSource, RowSource, resolve_connection},
	sql::{filter::FilterContext, ordering::OrderItem, search::parse},
};

/// A search function and the rows it returns.
pub struct SearchField {
	/// The PostgreSQL name of the function.
	pub function: String,
	pub table: Arc<TableInfo>,
	pub is_historical: bool,
	pub orders: Arc<HashMap<String, OrderItem>>,
	pub relation_keys: Arc<HashMap<String, String>>,
}

/// Resolve a fulltext search query by calling the PostgreSQL search function.
///
/// `search` goes through the `pg-tsquery` parser first; a search with nothing to look
/// for calls the function with `NULL`, which finds nothing.
pub async fn resolve_search(
	ctx: &ResolverContext<'_>,
	field: &SearchField,
	cfg: &Config,
	filter_ctx: &FilterContext,
) -> async_graphql::Result<Value> {
	let query = match ctx.args.get("search").and_then(|v| v.string().ok()) {
		Some(search) => parse(search)?,
		None => None,
	};
	let source = ConnectionSource {
		table: &field.table,
		is_historical: field.is_historical,
		rows: RowSource::Search { function: field.function.clone(), query },
		fixed: vec![],
		inherited: None,
		orders: &field.orders,
		relation_keys: &field.relation_keys,
		edge_extras: vec![],
		extra_columns: vec![],
		nested: false,
	};
	resolve_connection(ctx, source, cfg, filter_ctx).await
}
