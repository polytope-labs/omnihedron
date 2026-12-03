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

//! GraphQL subscriptions, as `PgSubscriptionPlugin` defines them.
//!
//! [`register_subscriptions`] adds one subscription field per entity table, named like the
//! table's connection field. Each listens on the channel SubQuery's indexer notifies for that
//! table ([`hash_name`]) and streams `{Entity}Payload { id mutation_type _entity }` events.
//!
//! - `id: [ID!]` and `mutation: [MutationType!]` filter the events. Giving a list, even an empty
//!   one, filters: an empty list matches nothing.
//! - `_entity` is read again from the table when the event is resolved, by `_id` at the event's
//!   `_block_height` on a historical table and by `id` otherwise, so its values are formatted like
//!   those of any query and reflect the row as it is now (a deleted row is `null`).
//! - Tables whose name contains `_metadata` have no subscription.

use std::sync::Arc;

use async_graphql::{Data, Value as GqlValue, dataloader::DataLoader, dynamic::*};
use deadpool_postgres::Pool;
use futures_util::{StreamExt, future};
use serde_json::Value;
use tokio_stream::wrappers::{BroadcastStream, errors::BroadcastStreamRecvError};
use tracing::{error, warn};

use crate::{
	config::Config,
	db::{RequestClient, hash::hash_name, notifier::Notifier},
	introspection::TableInfo,
	resolvers::dataloader::RelationLoader,
	schema::{
		inflector::{table_to_connection_field, table_to_type_name},
		registry::{Owner, Types},
	},
	sql::values::{row_to_json, select_list, table_info},
};

/// The `data` a subscription's resolvers need, which an HTTP request gets one by one from the
/// pipeline: the schema name, the dataloader for forward relations, and a client. A WebSocket
/// connection serves many events over a long time, so the client takes a pooled connection for
/// one statement at a time and the loader keeps nothing between events.
pub fn session_data(cfg: &Config, pool: &Pool) -> Data {
	let client = Arc::new(RequestClient::pooled(pool.clone()));
	let loader = DataLoader::new(RelationLoader::new(client.clone()), tokio::spawn);
	loader.enable_all_cache(false);
	let mut data = Data::default();
	data.insert(cfg.name.clone());
	data.insert(loader);
	data.insert(client);
	data
}

/// Register subscription fields for every table.
/// Returns the updated builder with a "Subscription" root type added.
pub fn register_subscriptions(
	tables: &[TableInfo],
	pool: Arc<Pool>,
	cfg: Arc<Config>,
	mut builder: Types,
) -> Types {
	let notifier = Notifier::global(&cfg);
	let mut subscription_obj = Subscription::new("Subscription");
	// `Subscription::field` panics on a duplicate name, so skip tables that inflect to a
	// field name already taken (see `FieldNames` in `builder.rs`).
	let mut seen_fields = std::collections::HashSet::new();

	for table in tables {
		if table.name.contains("_metadata") {
			continue;
		}
		let type_name = table_to_type_name(&table.name);
		let field_name = table_to_connection_field(&table.name); // e.g. "transfers"
		if !seen_fields.insert(field_name.clone()) {
			tracing::warn!(field = %field_name, "Duplicate subscription field name — skipping");
			continue;
		}
		let payload_type = format!("{type_name}Payload");

		let (entity_pool, entity_schema, entity_table) =
			(pool.clone(), cfg.name.clone(), table.name.clone());
		let payload_obj = Object::new(&payload_type)
			.field(Field::new("id", TypeRef::named_nn(TypeRef::ID), |ctx| {
				FieldFuture::new(async move {
					let event = ctx.parent_value.try_downcast_ref::<Value>()?;
					Ok(Some(GqlValue::String(event_id(event))))
				})
			}))
			.field(Field::new("mutation_type", TypeRef::named_nn("MutationType"), |ctx| {
				FieldFuture::new(async move {
					let event = ctx.parent_value.try_downcast_ref::<Value>()?;
					let kind =
						event.get("mutation_type").and_then(Value::as_str).unwrap_or_default();
					Ok(Some(GqlValue::Enum(async_graphql::Name::new(kind))))
				})
			}))
			.field(Field::new("_entity", TypeRef::named(&type_name), move |ctx| {
				let (pool, schema, name) =
					(entity_pool.clone(), entity_schema.clone(), entity_table.clone());
				FieldFuture::new(async move {
					let event = ctx.parent_value.try_downcast_ref::<Value>()?;
					let table = table_info(&ctx, &name)?;
					let row = fetch_entity(&pool, &schema, table, event).await.map_err(|e| {
						error!(error = %e, "Failed to read the entity of a subscription event");
						async_graphql::Error::new(e.to_string())
					})?;
					Ok(row.map(FieldValue::owned_any))
				})
			}));
		builder = builder.owned_by(Owner::Table(table.name.clone())).register(payload_obj);

		let channel = hash_name(&cfg.name, "notify_channel", &table.name);
		let notifier = notifier.clone();
		let sub_field =
			SubscriptionField::new(&field_name, TypeRef::named(&payload_type), move |ctx| {
				let (notifier, channel) = (notifier.clone(), channel.clone());
				SubscriptionFieldFuture::new(async move {
					let ids = list_argument(&ctx, "id", |v| match v {
						GqlValue::String(s) => Some(s.clone()),
						GqlValue::Number(n) => Some(n.to_string()),
						_ => None,
					})?;
					let mutations = list_argument(&ctx, "mutation", |v| match v {
						GqlValue::Enum(name) => Some(name.to_string()),
						GqlValue::String(s) => Some(s.clone()),
						_ => None,
					})?;
					let events = BroadcastStream::new(notifier.subscribe(&channel)).filter_map(
						move |message| {
							future::ready(match message {
								Ok(payload) =>
									accept(&payload, ids.as_deref(), mutations.as_deref())
										.map(|event| Ok(FieldValue::owned_any(event))),
								Err(BroadcastStreamRecvError::Lagged(missed)) => {
									warn!(missed, "A subscriber fell behind and missed events");
									None
								},
							})
						},
					);
					Ok(events)
				})
			})
			.argument(InputValue::new("id", TypeRef::named_nn_list(TypeRef::ID)))
			.argument(InputValue::new("mutation", TypeRef::named_nn_list("MutationType")));

		subscription_obj = subscription_obj.field(sub_field);
	}

	builder.owned_by(Owner::Builtin).register(subscription_obj)
}

/// The values of a list argument, or `None` when the client gave no list. An empty list is
/// `Some(vec![])`, which matches no event.
fn list_argument(
	ctx: &ResolverContext<'_>,
	name: &str,
	value: impl Fn(&GqlValue) -> Option<String>,
) -> async_graphql::Result<Option<Vec<String>>> {
	let Some(arg) = ctx.args.get(name).filter(|a| !a.is_null()) else { return Ok(None) };
	Ok(Some(match arg.as_value() {
		GqlValue::List(items) => items.iter().filter_map(&value).collect(),
		single => value(single).into_iter().collect(),
	}))
}

/// The event if the subscriber asked for it: `PgSubscriptionPlugin`'s `filter`.
fn accept(payload: &str, ids: Option<&[String]>, mutations: Option<&[String]>) -> Option<Value> {
	let event: Value = match serde_json::from_str(payload) {
		Ok(event) => event,
		Err(e) => {
			error!(error = %e, "Failed to parse subscription notification payload");
			return None;
		},
	};
	let kind = event.get("mutation_type").and_then(Value::as_str).unwrap_or_default();
	if mutations.is_some_and(|wanted| !wanted.iter().any(|m| m == kind)) {
		return None;
	}
	if ids.is_some_and(|wanted| !wanted.contains(&event_id(&event))) {
		return None;
	}
	Some(event)
}

/// An event's `id` as text; ids are strings in SubQuery's schema, numbers only by accident.
fn event_id(event: &Value) -> String {
	match event.get("id") {
		Some(Value::String(s)) => s.clone(),
		Some(Value::Null) | None => String::new(),
		Some(other) => other.to_string(),
	}
}

/// Read the entity of an event the way a query reads it. On a historical table the event says
/// which version it is about (`_block_height`) and the row is found by its `_id` at that height;
/// otherwise the row is found by `id`. A payload too large for NOTIFY arrives without the entity,
/// and the `id` stands in for `_id`.
async fn fetch_entity(
	pool: &Pool,
	schema: &str,
	table: &TableInfo,
	event: &Value,
) -> anyhow::Result<Option<Value>> {
	let entity = event.get("_entity").filter(|e| !e.is_null());
	let text = |value: Option<&Value>| {
		value.map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
	};
	let select = select_list(table, None, "t");
	let (condition, params): (&str, Vec<String>) = match (event.get("_block_height"), entity) {
		(Some(height), Some(entity)) if text(entity.get("_id")).is_some() => (
			"t._id = $1::text::uuid AND t._block_range @> $2::text::bigint",
			vec![
				text(entity.get("_id")).unwrap_or_default(),
				text(Some(height)).unwrap_or_default(),
			],
		),
		(Some(height), _) => (
			"t.id = $1 AND t._block_range @> $2::text::bigint",
			vec![event_id(event), text(Some(height)).unwrap_or_default()],
		),
		(None, Some(entity)) =>
			("t.id = $1", vec![text(entity.get("id")).unwrap_or_else(|| event_id(event))]),
		(None, None) => ("t.id = $1", vec![event_id(event)]),
	};
	let sql = format!(
		"SELECT {select} FROM {} AS t WHERE {condition} LIMIT 1",
		crate::sql::qualified(schema, &table.name)
	);
	let client = crate::db::checkout(pool).await?;
	let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
		params.iter().map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync)).collect();
	let start = std::time::Instant::now();
	let rows = client.query(&sql, &params).await?;
	crate::metrics::record_sql_query("select", start.elapsed().as_secs_f64());
	Ok(rows.first().map(row_to_json))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn texts(items: &[&str]) -> Vec<String> {
		items.iter().map(|s| s.to_string()).collect()
	}

	const INSERT: &str = r#"{"id":"a","mutation_type":"INSERT","_entity":{"id":"a"}}"#;

	#[test]
	fn no_filter_accepts_every_event() {
		assert!(accept(INSERT, None, None).is_some());
	}

	#[test]
	fn a_given_list_filters_and_an_empty_one_matches_nothing() {
		let wanted = texts(&["a", "b"]);
		assert!(accept(INSERT, Some(&wanted), None).is_some());
		assert!(accept(INSERT, Some(&texts(&["b"])), None).is_none());
		assert!(accept(INSERT, Some(&[]), None).is_none());
		assert!(accept(INSERT, None, Some(&[])).is_none());
		assert!(accept(INSERT, None, Some(&texts(&["INSERT", "DELETE"]))).is_some());
		assert!(accept(INSERT, None, Some(&texts(&["UPDATE"]))).is_none());
	}

	#[test]
	fn both_filters_must_pass() {
		let ids = texts(&["a"]);
		assert!(accept(INSERT, Some(&ids), Some(&texts(&["INSERT"]))).is_some());
		assert!(accept(INSERT, Some(&ids), Some(&texts(&["UPDATE"]))).is_none());
	}

	#[test]
	fn a_payload_that_is_not_json_is_dropped() {
		assert!(accept("not json", None, None).is_none());
	}

	#[test]
	fn numeric_ids_compare_as_text() {
		let event = r#"{"id":7,"mutation_type":"UPDATE"}"#;
		assert!(accept(event, Some(&texts(&["7"])), None).is_some());
		assert_eq!(event_id(&serde_json::from_str(event).unwrap()), "7");
	}
}
