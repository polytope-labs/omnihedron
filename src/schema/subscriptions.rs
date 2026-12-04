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
//! - The channel is computed here, from the schema's name and the table's, when the schema is
//!   built. Nothing a client sends names one, so a client cannot make the service listen to a
//!   channel of its choice, or to another schema's.
//! - `id: [ID!]` and `mutation: [MutationType!]` filter the events. Giving a list, even an empty
//!   one, filters: an empty list matches nothing.
//! - `_entity` is read again from the table when the event is resolved, by `_id` at the event's
//!   `_block_height` on a historical table and by `id` otherwise, so its values are formatted like
//!   those of any query and reflect the row as it is now (a deleted row is `null`). The row is read
//!   with the columns the schema shows, as any query reads it, so a subscriber gets of a row what
//!   it could have queried. It is read once for an event, for all its subscribers.
//! - A subscriber that fell behind, or that was listening when the connection that delivers events
//!   was lost, is not given what it missed without a word: see [`events`].
//! - Tables whose name contains `_metadata` have no subscription.

use std::{collections::HashSet, sync::Arc};

use async_graphql::{Value as GqlValue, dynamic::*};
use futures_util::{Stream, StreamExt, future};
use serde_json::Value;
use tokio_stream::wrappers::{BroadcastStream, errors::BroadcastStreamRecvError};

use crate::{
	config::Config,
	db::{
		RequestClient,
		hash::hash_name,
		notifier::{Event, Notice, Notifier},
	},
	introspection::TableInfo,
	resolvers::pg_to_gql_error,
	schema::{
		inflector::{table_to_connection_field, table_to_type_name},
		registry::{Owner, Types, warn_later},
	},
	sql::values::{row_to_json, select_list, table_info},
	websocket::Socket,
};

/// What a subscription that was listening through a lost connection is told, as its last word.
const GAP: &str = "The service lost the connection that delivers events and has opened it again. \
	Events were sent in the meantime that this subscription may not have received. Subscribe again, \
	and read what you need from a query.";

/// Register subscription fields for every table.
/// Returns the updated builder with a "Subscription" root type added.
pub fn register_subscriptions(tables: &[TableInfo], cfg: Arc<Config>, mut builder: Types) -> Types {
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
			// Said by the last pass of the build only, as the other warnings are.
			warn_later(move || {
				tracing::warn!(field = ?field_name, "Duplicate subscription field name — skipping");
			});
			continue;
		}
		let payload_type = format!("{type_name}Payload");

		let (entity_schema, entity_table) = (cfg.name.clone(), table.name.clone());
		let payload_obj = Object::new(&payload_type)
			.field(Field::new("id", TypeRef::named_nn(TypeRef::ID), |ctx| {
				FieldFuture::new(async move {
					let event = ctx.parent_value.try_downcast_ref::<Arc<Event>>()?;
					Ok(Some(GqlValue::String(event_id(&event.value))))
				})
			}))
			.field(Field::new("mutation_type", TypeRef::named_nn("MutationType"), |ctx| {
				FieldFuture::new(async move {
					let event = ctx.parent_value.try_downcast_ref::<Arc<Event>>()?;
					let kind = mutation_type(&event.value);
					Ok(Some(GqlValue::Enum(async_graphql::Name::new(kind))))
				})
			}))
			.field(Field::new("_entity", TypeRef::named(&type_name), move |ctx| {
				let (schema, name) = (entity_schema.clone(), entity_table.clone());
				FieldFuture::new(async move {
					let event = ctx.parent_value.try_downcast_ref::<Arc<Event>>()?;
					let table = table_info(&ctx, &name)?;
					let client = ctx.data::<Arc<RequestClient>>()?;
					let row = event
						.entity(async {
							fetch_entity(client, &schema, table, &event.value)
								.await
								.map_err(|error| error.message)
						})
						.await
						.map_err(async_graphql::Error::new)?;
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
					let socket = ctx.data::<Arc<Socket>>()?.clone();
					Ok(events(notifier.subscribe(&channel), ids, mutations, socket))
				})
			})
			.argument(InputValue::new("id", TypeRef::named_nn_list(TypeRef::ID)))
			.argument(InputValue::new("mutation", TypeRef::named_nn_list("MutationType")));

		subscription_obj = subscription_obj.field(sub_field);
	}

	builder.owned_by(Owner::Builtin).register(subscription_obj)
}

/// The events a subscriber asked for, from what the notifier delivers.
///
/// Events are not dropped on the way: a subscriber that fell behind by more than the notifier's
/// backlog is one that is not keeping up, and the socket it is on is closed (see [`Socket`]) so
/// that its client connects again and reads what it needs, where it would otherwise go on without
/// the events it missed. A subscriber that was listening when the connection that delivers events
/// was lost is told so, and its subscription ends; the socket stays open for the client to
/// subscribe again.
fn events<'a>(
	notices: tokio::sync::broadcast::Receiver<Notice>,
	ids: Option<HashSet<String>>,
	mutations: Option<HashSet<String>>,
	socket: Arc<Socket>,
) -> impl Stream<Item = async_graphql::Result<FieldValue<'a>>> + Send + 'a {
	BroadcastStream::new(notices)
		.map(move |notice| match notice {
			Ok(Notice::Event(event)) => accept(&event, ids.as_ref(), mutations.as_ref())
				.then(|| Ok(FieldValue::owned_any(event))),
			Ok(Notice::Gap) => Some(Err(async_graphql::Error::new(GAP))),
			Err(BroadcastStreamRecvError::Lagged(missed)) => {
				socket.fell_behind(missed);
				None
			},
		})
		.filter_map(future::ready)
}

/// Most values a list argument of a subscription (`id`, `mutation`) may hold. The list is read
/// against every event of the table for as long as the socket lasts, and a message may be 100 kB:
/// a client sends it once and costs the service every time. A page that watches rows names a few.
const MAX_LIST: usize = 1_000;

/// The values of a list argument, or `None` when the client gave no list. An empty list is
/// `Some` of nothing, which matches no event. A list is read into a set, once: asking whether an
/// event is in it is one look-up, whatever its length.
fn list_argument(
	ctx: &ResolverContext<'_>,
	name: &str,
	value: impl Fn(&GqlValue) -> Option<String>,
) -> async_graphql::Result<Option<HashSet<String>>> {
	let Some(arg) = ctx.args.get(name).filter(|a| !a.is_null()) else { return Ok(None) };
	if let GqlValue::List(items) = arg.as_value() &&
		items.len() > MAX_LIST
	{
		return Err(async_graphql::Error::new(format!(
			"`{name}` takes at most {MAX_LIST} values, and this one has {}. Name fewer, or leave \
			 it out and choose among the events you read.",
			items.len()
		)));
	}
	Ok(Some(match arg.as_value() {
		GqlValue::List(items) => items.iter().filter_map(&value).collect(),
		single => value(single).into_iter().collect(),
	}))
}

/// Whether the subscriber asked for the event: `PgSubscriptionPlugin`'s `filter`.
fn accept(
	event: &Event,
	ids: Option<&HashSet<String>>,
	mutations: Option<&HashSet<String>>,
) -> bool {
	if mutations.is_some_and(|wanted| !wanted.contains(mutation_type(&event.value))) {
		return false;
	}
	!ids.is_some_and(|wanted| !wanted.contains(&event_id(&event.value)))
}

fn mutation_type(event: &Value) -> &str {
	event.get("mutation_type").and_then(Value::as_str).unwrap_or_default()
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
	client: &RequestClient,
	schema: &str,
	table: &TableInfo,
	event: &Value,
) -> async_graphql::Result<Option<Value>> {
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
	let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
		params.iter().map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync)).collect();
	let start = std::time::Instant::now();
	let rows = client.query(&sql, &params).await.map_err(pg_to_gql_error)?;
	crate::metrics::record_sql_query("select", start.elapsed().as_secs_f64());
	Ok(rows.first().map(row_to_json))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn texts(items: &[&str]) -> HashSet<String> {
		items.iter().map(|s| s.to_string()).collect()
	}

	fn event(payload: &str) -> Event {
		Event::parse(payload).unwrap()
	}

	const INSERT: &str = r#"{"id":"a","mutation_type":"INSERT","_entity":{"id":"a"}}"#;

	#[test]
	fn no_filter_accepts_every_event() {
		assert!(accept(&event(INSERT), None, None));
	}

	#[test]
	fn a_given_list_filters_and_an_empty_one_matches_nothing() {
		let wanted = texts(&["a", "b"]);
		let insert = event(INSERT);
		assert!(accept(&insert, Some(&wanted), None));
		assert!(!accept(&insert, Some(&texts(&["b"])), None));
		assert!(!accept(&insert, Some(&HashSet::new()), None));
		assert!(!accept(&insert, None, Some(&HashSet::new())));
		assert!(accept(&insert, None, Some(&texts(&["INSERT", "DELETE"]))));
		assert!(!accept(&insert, None, Some(&texts(&["UPDATE"]))));
	}

	#[test]
	fn both_filters_must_pass() {
		let (ids, insert) = (texts(&["a"]), event(INSERT));
		assert!(accept(&insert, Some(&ids), Some(&texts(&["INSERT"]))));
		assert!(!accept(&insert, Some(&ids), Some(&texts(&["UPDATE"]))));
	}

	#[test]
	fn numeric_ids_compare_as_text() {
		let payload = r#"{"id":7,"mutation_type":"UPDATE"}"#;
		assert!(accept(&event(payload), Some(&texts(&["7"])), None));
		assert_eq!(event_id(&serde_json::from_str(payload).unwrap()), "7");
	}

	/// What a subscriber is given is what the notifier delivers and it asked for, and when the
	/// notifier says that events may be missing, or that the subscriber missed some, it is told.
	#[tokio::test]
	async fn a_subscriber_gets_its_events_and_is_told_of_what_it_may_have_missed() {
		let (notifier, _commands) = Notifier::detached();
		let socket = Arc::new(Socket::default());
		let mut stream =
			Box::pin(events(notifier.subscribe("0xaa"), Some(texts(&["a"])), None, socket.clone()));
		notifier.dispatch("0xaa", r#"{"id":"b","mutation_type":"INSERT"}"#);
		notifier.dispatch("0xaa", INSERT);
		let delivered = stream.next().await.unwrap().unwrap();
		let delivered = delivered.try_downcast_ref::<Arc<Event>>().unwrap().clone();
		assert_eq!(event_id(&delivered.value), "a");
		assert!(!socket.is_behind());

		notifier.gap();
		let told = stream.next().await.unwrap().unwrap_err();
		assert!(told.message.contains("Subscribe again"), "{}", told.message);

		// Falling behind closes the socket, rather than delivering what is left as if it were all.
		for n in 0..crate::db::notifier::BACKLOG + 5 {
			notifier.dispatch("0xaa", &format!(r#"{{"id":"a","n":{n}}}"#));
		}
		notifier.dispatch("0xaa", INSERT);
		let next = tokio::time::timeout(std::time::Duration::from_millis(200), stream.next());
		assert!(next.await.is_ok_and(|item| item.is_some()), "the events that are left");
		assert!(socket.is_behind(), "the socket was not told that its subscriber fell behind");
	}
}
