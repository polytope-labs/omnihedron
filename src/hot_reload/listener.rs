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

//! Schema change listener task.
//!
//! [`start_schema_listener`] spawns a long-running Tokio task that:
//! 1. Acquires a dedicated PostgreSQL connection (separate from the query pool).
//! 2. `LISTEN`s on the SubQuery schema-change channel, and on the one omnihedron 1.x used, which
//!    Omniplex notifies.
//! 3. On receiving a `schema_updated` notification, re-runs full introspection and atomically
//!    replaces the live schema via the [`server::SharedSchema`] `Arc<RwLock<Schema>>`.
//! 4. Sends a keep-alive `SELECT 1` on that same connection every `sl_keep_alive_interval` ms, so
//!    the server does not close it as idle (`idle_session_timeout`).
//! 5. Reconnects when the connection is lost, and rebuilds the schema once it is listening again:
//!    notifications sent while nothing was listening are not redelivered.

use std::{sync::Arc, time::Duration};

use async_graphql::dynamic::Schema;
use deadpool_postgres::Pool;
use tokio::sync::RwLock;
use tokio_postgres::AsyncMessage;
use tracing::{error, info, warn};

use crate::{
	config::Config,
	db::{
		hash::{hash_name, schema_channel_1x},
		pool::{build_tls_connector, session_config},
	},
	introspection::{Introspection, introspect},
	schema::build_schema,
	server::SchemaState,
};

/// Start the schema change listener in a background task.
///
/// `pool` serves the queries, and `schema_pool` is where the schema is read: the primary.
pub async fn start_schema_listener(
	pool: Arc<Pool>,
	schema_pool: Arc<Pool>,
	schema: Arc<RwLock<Schema>>,
	cfg: Arc<Config>,
	schema_state: Arc<SchemaState>,
) {
	if cfg.disable_hot_schema {
		info!("Hot schema reload is disabled");
		return;
	}

	let channels =
		[hash_name(&cfg.name, "schema_channel", "_metadata"), schema_channel_1x(&cfg.name)];

	tokio::spawn(async move {
		// The schema was built just before this task started, so only a
		// reconnect has a gap in which a change could have been missed.
		let mut catch_up = false;
		loop {
			match listen_for_changes(
				pool.clone(),
				schema_pool.clone(),
				schema.clone(),
				cfg.clone(),
				&channels,
				schema_state.clone(),
				catch_up,
			)
			.await
			{
				Ok(_) => {},
				Err(e) => {
					error!(error = %e, "Schema listener error, restarting in 5s");
					tokio::time::sleep(Duration::from_secs(5)).await;
				},
			}
			catch_up = true;
		}
	});
}

async fn listen_for_changes(
	pool: Arc<Pool>,
	schema_pool: Arc<Pool>,
	schema: Arc<RwLock<Schema>>,
	cfg: Arc<Config>,
	channels: &[String],
	schema_state: Arc<SchemaState>,
	catch_up: bool,
) -> anyhow::Result<()> {
	let db = crate::config::DbConfig::from_env()?;
	let tls = build_tls_connector(&cfg)?;

	let (client, mut connection) = session_config(&db, &cfg, &db.host, false).connect(tls).await?;

	// Channel for async notifications delivered via the connection driver
	let (tx, mut rx) = tokio::sync::mpsc::channel::<tokio_postgres::Notification>(16);

	// Drive the connection and extract notifications via poll_message
	tokio::spawn(async move {
		loop {
			let msg = futures::future::poll_fn(|cx| connection.poll_message(cx)).await;
			match msg {
				Some(Ok(AsyncMessage::Notification(n))) =>
					if let Err(e) = tx.send(n).await {
						warn!(error = %e, "Failed to forward schema change notification");
					},
				Some(Ok(_)) => {}, // Notice or other message
				Some(Err(_)) | None => break,
			}
		}
	});

	for channel in channels {
		client.execute(&format!(r#"LISTEN "{channel}""#), &[]).await?;
		info!(channel = %channel, "Listening for schema changes");
	}

	// Notifications sent while no connection was listening are lost, so rebuild
	// once now that this one is.
	if catch_up {
		rebuild_schema(
			pool.clone(),
			schema_pool.clone(),
			schema.clone(),
			cfg.clone(),
			schema_state.clone(),
		)
		.await;
	}

	// The keep-alive runs on this connection and in this loop. It is the LISTEN
	// session that the server would close as idle, and a ticker owned by this
	// function stops with it instead of outliving every reconnect.
	let period = Duration::from_millis(cfg.sl_keep_alive_interval.max(1));
	let mut keep_alive = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
	keep_alive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

	loop {
		tokio::select! {
			notification = rx.recv() => match notification {
				Some(notif) if notif.payload() == "schema_updated" => {
					rebuild_schema(
						pool.clone(),
						schema_pool.clone(),
						schema.clone(),
						cfg.clone(),
						schema_state.clone(),
					)
					.await;
				},
				Some(_) => {}, // Different payload, ignore
				None => return Err(anyhow::anyhow!("Notification channel closed")),
			},
			_ = keep_alive.tick() => {
				client
					.batch_execute("SELECT 1")
					.await
					.map_err(|e| anyhow::anyhow!("Keep-alive failed: {e}"))?;
			},
		}
	}
}

/// Introspect the database and build a schema from it. Returns the schema and
/// the number of tables it was built from.
async fn try_build_schema(
	pool: &Arc<Pool>,
	schema_pool: &Arc<Pool>,
	cfg: &Arc<Config>,
) -> anyhow::Result<(Schema, usize)> {
	let Introspection { tables, enums, search_functions: search_fns } =
		introspect(schema_pool, &cfg.name).await?;
	// Detect historical mode on every rebuild (it may have changed).
	let hist_arg = crate::resolvers::metadata::historical_arg_name(schema_pool, &cfg.name).await;
	let schema = build_schema(&tables, &enums, pool.clone(), cfg.clone(), &hist_arg, &search_fns)?;
	Ok((schema, tables.len()))
}

async fn rebuild_schema(
	pool: Arc<Pool>,
	schema_pool: Arc<Pool>,
	schema_lock: Arc<RwLock<Schema>>,
	cfg: Arc<Config>,
	schema_state: Arc<SchemaState>,
) {
	let start = std::time::Instant::now();
	const MAX_RETRIES: u32 = 5;
	for attempt in 1..=MAX_RETRIES {
		match try_build_schema(&pool, &schema_pool, &cfg).await {
			Ok((new_schema, table_count)) => {
				*schema_lock.write().await = new_schema;
				// The statements prepared on every connection were made for the tables as they
				// were: after a column changes type, running one fails with "cached plan must not
				// change result type" until the connection is replaced. Dropping them also
				// deallocates those of tables that are gone.
				pool.manager().statement_caches.clear();
				schema_pool.manager().statement_caches.clear();
				let duration = start.elapsed().as_secs_f64();

				// Update schema state for health checks
				schema_state.update(table_count).await;

				info!(duration_ms = (duration * 1000.0) as u64, "Schema successfully rebuilt");
				return;
			},
			Err(e) => {
				error!(error = %e, attempt, "Failed to rebuild schema");
				if attempt < MAX_RETRIES {
					tokio::time::sleep(Duration::from_secs(10)).await;
				}
			},
		}
	}
	error!("Giving up schema rebuild after {MAX_RETRIES} attempts");
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::{db::RequestClient, schema::testing::database_schema};

	/// After a column changes type, a statement prepared before it fails on every connection that
	/// still has it. A schema reload drops them.
	#[tokio::test]
	async fn a_schema_reload_drops_the_prepared_statements() {
		let Some(pool) = crate::db::pool::database_pool(1).await else { return };
		let pool = Arc::new(pool);
		let name = format!("omni_reload_{}", std::process::id());
		let admin = crate::db::pool::test_admin().await;
		admin
			.batch_execute(&format!(
				"DROP SCHEMA IF EXISTS {name} CASCADE; CREATE SCHEMA {name}; \
				 CREATE TABLE {name}.items (id text PRIMARY KEY, n int); \
				 INSERT INTO {name}.items VALUES ('a', 1);"
			))
			.await
			.unwrap();
		let Some((schema, cfg)) = database_schema(&pool, &name, &[]).await else { return };
		let state = Arc::new(SchemaState::new(name.clone(), 1));
		let lock = Arc::new(RwLock::new(schema));

		let read = || async {
			let client = RequestClient::new(&pool);
			client.query(&format!("SELECT id, n FROM {name}.items"), &[]).await
		};
		read().await.expect("the first read");
		admin
			.batch_execute(&format!("ALTER TABLE {name}.items ALTER COLUMN n TYPE bigint"))
			.await
			.unwrap();
		let error = read().await.expect_err("the statement was prepared for the old type");
		assert!(error.to_string().contains("db error"), "{error}");
		assert!(
			crate::resolvers::pg_error_detail(&error)
				.contains("cached plan must not change result type")
		);

		rebuild_schema(pool.clone(), pool.clone(), lock, cfg, state).await;
		read().await.expect("the statement is prepared again, for the new type");
		admin.batch_execute(&format!("DROP SCHEMA {name} CASCADE")).await.unwrap();
	}
}
