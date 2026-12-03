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
//! [`listen_for_changes`] opens a dedicated PostgreSQL connection (separate from the query pool)
//! and `LISTEN`s on the SubQuery schema-change channel, and on the one omnihedron 1.x used, which
//! Omniplex notifies. It is called before the first schema is read, so that a change made while
//! that is going on is not lost. [`Reloader::start`] then runs the task:
//!
//! 1. A `schema_updated` notification marks the schema dirty. It does not queue: a burst of
//!    notifications is one mark, and the connection's driver, which only sets it, can never wait on
//!    the task. (A queue that filled up while the task was in a keep-alive statement, which needs
//!    the driver to answer, was a deadlock.)
//! 2. The task waits for the burst to end, then rebuilds the schema once ([`Reloader::reload`]): it
//!    reads the database, builds the schema off the async workers, and swaps it in. Requests that
//!    began before the swap finish on the schema they began with.
//! 3. A rebuild that fails leaves the schema that was built before in place, says so in
//!    [`SchemaState`] (`/health`, the metric `omnihedron_schema_stale`), and is tried again with a
//!    delay that doubles up to a minute, or at once when another change is announced.
//! 4. A keep-alive `SELECT 1` on the listening connection every `sl_keep_alive_interval` ms keeps
//!    the server from closing it as idle (`idle_session_timeout`).
//! 5. When the connection is lost the task connects again, and rebuilds once it is listening:
//!    notifications sent while nothing was listening are not redelivered.

use std::{
	sync::Arc,
	time::{Duration, Instant},
};

use async_graphql::dynamic::Schema;
use deadpool_postgres::Pool;
use tokio::{sync::Notify, task::JoinHandle};
use tokio_postgres::AsyncMessage;
use tracing::{error, info, warn};

use super::state::SchemaState;
use crate::{
	config::{Config, DbConfig},
	db::{
		hash::{hash_name, schema_channel_1x},
		notifier::listen_statement,
		pool::{build_tls_connector, session_config},
	},
	introspection::{Introspection, introspect},
	schema::build_schema,
	server::SharedSchema,
};

/// How long the task waits, and for how long it keeps trying.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
	/// Notifications this close together are one change.
	pub settle: Duration,
	/// The most a stream of notifications can postpone a rebuild by.
	pub settle_max: Duration,
	/// The delay before a failed rebuild is tried again, and the most it grows to.
	pub backoff_start: Duration,
	pub backoff_max: Duration,
	/// A rebuild that takes longer than this has failed: a pool with no free connection, or a
	/// database that does not answer, would otherwise hold it for ever. A statement has its own
	/// `--query-timeout`; this bounds the whole read and build.
	pub rebuild_timeout: Duration,
	/// The delay before the listening connection is opened again.
	pub reconnect: Duration,
	/// The time `LISTEN` and the keep-alive statement have.
	pub statement_timeout: Duration,
}

impl Default for Timing {
	fn default() -> Self {
		Timing {
			settle: Duration::from_millis(500),
			settle_max: Duration::from_secs(5),
			backoff_start: Duration::from_secs(1),
			backoff_max: Duration::from_secs(60),
			rebuild_timeout: Duration::from_secs(60),
			reconnect: Duration::from_secs(5),
			statement_timeout: Duration::from_secs(10),
		}
	}
}

/// The connection that listens, and the mark its driver sets.
struct Session {
	client: tokio_postgres::Client,
	driver: JoinHandle<()>,
}

/// What [`listen_for_changes`] opened, for [`Reloader::start`].
pub struct Listening {
	session: Option<Session>,
	dirty: Arc<Notify>,
}

/// Start listening for changes of the schema, unless hot reload is disabled. When the connection
/// cannot be opened the task opens it later, and rebuilds when it has.
pub async fn listen_for_changes(cfg: &Config, db: &DbConfig) -> Option<Listening> {
	if cfg.disable_hot_schema {
		info!("Hot schema reload is disabled");
		return None;
	}
	let dirty = Arc::new(Notify::new());
	let session = match connect(cfg, db, &dirty, &Timing::default()).await {
		Ok(session) => Some(session),
		Err(e) => {
			error!(error = %e, "Cannot listen for schema changes yet, trying again");
			None
		},
	};
	Some(Listening { session, dirty })
}

/// The channels a change is announced on.
fn channels(cfg: &Config) -> [String; 2] {
	[hash_name(&cfg.name, "schema_channel", "_metadata"), schema_channel_1x(&cfg.name)]
}

/// Open the connection and `LISTEN` on every channel. The driver of the connection forwards
/// nothing: it marks the schema dirty and goes on, so that nothing the task does can stop it.
async fn connect(
	cfg: &Config,
	db: &DbConfig,
	dirty: &Arc<Notify>,
	timing: &Timing,
) -> anyhow::Result<Session> {
	let tls = build_tls_connector(cfg)?;
	let (client, mut connection) = session_config(db, cfg, &db.host, false).connect(tls).await?;

	let dirty = dirty.clone();
	let driver = tokio::spawn(async move {
		loop {
			match futures::future::poll_fn(|cx| connection.poll_message(cx)).await {
				// Any role may `NOTIFY` on a channel it knows the name of: only this payload
				// counts.
				Some(Ok(AsyncMessage::Notification(n))) if n.payload() == "schema_updated" =>
					dirty.notify_one(),
				Some(Ok(_)) => {},
				Some(Err(e)) => {
					warn!(error = %e, "The connection that listens for schema changes failed");
					break;
				},
				None => break,
			}
		}
	});

	for channel in channels(cfg) {
		let listen = tokio::time::timeout(
			timing.statement_timeout,
			client.batch_execute(&listen_statement(&channel)),
		)
		.await;
		if let Err(e) = listen.map_err(anyhow::Error::from).and_then(|r| Ok(r?)) {
			driver.abort();
			return Err(e.context(format!("LISTEN on {channel}")));
		}
		info!(channel = %channel, "Listening for schema changes");
	}
	Ok(Session { client, driver })
}

/// Everything a schema is rebuilt from, and swapped into.
pub struct Reloader {
	pub pool: Arc<Pool>,
	/// Where the schema is read: the primary.
	pub schema_pool: Arc<Pool>,
	pub schema: SharedSchema,
	pub cfg: Arc<Config>,
	/// How to reach the database for the listening connection.
	pub db: DbConfig,
	pub state: Arc<SchemaState>,
	pub timing: Timing,
}

/// A schema, and what it was built from.
pub struct Loaded {
	pub schema: Schema,
	/// The tables the schema has.
	pub tables: usize,
	/// The tables the catalog listed: what `/health` compares with the database's.
	pub listed: usize,
	pub enums: usize,
	pub search_functions: usize,
}

/// Read the database and build a schema from it. This is what the service starts with and what
/// every reload does. The build is CPU work, so it runs on the threads made for that; a panic in
/// it, which nothing in the database should be able to cause, is an error here and not the end of
/// the task that reloads.
pub async fn load_schema(
	pool: &Arc<Pool>,
	schema_pool: &Arc<Pool>,
	cfg: &Arc<Config>,
) -> anyhow::Result<Loaded> {
	let Introspection { tables, listed, enums, search_functions } =
		introspect(schema_pool, &cfg.name).await?;
	// The history mode may have changed too. Not being able to read it fails the load: a schema
	// without the `timestamp` argument of a project that has it would be wrong until the next one.
	let historical =
		crate::resolvers::metadata::historical_arg_name(schema_pool, &cfg.name).await?;
	let (pool, cfg) = (pool.clone(), cfg.clone());
	let counts = (tables.len(), enums.len(), search_functions.len());
	let schema =
		blocking(move || build_schema(&tables, &enums, pool, cfg, &historical, &search_functions))
			.await??;
	Ok(Loaded { schema, tables: counts.0, listed, enums: counts.1, search_functions: counts.2 })
}

/// Run `work` on a blocking thread. A panic is an error that says so.
async fn blocking<T: Send + 'static>(
	work: impl FnOnce() -> T + Send + 'static,
) -> anyhow::Result<T> {
	tokio::task::spawn_blocking(work)
		.await
		.map_err(|e| anyhow::anyhow!("Building the schema panicked: {e}"))
}

impl Reloader {
	/// Run the task that reloads the schema when the database announces a change.
	pub fn start(self, listening: Listening) {
		tokio::spawn(self.run(listening));
	}

	/// Build the schema again and swap it in. Fails, leaving the schema in use as it was, when the
	/// database cannot be read, the schema cannot be built, or either takes longer than
	/// [`Timing::rebuild_timeout`].
	pub async fn reload(&self) -> anyhow::Result<()> {
		let start = Instant::now();
		let loaded = tokio::time::timeout(
			self.timing.rebuild_timeout,
			load_schema(&self.pool, &self.schema_pool, &self.cfg),
		)
		.await
		.map_err(|_| {
			anyhow::anyhow!(
				"The schema was not rebuilt within {} s",
				self.timing.rebuild_timeout.as_secs()
			)
		})??;

		// The lock is held for the swap alone: not while the old schema, which can be large, is
		// dropped, and never while anything is awaited. A request clones the schema it runs on, so
		// one that began before the swap finishes on the schema it began with.
		let old = std::mem::replace(&mut *self.schema.write().await, loaded.schema);
		drop(old);
		// The statements prepared on every connection were made for the tables as they were:
		// after a column changes type, running one fails with "cached plan must not change result
		// type" until the connection is replaced. Dropping them also deallocates those of tables
		// that are gone.
		self.pool.manager().statement_caches.clear();
		self.schema_pool.manager().statement_caches.clear();
		self.state.loaded(loaded.listed);
		info!(duration_ms = start.elapsed().as_millis() as u64, "Schema successfully rebuilt");
		Ok(())
	}

	async fn run(self, mut listening: Listening) {
		let dirty = listening.dirty.clone();
		// When the next attempt is due after one failed, and how long the one after waits.
		let mut retry = Retry { due: None, delay: self.timing.backoff_start };
		loop {
			let session = match listening.session.take() {
				Some(session) => session,
				None => match connect(&self.cfg, &self.db, &dirty, &self.timing).await {
					Ok(session) => {
						// Changes announced while nothing listened are lost: rebuild once.
						dirty.notify_one();
						session
					},
					Err(e) => {
						error!(error = %e, "Schema listener cannot connect, trying again");
						tokio::time::sleep(self.timing.reconnect).await;
						continue;
					},
				},
			};
			let reason = self.serve(session, &dirty, &mut retry).await;
			error!(reason, "The schema listener lost its connection, connecting again");
			tokio::time::sleep(self.timing.reconnect).await;
		}
	}

	/// Serve one connection until it fails: say why.
	async fn serve(&self, mut session: Session, dirty: &Notify, retry: &mut Retry) -> &'static str {
		let period = Duration::from_millis(self.cfg.sl_keep_alive_interval.max(1));
		let mut keep_alive = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
		keep_alive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

		let reason = loop {
			let retry_due = async {
				match retry.due {
					Some(due) => tokio::time::sleep_until(due).await,
					None => std::future::pending().await,
				}
			};
			tokio::select! {
				_ = dirty.notified() => {
					self.settle(dirty).await;
					// A change is announced: rebuild now, and whatever came before is forgotten.
					retry.delay = self.timing.backoff_start;
					self.attempt(retry).await;
				},
				_ = retry_due => self.attempt(retry).await,
				_ = keep_alive.tick() => {
					let ping = tokio::time::timeout(
						self.timing.statement_timeout,
						session.client.batch_execute("SELECT 1"),
					)
					.await;
					if !matches!(ping, Ok(Ok(()))) {
						break "the keep-alive statement failed";
					}
				},
				_ = &mut session.driver => break "the connection closed",
			}
		};
		session.driver.abort();
		reason
	}

	/// Wait until the notifications of a burst have stopped coming.
	async fn settle(&self, dirty: &Notify) {
		let end = tokio::time::Instant::now() + self.timing.settle_max;
		loop {
			let quiet = (tokio::time::Instant::now() + self.timing.settle).min(end);
			if tokio::time::timeout_at(quiet, dirty.notified()).await.is_err() {
				return;
			}
		}
	}

	/// One rebuild. A failure is told to [`SchemaState`] and tried again later.
	async fn attempt(&self, retry: &mut Retry) {
		match self.reload().await {
			Ok(()) => {
				retry.due = None;
				retry.delay = self.timing.backoff_start;
			},
			Err(e) => {
				let error = format!("{e:#}");
				error!(error = %error, retry_in_s = retry.delay.as_secs_f32(), "Failed to rebuild schema, serving the last one");
				self.state.failed(&error);
				retry.due = Some(tokio::time::Instant::now() + retry.delay);
				retry.delay = (retry.delay * 2).min(self.timing.backoff_max);
			},
		}
	}
}

/// When a rebuild that failed is tried again.
struct Retry {
	due: Option<tokio::time::Instant>,
	/// How long the wait after the next failure is.
	delay: Duration,
}

#[cfg(test)]
mod tests {
	use serde_json::Value;
	use tokio::sync::RwLock;

	use super::*;
	use crate::{
		db::{RequestClient, pool::test_database},
		schema::testing::{Logs, Scratch},
	};

	/// Short waits, so that a test of what happens over seconds takes a few.
	fn quick() -> Timing {
		Timing {
			settle: Duration::from_millis(150),
			settle_max: Duration::from_secs(1),
			backoff_start: Duration::from_millis(100),
			backoff_max: Duration::from_millis(400),
			rebuild_timeout: Duration::from_secs(20),
			reconnect: Duration::from_millis(100),
			statement_timeout: Duration::from_secs(5),
		}
	}

	/// A reloader of the scratch schema, and the schema it serves now.
	async fn reloader(scratch: &Scratch, flags: &[&str], timing: Timing) -> Reloader {
		let (schema, cfg) = scratch.schema(flags).await;
		let tables = scratch.introspect().await.tables.len();
		Reloader {
			pool: scratch.pool.clone(),
			schema_pool: scratch.pool.clone(),
			schema: Arc::new(RwLock::new(schema)),
			cfg,
			db: test_database(),
			state: Arc::new(SchemaState::new(scratch.name.clone(), tables)),
			timing,
		}
	}

	/// Wait for `done`, for up to ten seconds.
	async fn until(what: &str, mut done: impl FnMut() -> bool) {
		for _ in 0..200 {
			if done() {
				return;
			}
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
		panic!("{what}");
	}

	async fn notify(scratch: &Scratch, cfg: &Config, payload: &str) {
		scratch
			.execute(&format!("SELECT pg_notify('{}', '{payload}')", schema_channel_1x(&cfg.name)))
			.await;
	}

	/// After a column changes type, a statement prepared before it fails on every connection that
	/// still has it. A schema reload drops them.
	#[tokio::test]
	async fn a_schema_reload_drops_the_prepared_statements() {
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY, n int); \
			INSERT INTO {s}.items VALUES ('a', 1);";
		let Some(scratch) = Scratch::create("reload", ddl, 1).await else { return };
		let reloader = reloader(&scratch, &[], quick()).await;
		let name = scratch.name.clone();

		let read = || async {
			let client = RequestClient::new(&scratch.pool);
			client.query(&format!("SELECT id, n FROM {name}.items"), &[]).await
		};
		read().await.expect("the first read");
		scratch.execute("ALTER TABLE {s}.items ALTER COLUMN n TYPE bigint").await;
		let error = read().await.expect_err("the statement was prepared for the old type");
		assert!(error.to_string().contains("db error"), "{error}");
		assert!(
			crate::resolvers::pg_error_detail(&error)
				.contains("cached plan must not change result type")
		);

		reloader.reload().await.expect("the reload");
		read().await.expect("the statement is prepared again, for the new type");
		assert_eq!(reloader.state.snapshot().reloads, 1);
		scratch.remove().await;
	}

	/// A reload swaps the schema without waiting for a request that is running, and the request
	/// finishes on the schema it began with.
	#[tokio::test]
	async fn a_request_in_flight_is_not_disturbed_by_a_reload() {
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY); \
			INSERT INTO {s}.items VALUES ('a'); \
			CREATE VIEW {s}.slow AS SELECT 1 AS id FROM pg_sleep(1.5);";
		let Some(scratch) = Scratch::create("inflight", ddl, 3).await else { return };
		let reloader = reloader(&scratch, &[], quick()).await;

		// The request takes the schema as a request does, and holds it for its whole run.
		let planned = reloader.schema.read().await.clone();
		let cfg = reloader.cfg.clone();
		let request = {
			let scratch_pool = scratch.pool.clone();
			tokio::spawn(async move {
				use crate::pipeline::apollo::{ApqCache, Ctx, run_http_query};
				let apq = ApqCache::default();
				let ctx = Ctx { schema: planned, cfg: &cfg, pool: Some(&scratch_pool), apq: &apq };
				let reply = run_http_query(
					&ctx,
					&axum::http::Method::POST,
					serde_json::json!({ "query": "{ slows { nodes { id } } }" }),
				)
				.await;
				serde_json::from_str::<Value>(&reply.body).unwrap()
			})
		};
		tokio::time::sleep(Duration::from_millis(300)).await;
		scratch.execute("ALTER TABLE {s}.items ADD COLUMN extra int").await;

		let started = Instant::now();
		reloader.reload().await.expect("the reload");
		assert!(started.elapsed() < Duration::from_millis(1000), "{:?}", started.elapsed());
		assert!(
			!request.is_finished(),
			"the request was still running when the schema was swapped"
		);

		// The schema in use has the new column, and the request that was running does not wait for
		// it or lose its answer.
		let live = reloader.schema.read().await.clone();
		let fields = live
			.execute(r#"{ __type(name: "Item") { fields { name } } }"#)
			.await
			.into_result()
			.unwrap()
			.data
			.into_json()
			.unwrap();
		assert!(fields.to_string().contains("extra"), "{fields}");
		let answer = request.await.unwrap();
		assert_eq!(answer["data"]["slows"]["nodes"][0]["id"], 1, "{answer}");
		scratch.remove().await;
	}

	/// A burst of notifications is one rebuild, after the burst; a payload that is not
	/// `schema_updated` is none.
	#[tokio::test]
	async fn a_burst_of_notifications_is_one_rebuild() {
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY);";
		let Some(scratch) = Scratch::create("burst", ddl, 2).await else { return };
		let reloader = reloader(&scratch, &[], quick()).await;
		let (cfg, state) = (reloader.cfg.clone(), reloader.state.clone());
		let listening = listen_for_changes(&cfg, &test_database()).await.expect("listening");
		reloader.start(listening);

		for _ in 0..40 {
			notify(&scratch, &cfg, "schema_updated").await;
		}
		notify(&scratch, &cfg, "something else").await;
		until("the burst was not answered", || state.snapshot().reloads >= 1).await;
		tokio::time::sleep(Duration::from_millis(1000)).await;
		assert_eq!(state.snapshot().reloads, 1, "one rebuild for the whole burst");
		// Not a change: nothing to do.
		notify(&scratch, &cfg, "something else").await;
		tokio::time::sleep(Duration::from_millis(600)).await;
		assert_eq!(state.snapshot().reloads, 1);
		// The next change is rebuilt again.
		notify(&scratch, &cfg, "schema_updated").await;
		until("the next change was not answered", || state.snapshot().reloads == 2).await;
		scratch.remove().await;
	}

	/// The connection's driver never waits for the task: notifications that arrive while the task
	/// waits (here for a pool connection, as a rebuild does when the pool is busy) and a keep-alive
	/// that falls due do not stop either of them. With a queue of 16 they did.
	#[tokio::test]
	async fn notifications_that_pile_up_do_not_stop_the_listener() {
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY);";
		let Some(scratch) = Scratch::create("flood", ddl, 1).await else { return };
		let reloader = reloader(&scratch, &["--sl-keep-alive-interval", "30"], quick()).await;
		let (cfg, state) = (reloader.cfg.clone(), reloader.state.clone());
		let listening = listen_for_changes(&cfg, &test_database()).await.expect("listening");
		reloader.start(listening);

		// The pool's only connection is busy, so the first rebuild waits for it.
		let busy = scratch.pool.get().await.unwrap();
		notify(&scratch, &cfg, "schema_updated").await;
		tokio::time::sleep(Duration::from_millis(400)).await;
		for _ in 0..100 {
			notify(&scratch, &cfg, "schema_updated").await;
		}
		tokio::time::sleep(Duration::from_millis(300)).await;
		drop(busy);

		until("the rebuild never finished", || state.snapshot().reloads >= 1).await;
		// The task and the connection are alive: the next change is answered.
		let before = state.snapshot().reloads;
		notify(&scratch, &cfg, "schema_updated").await;
		until("the listener stopped", || state.snapshot().reloads > before).await;
		scratch.remove().await;
	}

	/// A rebuild that fails leaves the schema in place, says that it is stale and why, and is tried
	/// again with a delay that grows, until it works.
	#[tokio::test]
	async fn a_failed_rebuild_is_stale_and_tried_again() {
		let ddl =
			"CREATE TABLE {s}.items (id text PRIMARY KEY); INSERT INTO {s}.items VALUES ('a');";
		let Some(scratch) = Scratch::create("retry", ddl, 2).await else { return };
		let logs = Logs::capture();
		// A rebuild takes longer than this: every attempt fails.
		let impossible = Timing { rebuild_timeout: Duration::from_millis(1), ..quick() };
		let reloader = reloader(&scratch, &[], impossible).await;
		let (cfg, state, live) =
			(reloader.cfg.clone(), reloader.state.clone(), reloader.schema.clone());
		// The same reloader, with the time a rebuild needs.
		let possible = Reloader {
			pool: reloader.pool.clone(),
			schema_pool: reloader.schema_pool.clone(),
			schema: live.clone(),
			cfg: cfg.clone(),
			db: test_database(),
			state: state.clone(),
			timing: quick(),
		};
		let listening = listen_for_changes(&cfg, &test_database()).await.expect("listening");
		reloader.start(listening);

		notify(&scratch, &cfg, "schema_updated").await;
		until("the failures were not recorded", || {
			state.snapshot().stale.is_some_and(|stale| stale.attempts >= 3)
		})
		.await;
		let snapshot = state.snapshot();
		let stale = snapshot.stale.expect("stale");
		assert!(stale.error.contains("not rebuilt within"), "{}", stale.error);
		assert_eq!(snapshot.reloads, 0);
		assert!(logs.text().contains("Failed to rebuild schema"), "{}", logs.text());

		// The service goes on answering with the schema it has.
		let served = (live.read().await.clone(), cfg.clone());
		let answer = scratch.query(&served, "{ items { totalCount } }").await;
		assert_eq!(answer["data"]["items"]["totalCount"], 1, "{answer}");

		// A rebuild that can finish ends it.
		possible.reload().await.expect("the reload");
		let snapshot = state.snapshot();
		assert!(snapshot.stale.is_none());
		assert_eq!(snapshot.reloads, 1);
		scratch.remove().await;
	}

	/// A panic while the schema is built is an error that the task survives.
	#[tokio::test]
	async fn a_panic_in_the_build_is_an_error() {
		let error = blocking(|| -> u8 { panic!("a table made the build panic") }).await;
		assert!(format!("{:#}", error.unwrap_err()).contains("panicked"));
		assert_eq!(blocking(|| 7).await.unwrap(), 7);
	}

	/// A connection that is lost is opened again, and the schema is rebuilt once it listens.
	#[tokio::test]
	async fn a_lost_connection_is_opened_again_and_the_schema_rebuilt() {
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY);";
		let Some(scratch) = Scratch::create("lost", ddl, 2).await else { return };
		let role = format!("omni_listen_{}", std::process::id());
		scratch
			.execute(&format!(
				"DROP ROLE IF EXISTS {role}; CREATE ROLE {role} LOGIN PASSWORD 'pw'; \
				 GRANT USAGE ON SCHEMA {{s}} TO {role}; GRANT SELECT ON ALL TABLES IN SCHEMA {{s}} TO {role};"
			))
			.await;
		let reloader = reloader(&scratch, &[], quick()).await;
		let (cfg, state) = (reloader.cfg.clone(), reloader.state.clone());
		let db = crate::config::DbConfig {
			user: role.clone(),
			password: "pw".into(),
			..test_database()
		};
		let reloader = Reloader { db: db.clone(), ..reloader };
		let listening = listen_for_changes(&cfg, &db).await.expect("listening");
		reloader.start(listening);

		// The server ends the session that listens.
		scratch
			.execute(&format!(
				"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '{role}'"
			))
			.await;
		until("nothing was rebuilt after the connection was lost", || {
			state.snapshot().reloads >= 1
		})
		.await;
		// It listens again: a change is answered.
		let before = state.snapshot().reloads;
		notify(&scratch, &cfg, "schema_updated").await;
		until("the new connection does not listen", || state.snapshot().reloads > before).await;
		scratch.remove().await;
		crate::db::pool::test_admin()
			.await
			.batch_execute(&format!("DROP ROLE {role}"))
			.await
			.unwrap();
	}
}
