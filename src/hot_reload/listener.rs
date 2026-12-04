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
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
	time::{Duration, Instant},
};

use async_graphql::dynamic::Schema;
use deadpool_postgres::Pool;
use tokio::sync::Notify;
use tracing::{error, info};

use super::state::SchemaState;
use crate::{
	config::{Config, DbConfig},
	db::{
		hash::{hash_name, schema_channel_1x},
		listen::Listener,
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

/// What [`listen_for_changes`] opened, for [`Reloader::start`].
pub struct Listening {
	session: Option<Listener>,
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
) -> anyhow::Result<Listener> {
	let dirty = dirty.clone();
	let channels = channels(cfg);
	let listener = Listener::open(cfg, db, &channels, timing.statement_timeout, move |n| {
		// Any role may `NOTIFY` on a channel it knows the name of: only this payload counts.
		if n.payload() == "schema_updated" {
			dirty.notify_one();
		}
	})
	.await?;
	for channel in channels {
		info!(channel = %channel, "Listening for schema changes");
	}
	Ok(listener)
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
	/// [`Loaded::built_from`] of the schema in use.
	pub built_from: AtomicU64,
}

/// A schema, and what it was built from.
pub struct Loaded {
	pub schema: Schema,
	/// The tables the schema has: not those a name clash left out.
	pub tables: usize,
	/// The tables the catalog listed: what `/health` compares with the database's.
	pub listed: usize,
	pub enums: usize,
	pub search_functions: usize,
	/// [`Source::fingerprint`] of what it was read from.
	pub built_from: u64,
}

/// Everything a schema is built from, as the database has it.
struct Source {
	introspection: Introspection,
	/// The history mode: the name of the argument that asks for a height.
	historical: String,
}

impl Source {
	/// Read the database, in a task of its own. The reads hold a pooled connection while their
	/// statements run, and a caller that stops waiting (the rebuild timeout) would drop them in
	/// the middle of one: the connection goes back to the pool with the statement still running,
	/// and the next request waits behind it. The task goes on to its end, with the time each
	/// statement has, and gives the connection back when it is idle.
	async fn read(schema_pool: &Arc<Pool>, cfg: &Arc<Config>) -> anyhow::Result<Source> {
		let (pool, cfg) = (schema_pool.clone(), cfg.clone());
		tokio::spawn(async move {
			let introspection = introspect(&pool, &cfg.name).await?;
			// The history mode may have changed too. Not being able to read it fails the load: a
			// schema without the `timestamp` argument of a project that has it would be wrong
			// until the next one.
			let historical =
				crate::resolvers::metadata::historical_arg_name(&pool, &cfg.name).await?;
			Ok(Source { introspection, historical })
		})
		.await
		.map_err(|e| anyhow::anyhow!("Reading the schema panicked: {e}"))?
	}

	/// The same number for the same source. A reload that reads what the schema in use was built
	/// from has nothing to build: the listening connection was opened again, or what was
	/// announced is not something a schema is made of.
	fn fingerprint(&self) -> u64 {
		use std::hash::{Hash, Hasher};
		let Introspection { tables, enums, search_functions, listed: _ } = &self.introspection;
		let mut hasher = std::collections::hash_map::DefaultHasher::new();
		format!("{:?}", (tables, enums, search_functions, &self.historical)).hash(&mut hasher);
		hasher.finish()
	}

	/// Build the schema. This is CPU work, so it runs on the threads made for that; a panic in
	/// it, which nothing in the database should be able to cause, is an error here and not the
	/// end of the task that reloads.
	async fn build(self, cfg: &Arc<Config>) -> anyhow::Result<Loaded> {
		let built_from = self.fingerprint();
		let Source { introspection, historical } = self;
		let Introspection { tables, listed, enums, search_functions } = introspection;
		let cfg = cfg.clone();
		let search_functions_count = search_functions.len();
		let built =
			blocking(move || build_schema(&tables, &enums, cfg, &historical, &search_functions))
				.await??;
		Ok(Loaded {
			schema: built.schema,
			tables: built.tables,
			listed,
			enums: built.enums,
			search_functions: search_functions_count,
			built_from,
		})
	}
}

/// Read the database and build a schema from it: what the service starts with.
pub async fn load_schema(schema_pool: &Arc<Pool>, cfg: &Arc<Config>) -> anyhow::Result<Loaded> {
	Source::read(schema_pool, cfg).await?.build(cfg).await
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
		self.state.hot_reload(listening.dirty.clone());
		self.state.listening(listening.session.is_some());
		tokio::spawn(self.run(listening));
	}

	/// Read the database again and, when it is not what the schema in use was built from, build
	/// the schema again and swap it in. Fails, leaving the schema in use as it was, when the
	/// database cannot be read, the schema cannot be built, or either takes longer than
	/// [`Timing::rebuild_timeout`].
	pub async fn reload(&self) -> anyhow::Result<()> {
		let start = Instant::now();
		let read = async {
			let source = Source::read(&self.schema_pool, &self.cfg).await?;
			if source.fingerprint() == self.built_from.load(Ordering::Relaxed) {
				return Ok(Err(source.introspection.listed));
			}
			source.build(&self.cfg).await.map(Ok)
		};
		let read =
			tokio::time::timeout(self.timing.rebuild_timeout, read).await.map_err(|_| {
				anyhow::anyhow!(
					"The schema was not rebuilt within {} s",
					self.timing.rebuild_timeout.as_secs()
				)
			})??;
		let loaded = match read {
			Ok(loaded) => loaded,
			Err(listed) => {
				// Nothing to swap: the sockets keep the schema they have, and the connections
				// the statements they prepared.
				self.state.loaded(listed, false);
				info!(duration_ms = start.elapsed().as_millis() as u64, "Schema is unchanged");
				return Ok(());
			},
		};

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
		self.built_from.store(loaded.built_from, Ordering::Relaxed);
		self.state.loaded(loaded.listed, true);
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
						error!(error = ?e.to_string(), "Schema listener cannot connect, trying again");
						self.wait_to_reconnect(&dirty, &mut retry).await;
						continue;
					},
				},
			};
			self.state.listening(true);
			let reason = self.serve(session, &dirty, &mut retry).await;
			self.state.listening(false);
			error!(reason, "The schema listener lost its connection, connecting again");
			self.wait_to_reconnect(&dirty, &mut retry).await;
		}
	}

	/// Wait before the connection is opened again. What the listener cannot do must not stop the
	/// rest: a rebuild that failed is still tried again when it falls due, and one that
	/// `/health` asked for (the database has other tables than the schema) is made.
	async fn wait_to_reconnect(&self, dirty: &Notify, retry: &mut Retry) {
		let end = tokio::time::Instant::now() + self.timing.reconnect;
		loop {
			let retry_due = async {
				match retry.due {
					Some(due) => tokio::time::sleep_until(due).await,
					None => std::future::pending().await,
				}
			};
			tokio::select! {
				() = tokio::time::sleep_until(end) => return,
				_ = dirty.notified() => self.changed(dirty, retry).await,
				_ = retry_due => self.attempt(retry).await,
			}
		}
	}

	/// A change is announced: wait for the burst to end, then rebuild now, whatever came before
	/// forgotten.
	async fn changed(&self, dirty: &Notify, retry: &mut Retry) {
		self.settle(dirty).await;
		retry.delay = self.timing.backoff_start;
		self.attempt(retry).await;
	}

	/// Serve one connection until it fails: say why.
	async fn serve(
		&self,
		mut session: Listener,
		dirty: &Notify,
		retry: &mut Retry,
	) -> &'static str {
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
				_ = dirty.notified() => self.changed(dirty, retry).await,
				_ = retry_due => self.attempt(retry).await,
				_ = keep_alive.tick() => {
					if session.keep_alive().await.is_err() {
						break "the keep-alive statement failed";
					}
				},
				() = session.closed() => break "the connection closed",
			}
		};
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
				// What failed is for the log: `/health` is public, and says only that it did.
				error!(
					error = ?format!("{e:#}"),
					retry_in_s = retry.delay.as_secs_f32(),
					"Failed to rebuild schema, serving the last one"
				);
				self.state.failed();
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
			// Of no source: the first reload builds.
			built_from: AtomicU64::new(0),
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
		assert!(error.detail().contains("cached plan must not change result type"));

		reloader.reload().await.expect("the reload");
		read().await.expect("the statement is prepared again, for the new type");
		assert_eq!(reloader.state.snapshot().reloads, 1);
		scratch.remove().await;
	}

	/// A reload that reads what the schema in use was built from swaps nothing: the sockets, which
	/// end when the schema changes, stay, and the connections keep what they prepared. This is the
	/// reload after the listening connection was opened again, which a database that restarts
	/// causes for every instance at once.
	#[tokio::test]
	async fn a_reload_of_a_database_that_did_not_change_swaps_nothing() {
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY, n int);";
		let Some(scratch) = Scratch::create("same", ddl, 1).await else { return };
		let reloader = reloader(&scratch, &[], quick()).await;
		let mut swapped = reloader.state.reloads();
		// The statements prepared on the one connection of the pool.
		let prepared = || async { scratch.pool.get().await.unwrap().statement_cache.size() };

		// The first reload of this reloader builds: it was given a schema of no known source.
		reloader.reload().await.expect("the first reload");
		assert!(swapped.has_changed().unwrap());
		swapped.mark_unchanged();
		let client = RequestClient::new(&scratch.pool);
		client
			.query(&format!("SELECT id FROM {}.items", scratch.name), &[])
			.await
			.unwrap();
		drop(client);
		let kept = prepared().await;
		assert!(kept > 0);

		reloader.reload().await.expect("the reload of the same database");
		assert!(!swapped.has_changed().unwrap(), "the sockets were told of a new schema");
		// Reading the schema prepares statements of its own on the connection.
		assert!(prepared().await >= kept, "the prepared statements were dropped");
		// It is a reload all the same: the schema is known to be current.
		assert_eq!(reloader.state.snapshot().reloads, 2);

		// A comment is part of what a schema is built from.
		scratch.execute("COMMENT ON COLUMN {s}.items.n IS '@omit'").await;
		reloader.reload().await.expect("the reload after a change");
		assert!(swapped.has_changed().unwrap());
		assert_eq!(prepared().await, 0);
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
			built_from: AtomicU64::new(0),
		};
		let listening = listen_for_changes(&cfg, &test_database()).await.expect("listening");
		reloader.start(listening);

		notify(&scratch, &cfg, "schema_updated").await;
		until("the failures were not recorded", || {
			state.snapshot().stale.is_some_and(|stale| stale.attempts >= 3)
		})
		.await;
		let snapshot = state.snapshot();
		assert!(snapshot.stale.is_some());
		assert_eq!(snapshot.reloads, 0);
		// The log has what failed; `/health` does not.
		let log = logs.text();
		assert!(log.contains("Failed to rebuild schema"), "{log}");
		assert!(log.contains("not rebuilt within"), "{log}");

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

	/// A rebuild that is given up on does not give its connection back with a statement running,
	/// which the next request would wait behind: the read goes on in a task of its own, and the
	/// connection is the pool's again when that is over.
	#[tokio::test]
	async fn a_read_that_is_given_up_on_returns_its_connection_when_it_ends() {
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY);";
		let Some(scratch) = Scratch::create("giveup", ddl, 1).await else { return };
		let impossible = Timing { rebuild_timeout: Duration::from_millis(1), ..quick() };
		let reloader = reloader(&scratch, &[], impossible).await;
		let error = reloader.reload().await.expect_err("it takes longer than a millisecond");
		assert!(format!("{error:#}").contains("not rebuilt within"), "{error:#}");
		// The pool's one connection is still in the read's hands, in the middle of a statement.
		assert_eq!(scratch.pool.status().available, 0);
		until("the read did not end", || scratch.pool.status().available == 1).await;
		scratch.remove().await;
	}

	/// What the listener cannot do does not stop the rest: with no connection to listen on, a
	/// rebuild that was asked for (by `/health`, which saw other tables than the schema has) is
	/// made, and one that failed is tried again, until it works.
	#[tokio::test]
	async fn a_rebuild_is_made_and_retried_while_the_listener_cannot_connect() {
		use crate::hot_reload::state::ListenerStatus;
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY);";
		let Some(scratch) = Scratch::create("deaf", ddl, 2).await else { return };
		// A rebuild takes longer than this: every attempt fails.
		let impossible = Timing { rebuild_timeout: Duration::from_millis(1), ..quick() };
		let reloader = reloader(&scratch, &[], impossible).await;
		let state = reloader.state.clone();
		// Nothing listens at that port.
		let nowhere = crate::config::DbConfig { port: 1, ..test_database() };
		let reloader = Reloader { db: nowhere, ..reloader };
		reloader.start(Listening { session: None, dirty: Arc::new(Notify::new()) });
		assert_eq!(state.snapshot().listening, ListenerStatus::Disconnected);

		state.out_of_date();
		until("the rebuild was not made again while nothing listened", || {
			state.snapshot().stale.is_some_and(|stale| stale.attempts >= 3)
		})
		.await;
		assert_eq!(state.snapshot().listening, ListenerStatus::Disconnected);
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
