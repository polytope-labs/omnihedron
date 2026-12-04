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

//! What the service knows about whether its schema is the database's.
//!
//! The reload task writes it ([`SchemaState::loaded`], [`SchemaState::failed`]) and `/health`
//! reads it. A reload that fails leaves the schema that was built before in place, so the service
//! keeps answering; what it must not do is look as if nothing happened. The state says that the
//! schema is stale, since when and after how many attempts, and so does the metric
//! `omnihedron_schema_stale`. What failed is in the log: `/health` is on the public port, and the
//! database's own text (a host, a user, a table) is not for whoever asks.
//!
//! It also says whether the connection that hears of changes is there. Without it nothing
//! announces a change, and the schema is only as current as the last reload.

use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use tokio::sync::{Notify, watch};

use crate::metrics::{
	SCHEMA_LAST_RELOAD_TIMESTAMP_SECONDS, SCHEMA_LISTENER_CONNECTED, SCHEMA_RELOAD_FAILURES_TOTAL,
	SCHEMA_STALE,
};

/// How the schema was last built, and whether a reload since then has failed.
pub struct SchemaState {
	/// The PostgreSQL schema the service serves.
	pub schema_name: String,
	inner: Mutex<Inner>,
	/// The number of reloads that succeeded, for what must end when the schema is replaced.
	reloaded: watch::Sender<u64>,
	/// Whether requests read another host than the schema was read on (`DB_HOST_READ`).
	replica: bool,
}

struct Inner {
	loaded_at: DateTime<Utc>,
	table_count: usize,
	/// Reloads that succeeded since the service started.
	reloads: u64,
	failure: Option<Failure>,
	/// `None` without hot reload (`--disable-hot-schema`).
	hot_reload: Option<HotReload>,
}

struct Failure {
	since: DateTime<Utc>,
	attempts: u64,
}

struct HotReload {
	/// Whether the connection that listens for changes is open.
	listening: bool,
	/// What the task that reloads waits on.
	dirty: Arc<Notify>,
}

/// Whether the connection that hears of changes to the schema is there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListenerStatus {
	/// `--disable-hot-schema`: nothing listens, by choice.
	Disabled,
	Connected,
	/// It cannot be opened, or was lost: no change is announced until it is open again.
	Disconnected,
}

impl ListenerStatus {
	pub fn as_str(self) -> &'static str {
		match self {
			ListenerStatus::Disabled => "disabled",
			ListenerStatus::Connected => "listening",
			ListenerStatus::Disconnected => "disconnected",
		}
	}
}

/// A reading of [`SchemaState`].
pub struct Snapshot {
	/// When the schema in use was built, ISO 8601.
	pub loaded_at: String,
	/// The number of tables the database had when it was built (those the schema leaves out
	/// included): what `/health` compares with the database's now.
	pub table_count: usize,
	pub reloads: u64,
	/// Whether the schema is out of date because a reload has failed since it was built.
	pub stale: Option<Staleness>,
	pub listening: ListenerStatus,
}

pub struct Staleness {
	pub since: String,
	/// How many times a reload has failed in a row.
	pub attempts: u64,
}

impl SchemaState {
	/// The state of a schema that was just built from `table_count` tables.
	pub fn new(schema_name: String, table_count: usize) -> Self {
		let state = Self {
			schema_name,
			inner: Mutex::new(Inner {
				loaded_at: Utc::now(),
				table_count,
				reloads: 0,
				failure: None,
				hot_reload: None,
			}),
			reloaded: watch::channel(0).0,
			replica: false,
		};
		state.publish(Utc::now(), false);
		state
	}

	/// Requests read a replica, and the schema is read on the primary. The tables `/health`
	/// counts where requests read are then not the ones the schema was built from: while the
	/// replica is behind they differ, and a reload, which reads the primary, changes nothing.
	pub fn with_replica(mut self) -> Self {
		self.replica = true;
		self
	}

	/// Whether the number of tables requests see says anything about the schema: see
	/// [`Self::with_replica`].
	pub fn counts_its_own_tables(&self) -> bool {
		!self.replica
	}

	/// A reload read `table_count` tables, and the schema in use is the one built from what it
	/// read: a new one when `changed`, the one there was when the database is as it was.
	pub fn loaded(&self, table_count: usize, changed: bool) {
		let now = Utc::now();
		{
			let mut inner = self.lock();
			inner.loaded_at = now;
			inner.table_count = table_count;
			inner.reloads += 1;
			inner.failure = None;
		}
		self.publish(now, false);
		if changed {
			self.reloaded.send_modify(|reloads| *reloads += 1);
		}
	}

	/// Changes each time a reload swaps the schema. A WebSocket is served the schema that was
	/// current when it connected, and ends when this changes.
	pub fn reloads(&self) -> watch::Receiver<u64> {
		self.reloaded.subscribe()
	}

	/// A reload failed: the schema in use is the one built before.
	pub fn failed(&self) {
		let loaded_at = {
			let mut inner = self.lock();
			let attempts = inner.failure.as_ref().map_or(0, |f| f.attempts) + 1;
			let since = inner.failure.as_ref().map_or_else(Utc::now, |f| f.since);
			inner.failure = Some(Failure { since, attempts });
			inner.loaded_at
		};
		metrics::counter!(SCHEMA_RELOAD_FAILURES_TOTAL).increment(1);
		self.publish(loaded_at, true);
	}

	/// The task that reloads the schema is running, and waits on `dirty`. The connection that
	/// listens is not open until [`Self::listening`] says so.
	pub fn hot_reload(&self, dirty: Arc<Notify>) {
		self.lock().hot_reload = Some(HotReload { listening: false, dirty });
		metrics::gauge!(SCHEMA_LISTENER_CONNECTED).set(0.0);
	}

	/// The connection that listens for changes opened, or was lost.
	pub fn listening(&self, connected: bool) {
		if let Some(hot_reload) = self.lock().hot_reload.as_mut() {
			hot_reload.listening = connected;
		}
		metrics::gauge!(SCHEMA_LISTENER_CONNECTED).set(if connected { 1.0 } else { 0.0 });
	}

	/// The schema is out of date, and nothing announced it (the database has other tables than
	/// the schema was built from: a migration that sent no notification): have it reloaded. Does
	/// nothing without hot reload.
	pub fn out_of_date(&self) {
		let (loaded_at, dirty) = {
			let inner = self.lock();
			(inner.loaded_at, inner.hot_reload.as_ref().map(|h| h.dirty.clone()))
		};
		if let Some(dirty) = dirty {
			self.publish(loaded_at, true);
			dirty.notify_one();
		}
	}

	pub fn snapshot(&self) -> Snapshot {
		let inner = self.lock();
		Snapshot {
			loaded_at: inner.loaded_at.to_rfc3339(),
			table_count: inner.table_count,
			reloads: inner.reloads,
			stale: inner
				.failure
				.as_ref()
				.map(|f| Staleness { since: f.since.to_rfc3339(), attempts: f.attempts }),
			listening: match &inner.hot_reload {
				None => ListenerStatus::Disabled,
				Some(h) if h.listening => ListenerStatus::Connected,
				Some(_) => ListenerStatus::Disconnected,
			},
		}
	}

	fn publish(&self, loaded_at: DateTime<Utc>, stale: bool) {
		metrics::gauge!(SCHEMA_STALE).set(if stale { 1.0 } else { 0.0 });
		metrics::gauge!(SCHEMA_LAST_RELOAD_TIMESTAMP_SECONDS).set(loaded_at.timestamp() as f64);
	}

	fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
		// Nothing under the lock can panic, but a poisoned lock must not take `/health` with it.
		self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
	}
}

#[cfg(test)]
mod tests {
	use futures_util::FutureExt;

	use super::*;

	/// A failed reload says so, and why, and keeps saying so with the first time it failed, until a
	/// reload works.
	#[test]
	fn a_failed_reload_makes_the_schema_stale_until_one_works() {
		let state = SchemaState::new("app".into(), 3);
		let snapshot = state.snapshot();
		assert!(snapshot.stale.is_none());
		assert_eq!((snapshot.table_count, snapshot.reloads), (3, 0));

		state.failed();
		let first = state.snapshot();
		let stale = first.stale.expect("stale");
		assert_eq!(stale.attempts, 1);
		// What is served is still the schema of 3 tables, built when the service started.
		assert_eq!((first.table_count, first.loaded_at.as_str()), (3, snapshot.loaded_at.as_str()));

		state.failed();
		let second = state.snapshot().stale.expect("stale");
		assert_eq!(second.attempts, 2);
		assert_eq!(second.since, stale.since, "stale since the first failure");

		state.loaded(5, true);
		let snapshot = state.snapshot();
		assert!(snapshot.stale.is_none());
		assert_eq!((snapshot.table_count, snapshot.reloads), (5, 1));
	}

	/// Whoever waits for the schema to be replaced is told when a reload succeeds, and not when
	/// one fails.
	#[test]
	fn a_reload_that_works_is_told_to_those_who_wait_for_one() {
		let state = SchemaState::new("app".into(), 3);
		let mut reloads = state.reloads();
		assert!(!reloads.has_changed().unwrap());
		state.failed();
		assert!(!reloads.has_changed().unwrap());
		state.loaded(3, true);
		assert!(reloads.has_changed().unwrap());
		reloads.mark_unchanged();
		state.loaded(3, true);
		assert!(reloads.has_changed().unwrap());
	}

	/// Whether the connection that hears of changes is open is in the state, and in a metric once
	/// there is a task that listens; a reload asked for from outside reaches that task.
	#[test]
	fn the_state_knows_whether_the_listener_is_connected() {
		let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
		let handle = recorder.handle();
		metrics::with_local_recorder(&recorder, || {
			let state = SchemaState::new("app".into(), 3);
			assert_eq!(state.snapshot().listening, ListenerStatus::Disabled);
			// Without hot reload there is nothing to ask.
			state.out_of_date();
			assert!(!handle.render().contains(&format!("{SCHEMA_STALE} 1")));

			let dirty = Arc::new(Notify::new());
			state.hot_reload(dirty.clone());
			assert_eq!(state.snapshot().listening, ListenerStatus::Disconnected);
			assert!(handle.render().contains(&format!("{SCHEMA_LISTENER_CONNECTED} 0")));
			state.listening(true);
			assert_eq!(state.snapshot().listening, ListenerStatus::Connected);
			assert!(handle.render().contains(&format!("{SCHEMA_LISTENER_CONNECTED} 1")));
			state.listening(false);
			assert_eq!(state.snapshot().listening, ListenerStatus::Disconnected);

			// The task that waits on `dirty` is woken, and the metric says the schema is stale.
			state.out_of_date();
			assert!(dirty.notified().now_or_never().is_some());
			assert!(handle.render().contains(&format!("{SCHEMA_STALE} 1")));
		});
	}

	/// The metric says what `/health` says: 1 while stale, 0 once a reload works, and the failures
	/// are counted.
	#[test]
	fn the_metrics_follow_the_state() {
		let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
		let handle = recorder.handle();
		let line = |name: &str| {
			handle
				.render()
				.lines()
				.find(|l| l.starts_with(name))
				.unwrap_or_default()
				.to_string()
		};
		metrics::with_local_recorder(&recorder, || {
			let state = SchemaState::new("app".into(), 3);
			assert_eq!(line(SCHEMA_STALE), format!("{SCHEMA_STALE} 0"));
			state.failed();
			state.failed();
			assert_eq!(line(SCHEMA_STALE), format!("{SCHEMA_STALE} 1"));
			assert_eq!(
				line(SCHEMA_RELOAD_FAILURES_TOTAL),
				format!("{SCHEMA_RELOAD_FAILURES_TOTAL} 2")
			);
			state.loaded(3, true);
			assert_eq!(line(SCHEMA_STALE), format!("{SCHEMA_STALE} 0"));
			assert!(
				line(SCHEMA_LAST_RELOAD_TIMESTAMP_SECONDS)
					.split(' ')
					.last()
					.unwrap()
					.parse::<f64>()
					.unwrap() > 1.7e9
			);
		});
	}
}
