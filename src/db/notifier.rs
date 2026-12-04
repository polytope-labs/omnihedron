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

//! One PostgreSQL connection that listens for every subscriber.
//!
//! A subscription needs the notifications of a table's channel for as long as the client stays
//! connected. Giving each subscriber a connection of its own would use up the server's
//! connections at a few hundred clients, so the process keeps a single `LISTEN` connection and
//! fans each notification out to the subscribers of its channel.
//!
//! A notification is parsed once, when it arrives, and every subscriber of its channel gets the
//! same [`Event`], which also holds what they read of the database for it, once.
//!
//! The connection is opened again when it is lost, and every channel is listened to again.
//! Notifications sent while it was down are not replayed, as with any `LISTEN`, and the
//! subscribers are told: each gets a [`Notice::Gap`] when the connection is back, and what it does
//! with one is for the subscription to say. (The first connection is not a gap.) The connection is
//! a [`Listener`], whose driver passes each notification on without waiting for anything.

use std::{
	collections::HashMap,
	future::Future,
	sync::{Arc, Mutex, OnceLock},
	time::Duration,
};

use serde_json::Value;
use tokio::sync::{OnceCell, broadcast, mpsc};
use tracing::{debug, error, info};

use super::listen::Listener;
use crate::config::{Config, DbConfig};

/// Notifications a subscriber may fall behind by before it is told it did: a subscriber that
/// reads slower than this is not keeping up, and more would only be memory held for it.
pub const BACKLOG: usize = 1024;

/// A notification, parsed once for all the subscribers of its channel.
pub struct Event {
	/// The payload of the notification.
	pub value: Value,
	/// What the subscribers of this event read of the database, read once.
	entity: OnceCell<Result<Option<Value>, String>>,
}

impl Event {
	/// An event from the text of a notification.
	pub fn parse(payload: &str) -> serde_json::Result<Self> {
		Ok(Self { value: serde_json::from_str(payload)?, entity: OnceCell::new() })
	}

	/// What `read` finds, for the first subscriber that asks, and the same answer, or the same
	/// failure, for every other: an event costs one statement, however many subscribe to it.
	pub async fn entity(
		&self,
		read: impl Future<Output = Result<Option<Value>, String>>,
	) -> Result<Option<Value>, String> {
		self.entity.get_or_init(|| read).await.clone()
	}
}

/// What reaches a subscriber.
#[derive(Clone)]
pub enum Notice {
	Event(Arc<Event>),
	/// The connection that listens was lost and has been opened again. Events were sent in the
	/// meantime that this subscriber did not get, or may not have.
	Gap,
}

/// How long the connection waits to be opened again, and for a statement.
#[derive(Clone, Copy)]
pub struct Timing {
	pub reconnect: Duration,
	/// A `LISTEN` or a keep-alive that takes longer has failed: a connection the network dropped
	/// without a word would otherwise hold it for ever.
	pub statement_timeout: Duration,
}

impl Default for Timing {
	fn default() -> Self {
		Self { reconnect: Duration::from_secs(5), statement_timeout: Duration::from_secs(10) }
	}
}

/// Fans PostgreSQL notifications out to subscribers.
pub struct Notifier {
	channels: Mutex<HashMap<String, broadcast::Sender<Notice>>>,
	/// Channels to start listening to, for the connection task.
	listen: mpsc::UnboundedSender<String>,
}

static GLOBAL: OnceLock<Arc<Notifier>> = OnceLock::new();

impl Notifier {
	/// The process's notifier, started on first use. Must run inside the Tokio runtime.
	pub fn global(cfg: &Arc<Config>) -> Arc<Notifier> {
		GLOBAL.get_or_init(|| Notifier::start(cfg.clone(), Timing::default())).clone()
	}

	/// A notifier that listens, until the process ends.
	pub fn start(cfg: Arc<Config>, timing: Timing) -> Arc<Notifier> {
		let (notifier, commands) = Notifier::detached();
		tokio::spawn(run(cfg, timing, notifier.clone(), commands));
		notifier
	}

	/// A notifier that is not connected to anything, and the commands it would send.
	pub(crate) fn detached() -> (Arc<Notifier>, mpsc::UnboundedReceiver<String>) {
		let (listen, commands) = mpsc::unbounded_channel();
		(Arc::new(Notifier { channels: Mutex::default(), listen }), commands)
	}

	/// The notifications of `channel` from now on.
	pub fn subscribe(&self, channel: &str) -> broadcast::Receiver<Notice> {
		let mut channels = self.channels.lock().expect("notifier lock");
		if let Some(sender) = channels.get(channel) {
			return sender.subscribe();
		}
		let (sender, receiver) = broadcast::channel(BACKLOG);
		channels.insert(channel.to_owned(), sender);
		// The connection task is gone only when the process is shutting down.
		let _ = self.listen.send(channel.to_owned());
		receiver
	}

	/// Hand a notification to the subscribers of its channel. It does not wait: it is called by
	/// the driver of the connection.
	pub(crate) fn dispatch(&self, channel: &str, payload: &str) {
		let sender = self.channels.lock().expect("notifier lock").get(channel).cloned();
		// With no subscriber left there is nobody to parse it for.
		let Some(sender) = sender.filter(|sender| sender.receiver_count() > 0) else { return };
		match Event::parse(payload) {
			Ok(event) => {
				let _ = sender.send(Notice::Event(Arc::new(event)));
			},
			Err(e) => error!(error = %e, "Failed to parse subscription notification payload"),
		}
	}

	/// Tell every subscriber that events may have been missed.
	pub(crate) fn gap(&self) {
		for sender in self.channels.lock().expect("notifier lock").values() {
			let _ = sender.send(Notice::Gap);
		}
	}

	pub(crate) fn channels(&self) -> Vec<String> {
		self.channels.lock().expect("notifier lock").keys().cloned().collect()
	}
}

async fn run(
	cfg: Arc<Config>,
	timing: Timing,
	notifier: Arc<Notifier>,
	mut commands: mpsc::UnboundedReceiver<String>,
) {
	// Whether a connection was tried before: what was notified while there was none is lost.
	let mut again = false;
	loop {
		match session(&cfg, &timing, &notifier, &mut commands, again).await {
			Ok(()) => return,
			Err(e) => error!(
				error = %e,
				retry_in_s = timing.reconnect.as_secs_f32(),
				"Subscription listener lost its connection, reconnecting"
			),
		}
		again = true;
		tokio::time::sleep(timing.reconnect).await;
	}
}

/// One connection's lifetime. Returns `Ok` when nobody can ask for channels any more. `again` is
/// whether there was a connection before this one, or an attempt at one.
async fn session(
	cfg: &Config,
	timing: &Timing,
	notifier: &Arc<Notifier>,
	commands: &mut mpsc::UnboundedReceiver<String>,
	again: bool,
) -> anyhow::Result<()> {
	let db = DbConfig::from_env()?;
	let channels = notifier.channels();
	let dispatcher = notifier.clone();
	let mut listener =
		Listener::open(cfg, &db, &channels, timing.statement_timeout, move |notification| {
			dispatcher.dispatch(notification.channel(), notification.payload())
		})
		.await?;
	info!(channels = channels.len(), "Listening for subscription events");
	// Whatever was notified while nothing listened is lost, and so is what was notified to a
	// subscriber that arrived while the connection was down. The first connection is no gap: it is
	// opened as the service starts, and what a subscriber of that moment has missed is what any
	// `LISTEN` misses before it has run.
	if again {
		notifier.gap();
	}

	let period = Duration::from_millis(cfg.sl_keep_alive_interval.max(1));
	let mut keep_alive = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
	keep_alive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	loop {
		tokio::select! {
			command = commands.recv() => match command {
				Some(channel) => {
					debug!(%channel, "Listening to a new channel");
					listener.listen(&channel).await?;
				},
				None => return Ok(()),
			},
			_ = keep_alive.tick() => listener.keep_alive().await?,
			() = listener.closed() => anyhow::bail!("connection closed"),
		}
	}
}

#[cfg(test)]
mod tests {
	use std::sync::atomic::{AtomicUsize, Ordering};

	use tokio::time::timeout;

	use super::*;
	use crate::db::pool::{test_admin, test_config};

	fn payload(notice: Notice) -> Value {
		match notice {
			Notice::Event(event) => event.value.clone(),
			Notice::Gap => panic!("a gap, not an event"),
		}
	}

	#[tokio::test]
	async fn subscribers_of_a_channel_get_its_notifications() {
		let (notifier, mut commands) = Notifier::detached();
		let mut a = notifier.subscribe("0xaa");
		let mut a2 = notifier.subscribe("0xaa");
		let mut b = notifier.subscribe("0xbb");
		// The connection is told about each channel once.
		assert_eq!(commands.recv().await.as_deref(), Some("0xaa"));
		assert_eq!(commands.recv().await.as_deref(), Some("0xbb"));
		assert!(commands.try_recv().is_err());

		notifier.dispatch("0xaa", r#"{"n":1}"#);
		notifier.dispatch("0xbb", r#"{"n":2}"#);
		notifier.dispatch("0xcc", r#"{"n":3}"#);
		assert_eq!(payload(a.recv().await.unwrap())["n"], 1);
		assert_eq!(payload(a2.recv().await.unwrap())["n"], 1);
		assert_eq!(payload(b.recv().await.unwrap())["n"], 2);
		assert!(b.try_recv().is_err());
	}

	#[tokio::test]
	async fn a_late_subscriber_misses_what_came_before() {
		let (notifier, _commands) = Notifier::detached();
		let _first = notifier.subscribe("0xaa");
		notifier.dispatch("0xaa", r#"{"n":1}"#);
		let mut late = notifier.subscribe("0xaa");
		notifier.dispatch("0xaa", r#"{"n":2}"#);
		assert_eq!(payload(late.recv().await.unwrap())["n"], 2);
	}

	/// A notification is parsed once, whoever subscribes: every subscriber holds the one event.
	/// What is not JSON reaches nobody, and is not parsed again for each.
	#[tokio::test]
	async fn a_notification_is_parsed_once_for_all_its_subscribers() {
		let (notifier, _commands) = Notifier::detached();
		let mut subscribers: Vec<_> = (0..3).map(|_| notifier.subscribe("0xaa")).collect();
		notifier.dispatch("0xaa", r#"{"id":"a"}"#);
		notifier.dispatch("0xaa", "not json");
		let mut events = vec![];
		for subscriber in &mut subscribers {
			let Notice::Event(event) = subscriber.recv().await.unwrap() else { panic!("a gap") };
			assert!(subscriber.try_recv().is_err(), "the text that is not JSON was delivered");
			events.push(event);
		}
		assert!(events.iter().all(|event| Arc::ptr_eq(event, &events[0])));
	}

	/// What subscribers read of the database for an event is read once, however many ask at the
	/// same time, and a failure is every subscriber's failure.
	#[tokio::test]
	async fn what_is_read_for_an_event_is_read_once() {
		let event = Arc::new(Event::parse(r#"{"id":"a"}"#).unwrap());
		let reads = AtomicUsize::new(0);
		let read = |answer: Result<Option<Value>, String>| {
			let reads = &reads;
			async move {
				reads.fetch_add(1, Ordering::SeqCst);
				tokio::time::sleep(Duration::from_millis(20)).await;
				answer
			}
		};
		let row = Ok(Some(serde_json::json!({ "id": "a" })));
		let answers =
			futures_util::future::join_all((0..8).map(|_| event.entity(read(row.clone())))).await;
		assert_eq!(reads.load(Ordering::SeqCst), 1);
		assert!(answers.iter().all(|answer| *answer == row));
		// A later subscriber of the same event does not read it again.
		assert_eq!(event.entity(read(Ok(None))).await, row);
		assert_eq!(reads.load(Ordering::SeqCst), 1);

		let failed = Event::parse("{}").unwrap();
		let first = failed.entity(read(Err("the pool is closed".into()))).await;
		assert_eq!(first, Err("the pool is closed".to_string()));
		assert_eq!(failed.entity(read(Ok(None))).await, first);
	}

	/// Every subscriber is told of a gap, and a subscriber that is behind by more than the backlog
	/// is told that it is.
	#[tokio::test]
	async fn subscribers_are_told_of_a_gap_and_of_falling_behind() {
		let (notifier, _commands) = Notifier::detached();
		let (mut a, mut b) = (notifier.subscribe("0xaa"), notifier.subscribe("0xbb"));
		notifier.gap();
		assert!(matches!(a.recv().await, Ok(Notice::Gap)));
		assert!(matches!(b.recv().await, Ok(Notice::Gap)));
		for n in 0..BACKLOG + 5 {
			notifier.dispatch("0xaa", &format!(r#"{{"n":{n}}}"#));
		}
		assert!(matches!(a.recv().await, Err(broadcast::error::RecvError::Lagged(_))));
	}

	/// What a test runs the notifier against: the test database, and a channel of its own.
	async fn started(tag: &str, timing: Timing) -> Option<(Arc<Notifier>, String)> {
		crate::db::pool::database_pool(1).await?;
		let channel = format!("omni_notifier_{tag}_{}", std::process::id());
		Some((Notifier::start(Arc::new(test_config(1)), timing), channel))
	}

	async fn notify(channel: &str, payload: &str) {
		test_admin()
			.await
			.query("SELECT pg_notify($1, $2)", &[&channel, &payload])
			.await
			.expect("a notification is sent");
	}

	/// The next event of `subscriber`, within ten seconds.
	async fn next(subscriber: &mut broadcast::Receiver<Notice>) -> Notice {
		timeout(Duration::from_secs(10), subscriber.recv())
			.await
			.expect("a notice within ten seconds")
			.expect("a notice")
	}

	/// Notifications reach a subscriber through a real connection, and a connection that is
	/// terminated is opened again: the subscriber is told that events may have been missed, and
	/// receives the events that come after.
	#[tokio::test]
	async fn subscribers_survive_a_lost_connection_and_are_told() {
		let timing = Timing { reconnect: Duration::from_millis(200), ..Timing::default() };
		let Some((notifier, channel)) = started("lost", timing).await else { return };
		let mut subscriber = notifier.subscribe(&channel);
		let admin = test_admin().await;
		// `LISTEN` takes effect when the connection has run it, which nothing reports.
		let sent = async {
			loop {
				notify(&channel, r#"{"id":"before"}"#).await;
				if let Ok(Ok(notice)) = timeout(Duration::from_millis(200), subscriber.recv()).await
				{
					return notice;
				}
			}
		};
		let first = timeout(Duration::from_secs(10), sent).await.expect("an event");
		assert_eq!(payload(first)["id"], "before");

		// Drain what the loop above sent while it waited.
		while subscriber.try_recv().is_ok() {}
		let ended = admin
			.query(
				"SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
				 WHERE query = 'LISTEN \"' || $1 || '\"'",
				&[&channel],
			)
			.await
			.unwrap();
		assert_eq!(ended.len(), 1, "the connection that listens was found");

		assert!(matches!(next(&mut subscriber).await, Notice::Gap), "told of the gap");
		let after = async {
			loop {
				notify(&channel, r#"{"id":"after"}"#).await;
				if let Ok(Ok(notice)) = timeout(Duration::from_millis(200), subscriber.recv()).await
				{
					return notice;
				}
			}
		};
		let after = timeout(Duration::from_secs(10), after).await.expect("an event after it");
		assert_eq!(payload(after)["id"], "after");
	}

	/// A flood of notifications does not stop a statement of the connection that listens from
	/// being answered, which is what the driver does: when it passed them on through a queue, one
	/// that filled up while a `LISTEN` ran held the driver, and the `LISTEN` waited for it.
	#[tokio::test]
	async fn a_flood_of_notifications_cannot_stall_a_new_channel() {
		let Some((notifier, busy)) = started("flood", Timing::default()).await else { return };
		let quiet = format!("{busy}_quiet");
		let _flooded = notifier.subscribe(&busy);
		let sender = tokio::spawn({
			let busy = busy.clone();
			async move {
				let admin = test_admin().await;
				// Over and over, so that a flood is arriving whenever the other channel is asked
				// for.
				loop {
					admin
						.execute(
							"SELECT pg_notify($1, i::text) FROM generate_series(1, 5000) AS i",
							&[&busy],
						)
						.await
						.unwrap();
					tokio::time::sleep(Duration::from_millis(100)).await;
				}
			}
		});
		// The flood is arriving: listen to another channel.
		let mut asked = notifier.subscribe(&quiet);
		let heard = async {
			loop {
				notify(&quiet, r#"{"id":"quiet"}"#).await;
				if let Ok(Ok(Notice::Event(event))) =
					timeout(Duration::from_millis(200), asked.recv()).await
				{
					return event;
				}
			}
		};
		let event = timeout(Duration::from_secs(20), heard)
			.await
			.expect("a channel asked for during a flood was never listened to");
		sender.abort();
		assert_eq!(event.value["id"], "quiet");
	}
}
