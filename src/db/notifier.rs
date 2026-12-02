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
//! The connection is re-established when it drops, and every channel is listened to again.
//! Notifications sent while it was down are not replayed, as with any `LISTEN`.

use std::{
	collections::HashMap,
	sync::{Arc, Mutex, OnceLock},
	time::Duration,
};

use tokio::sync::{broadcast, mpsc};
use tokio_postgres::AsyncMessage;
use tracing::{debug, error, info, warn};

use super::pool::build_tls_connector;
use crate::config::{Config, DbConfig};

/// Notifications a subscriber may fall behind by before it starts missing them.
const BACKLOG: usize = 1024;

/// Fans PostgreSQL notifications out to subscribers.
pub struct Notifier {
	channels: Mutex<HashMap<String, broadcast::Sender<Arc<str>>>>,
	/// Channels to start listening to, for the connection task.
	listen: mpsc::UnboundedSender<String>,
}

static GLOBAL: OnceLock<Arc<Notifier>> = OnceLock::new();

impl Notifier {
	/// The process's notifier, started on first use. Must run inside the Tokio runtime.
	pub fn global(cfg: &Arc<Config>) -> Arc<Notifier> {
		GLOBAL
			.get_or_init(|| {
				let (notifier, commands) = Notifier::detached();
				tokio::spawn(run(cfg.clone(), notifier.clone(), commands));
				notifier
			})
			.clone()
	}

	/// A notifier that is not connected to anything, and the commands it would send.
	fn detached() -> (Arc<Notifier>, mpsc::UnboundedReceiver<String>) {
		let (listen, commands) = mpsc::unbounded_channel();
		(Arc::new(Notifier { channels: Mutex::default(), listen }), commands)
	}

	/// The notifications of `channel` from now on.
	pub fn subscribe(&self, channel: &str) -> broadcast::Receiver<Arc<str>> {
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

	fn dispatch(&self, channel: &str, payload: &str) {
		if let Some(sender) = self.channels.lock().expect("notifier lock").get(channel) {
			// No receivers left is not an error: the subscribers all went away.
			let _ = sender.send(payload.into());
		}
	}

	fn channels(&self) -> Vec<String> {
		self.channels.lock().expect("notifier lock").keys().cloned().collect()
	}
}

fn listen_statement(channel: &str) -> String {
	format!("LISTEN \"{}\"", channel.replace('"', "\"\""))
}

async fn run(
	cfg: Arc<Config>,
	notifier: Arc<Notifier>,
	mut commands: mpsc::UnboundedReceiver<String>,
) {
	loop {
		match session(&cfg, &notifier, &mut commands).await {
			Ok(()) => return,
			Err(e) =>
				error!(error = %e, "Subscription listener lost its connection, reconnecting in 5s"),
		}
		tokio::time::sleep(Duration::from_secs(5)).await;
	}
}

/// One connection's lifetime. Returns `Ok` when nobody can ask for channels any more.
async fn session(
	cfg: &Config,
	notifier: &Notifier,
	commands: &mut mpsc::UnboundedReceiver<String>,
) -> anyhow::Result<()> {
	// LISTEN only works on the primary, whatever `DB_HOST_READ` says.
	let db = DbConfig::from_env()?;
	let mut pg = tokio_postgres::Config::new();
	pg.host(&db.host)
		.port(db.port)
		.user(&db.user)
		.password(db.password.as_str())
		.dbname(&db.database);
	let (client, mut connection) = pg.connect(build_tls_connector(cfg)?).await?;

	let (forward, mut notifications) = mpsc::channel::<tokio_postgres::Notification>(256);
	let driver = tokio::spawn(async move {
		loop {
			match futures_util::future::poll_fn(|cx| connection.poll_message(cx)).await {
				Some(Ok(AsyncMessage::Notification(n))) =>
					if forward.send(n).await.is_err() {
						break;
					},
				Some(Ok(_)) => {},
				Some(Err(e)) => {
					warn!(error = %e, "Subscription listener connection error");
					break;
				},
				None => break,
			}
		}
	});

	let result = async {
		for channel in notifier.channels() {
			client.batch_execute(&listen_statement(&channel)).await?;
		}
		info!(channels = notifier.channels().len(), "Listening for subscription events");
		let period = Duration::from_millis(cfg.sl_keep_alive_interval.max(1));
		let mut keep_alive = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
		keep_alive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
		loop {
			tokio::select! {
				notification = notifications.recv() => match notification {
					Some(n) => notifier.dispatch(n.channel(), n.payload()),
					None => anyhow::bail!("connection closed"),
				},
				command = commands.recv() => match command {
					Some(channel) => {
						debug!(%channel, "Listening to a new channel");
						client.batch_execute(&listen_statement(&channel)).await?;
					},
					None => return Ok(()),
				},
				_ = keep_alive.tick() => client.batch_execute("SELECT 1").await?,
			}
		}
	}
	.await;
	driver.abort();
	result
}

#[cfg(test)]
mod tests {
	use super::*;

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

		notifier.dispatch("0xaa", "one");
		notifier.dispatch("0xbb", "two");
		notifier.dispatch("0xcc", "nobody listens");
		assert_eq!(&*a.recv().await.unwrap(), "one");
		assert_eq!(&*a2.recv().await.unwrap(), "one");
		assert_eq!(&*b.recv().await.unwrap(), "two");
		assert!(b.try_recv().is_err());
	}

	#[tokio::test]
	async fn a_late_subscriber_misses_what_came_before() {
		let (notifier, _commands) = Notifier::detached();
		let _first = notifier.subscribe("0xaa");
		notifier.dispatch("0xaa", "early");
		let mut late = notifier.subscribe("0xaa");
		notifier.dispatch("0xaa", "late");
		assert_eq!(&*late.recv().await.unwrap(), "late");
	}

	#[test]
	fn channel_names_are_quoted() {
		assert_eq!(listen_statement("0xaa"), "LISTEN \"0xaa\"");
		assert_eq!(listen_statement("a\"b"), "LISTEN \"a\"\"b\"");
	}
}
