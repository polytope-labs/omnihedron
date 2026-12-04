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

//! A PostgreSQL connection that listens for notifications, for the two things that do: the schema
//! listener ([`crate::hot_reload`]) and the subscriptions ([`super::notifier`]).
//!
//! The connection's driver reads what the server sends, and everything the connection does waits
//! for it: a statement is answered through it. So what the driver does with a notification must
//! never wait for anything. A driver that passed notifications on through a queue deadlocked when
//! the queue was full while the task that empties it was in a statement, which only the driver
//! can answer. [`Listener::open`] takes the function that handles a notification, and that function
//! is called by the driver: it may mark, or send to a channel that does not wait, and nothing more.

use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_postgres::{AsyncMessage, Notification};
use tracing::warn;

use super::pool::{build_tls_connector, session_config};
use crate::config::{Config, DbConfig};

/// The statement that listens on `channel`.
pub fn listen_statement(channel: &str) -> String {
	format!("LISTEN {}", crate::sql::quote(channel))
}

/// A connection that listens on the channels it was opened with, and on those it is asked to.
pub struct Listener {
	client: tokio_postgres::Client,
	driver: JoinHandle<()>,
	/// How long a statement has before the connection is given up as lost.
	statement_timeout: Duration,
}

impl Listener {
	/// Open the connection (to the primary: `LISTEN` works nowhere else) and `LISTEN` on each of
	/// `channels`. `on_notification` runs on the driver of the connection for every notification,
	/// see the module.
	pub async fn open(
		cfg: &Config,
		db: &DbConfig,
		channels: &[String],
		statement_timeout: Duration,
		mut on_notification: impl FnMut(Notification) + Send + 'static,
	) -> anyhow::Result<Self> {
		let tls = build_tls_connector(cfg)?;
		let (client, mut connection) =
			session_config(db, cfg, &db.host, false).connect(tls).await?;
		let driver = tokio::spawn(async move {
			loop {
				match futures_util::future::poll_fn(|cx| connection.poll_message(cx)).await {
					Some(Ok(AsyncMessage::Notification(n))) => on_notification(n),
					Some(Ok(_)) => {},
					Some(Err(e)) => {
						warn!(error = %e, "A connection that listens for notifications failed");
						break;
					},
					None => break,
				}
			}
		});
		let listener = Self { client, driver, statement_timeout };
		for channel in channels {
			listener
				.listen(channel)
				.await
				.map_err(|e| e.context(format!("LISTEN on {channel}")))?;
		}
		Ok(listener)
	}

	/// Listen on one more channel.
	pub async fn listen(&self, channel: &str) -> anyhow::Result<()> {
		self.execute(&listen_statement(channel)).await
	}

	/// A statement that asks nothing of the database, to keep the server from closing a connection
	/// it takes for idle, and to find out that this one is lost.
	pub async fn keep_alive(&self) -> anyhow::Result<()> {
		self.execute("SELECT 1").await
	}

	async fn execute(&self, sql: &str) -> anyhow::Result<()> {
		tokio::time::timeout(self.statement_timeout, self.client.batch_execute(sql))
			.await
			.map_err(|_| {
				anyhow::anyhow!("`{sql}` did not finish within {:?}", self.statement_timeout)
			})?
			.map_err(Into::into)
	}

	/// Completes when the connection is gone.
	pub async fn closed(&mut self) {
		let _ = (&mut self.driver).await;
	}
}

impl Drop for Listener {
	fn drop(&mut self) {
		self.driver.abort();
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn channel_names_are_quoted() {
		assert_eq!(listen_statement("0xaa"), "LISTEN \"0xaa\"");
		assert_eq!(listen_statement("a\"b"), "LISTEN \"a\"\"b\"");
	}
}
