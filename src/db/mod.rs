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

//! PostgreSQL connection pool and schema discovery.
//!
//! - [`pool::create_pool`]              — builds a `deadpool-postgres` connection pool, optionally
//!   with TLS using the certificates from [`Config`].
//! - [`schema_discovery::discover_schema`] — resolves the target PostgreSQL schema name from the
//!   project name supplied via `--name`.

pub mod hash;
pub mod listen;
pub mod notifier;
pub mod pool;
pub mod schema_discovery;
pub mod stmt_cache;

use std::{
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
	time::Duration,
};

use tokio_util::sync::{CancellationToken, DropGuard};

pub use pool::create_pool;
#[cfg(test)]
pub use pool::unreachable_pool;
pub use schema_discovery::discover_schema;
pub use stmt_cache::StmtCache;

/// Checkout a connection from the pool with metrics instrumentation.
///
/// Records `omnihedron_db_pool_wait_duration_seconds` (time spent waiting for a
/// connection) and `omnihedron_connection_checkout_total` (success/timeout counter).
pub async fn checkout(
	pool: &deadpool_postgres::Pool,
) -> Result<deadpool_postgres::Client, deadpool_postgres::PoolError> {
	let start = std::time::Instant::now();
	let result = pool.get().await;
	crate::metrics::record_pool_wait(start.elapsed().as_secs_f64());
	match &result {
		Ok(_) => crate::metrics::record_connection_checkout("success"),
		Err(_) => crate::metrics::record_connection_checkout("timeout"),
	}
	result
}

/// Most statements one request may run. What a request may read is what this bounds, so a
/// statement that answers a page of parents at once (the dataloader's) counts for what it reads:
/// as many statements as it has parents when it reads a page of rows for each (the rows of a
/// connection, its count, its flags, its aggregates), and one for each thousand parents when it
/// reads one row for each (a relation to one row, the junction row of an edge). The heaviest
/// document a client application sends (a page of 100 orders, each with four nested connections and
/// two more for each of its fills) runs about 530 counted so; this is twenty times that, and what a
/// page of 1,000 of them would take.
pub const MAX_STATEMENTS: usize = 10_000;

/// Most statements one event of a subscription may run. A request is a document a client sent and
/// waits for; an event is resolved for every subscriber, on a table that may get one every moment,
/// so what it may ask of the database is much less. What a subscription selects under `_entity`
/// (the row, a relation or two) is a handful of statements.
pub const MAX_EVENT_STATEMENTS: usize = 1_000;

/// Why a statement did not return rows.
#[derive(Debug)]
pub enum Error {
	/// PostgreSQL, or the connection to it, failed.
	Postgres(tokio_postgres::Error),
	/// The request has run [`MAX_STATEMENTS`] statements already, or the event
	/// [`MAX_EVENT_STATEMENTS`].
	TooManyStatements { limit: usize, event: bool },
	/// The event has taken its time, and what it still asks of the database is not asked.
	EventDeadline(Duration),
	/// The request that asked is gone (its deadline passed, or its client left), and so is what it
	/// still asks of the database: see [`RequestClient::cancel_on_drop`].
	Cancelled,
}

impl From<tokio_postgres::Error> for Error {
	fn from(error: tokio_postgres::Error) -> Self {
		Self::Postgres(error)
	}
}

impl Error {
	/// PostgreSQL's own message, with its detail when it has one. `tokio_postgres::Error`'s
	/// `Display` of a server-side error is only "db error"; the real message (such as "canceling
	/// statement due to statement timeout") is inside the `DbError`.
	pub fn detail(&self) -> String {
		match self {
			Self::Postgres(e) => match e.as_db_error() {
				Some(db) => {
					let mut msg = db.message().to_string();
					if let Some(detail) = db.detail() {
						msg.push_str(": ");
						msg.push_str(detail);
					}
					msg
				},
				None => e.to_string(),
			},
			other => other.to_string(),
		}
	}

	/// Whether PostgreSQL refused a statement because of what the client sent: a value it cannot
	/// read as the type of the column (`22P02`, any error of class 22: a number out of range, a
	/// negative `LIMIT`), a comparison of types it has no operator for or a sort of a type that
	/// cannot be sorted (`42804`, `42846`, `42883`), or a statement past one of its limits
	/// (class 54). The statement is the service's and right; what it was given is not.
	fn caused_by_client(&self) -> bool {
		let Self::Postgres(error) = self else { return false };
		error.code().is_some_and(|state| {
			let code = state.code();
			code.starts_with("22") ||
				code.starts_with("54") ||
				matches!(code, "42804" | "42846" | "42883")
		})
	}

	/// Say that the statement `sql` failed: the statement (its placeholders, never its values) and
	/// what PostgreSQL said. A request that ran out of statements is the client's doing and is not
	/// logged once for each statement it asked for.
	///
	/// What a client sent is not an error of the service, and is logged where an operator asks for
	/// detail: at `debug`, because the client has the message already. A failure that is the
	/// service's or the database's (a timeout, a missing relation, a connection that broke) is an
	/// `error`. The message of PostgreSQL quotes the client's value, line breaks included, and a
	/// statement holds names from the catalog, so both are written escaped: nothing a client or a
	/// table's name holds can write a line of its own into the log.
	fn log(&self, sql: &str) {
		if !matches!(self, Self::Postgres(_)) {
			return;
		}
		// The start of a statement says which it is; a filter at its bounds makes one of a
		// hundred kilobytes.
		let sql = sql.char_indices().nth(MAX_LOGGED_SQL).map_or(sql, |(end, _)| &sql[..end]);
		let message = self.detail();
		if self.caused_by_client() {
			tracing::debug!(sql = ?sql, error = ?message, "Statement refused for a value of the request");
		} else {
			tracing::error!(sql = ?sql, error = ?message, "Statement failed");
		}
	}
}

/// How many failed statements of one request, or of one event, are logged, and how many
/// characters of each statement. A statement that fails under one row fails under every row: when
/// the connection of a request is lost, every statement it has left fails at once, and a request
/// may run [`MAX_STATEMENTS`].
const MAX_LOGGED_FAILURES: usize = 5;
const MAX_LOGGED_SQL: usize = 2_000;

impl std::fmt::Display for Error {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Postgres(error) => error.fmt(f),
			Self::TooManyStatements { limit, event } => write!(
				f,
				"The {} ran more than {limit} statements.",
				if *event { "event" } else { "request" }
			),
			Self::EventDeadline(within) => write!(
				f,
				"The event did not finish within {} ms and was cancelled.",
				within.as_millis()
			),
			Self::Cancelled => write!(f, "The request was cancelled."),
		}
	}
}

/// A per-request database client that shares a single connection and prepared
/// statement cache across all resolvers in a GraphQL request, the dataloader included.
///
/// A request holds one pooled connection and nothing it runs asks the pool for another. A request
/// that waited for a second connection while it held its first would, with enough of them at
/// once, leave every connection held by a request that waits for one.
pub struct RequestClient {
	source: Source,
	/// The statements run since the request began, or since the last [`Self::reset`], a statement
	/// for many parents counted for what it reads ([`Self::query_charged`]). A client may run
	/// `limit`: a request with many fields runs many, and the timeout of a statement does not
	/// bound their sum. The operations of a batch count on one: see [`Self::counting_on`].
	statements: Arc<AtomicUsize>,
	limit: usize,
	/// The statements that passed [`Self::begin`], however many parents each answers: a statement
	/// that was cancelled while it waited for a connection, or that could not connect, is in it.
	/// Tests read it; the bound is on `statements`.
	#[cfg(test)]
	round_trips: AtomicUsize,
	/// The statements that failed, and the ones refused for a value of the request: of each, the
	/// first [`MAX_LOGGED_FAILURES`] are logged.
	failures: AtomicUsize,
	refused: AtomicUsize,
	/// `--query-explain`: log every statement before it runs.
	explain: bool,
	/// Cancelled when the request that owns the client is dropped. A task that outlives the
	/// request (the dataloader runs the statements of many fields in one) holds the client too,
	/// and would go on asking the database for a request that is gone.
	cancelled: CancellationToken,
}

enum Source {
	/// One connection for the whole request, with its statement cache. The first statement takes
	/// it from the pool, so a request that is refused before it runs, or that asks nothing
	/// from the database, never waits for a connection.
	Held { pool: deadpool_postgres::Pool, held: tokio::sync::OnceCell<Lease> },
	/// A connection for as long as one statement runs, for clients that outlive a request. At most
	/// as many statements run at once as `gate` has permits, so that what a burst of events asks
	/// of the pool leaves connections for requests.
	///
	/// What one event asks of the database has a time of its own, counted from the first statement
	/// after [`RequestClient::reset`]: see [`Within`].
	Pooled {
		pool: deadpool_postgres::Pool,
		gate: std::sync::Arc<tokio::sync::Semaphore>,
		within: Within,
	},
}

/// How long the statements of one event of a subscription may take altogether, whatever they wait
/// for: a pool connection, the gate, the database. It runs from the event's first statement, so
/// that an event that asks nothing of the database has no time to run out, and the time between
/// two events is not counted.
struct Within {
	limit: Duration,
	started: std::sync::Mutex<Option<tokio::time::Instant>>,
}

impl Within {
	fn deadline(&self) -> tokio::time::Instant {
		let mut started = self.started.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
		*started.get_or_insert_with(tokio::time::Instant::now) + self.limit
	}

	/// Run `work`, which must end by the event's deadline.
	async fn run<T>(
		&self,
		work: impl std::future::Future<Output = Result<T, Error>>,
	) -> Result<T, Error> {
		tokio::time::timeout_at(self.deadline(), work)
			.await
			.unwrap_or(Err(Error::EventDeadline(self.limit)))
	}

	fn restart(&self) {
		*self.started.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
	}
}

/// How long a connection whose statement was abandoned is given to finish it before it is closed.
/// The server ends the statement by itself at `--query-timeout`, so this is only reached when the
/// connection is dead or the timeout is much longer than the default of ten seconds.
const ABANDONED_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// A connection taken from the pool for one request, and the statements prepared on it.
///
/// It goes back to the pool only when it is idle. A caller that goes away while its statement
/// runs (the client hangs up, the request's deadline passes) leaves the statement running on the
/// server, and the next request to get the connection would wait behind it. [`Drop`] hands such
/// a connection to [`settle`] instead of returning it.
struct Lease {
	/// Taken out only while the lease is dropped.
	client: Option<deadpool_postgres::Client>,
	session: tokio::sync::Mutex<Session>,
}

struct Session {
	cache: StmtCache,
	/// A statement was sent and has not finished. It still is when the lease is dropped if the
	/// future that ran it was dropped.
	busy: bool,
}

impl Lease {
	fn new(client: deadpool_postgres::Client) -> Self {
		let session = Session { cache: StmtCache::new(), busy: false };
		Self { client: Some(client), session: tokio::sync::Mutex::new(session) }
	}

	fn client(&self) -> &deadpool_postgres::Client {
		self.client.as_ref().expect("a lease holds its connection until it is dropped")
	}

	async fn query(
		&self,
		sql: &str,
		params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
	) -> Result<Vec<tokio_postgres::Row>, tokio_postgres::Error> {
		let mut session = self.session.lock().await;
		session.busy = true;
		let rows = session.cache.query(self.client(), sql, params).await;
		session.busy = false;
		rows
	}

	async fn query_one(
		&self,
		sql: &str,
		params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
	) -> Result<tokio_postgres::Row, tokio_postgres::Error> {
		let mut session = self.session.lock().await;
		session.busy = true;
		let row = session.cache.query_one(self.client(), sql, params).await;
		session.busy = false;
		row
	}

	async fn query_opt(
		&self,
		sql: &str,
		params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
	) -> Result<Option<tokio_postgres::Row>, tokio_postgres::Error> {
		let mut session = self.session.lock().await;
		session.busy = true;
		let row = session.cache.query_opt(self.client(), sql, params).await;
		session.busy = false;
		row
	}
}

impl Drop for Lease {
	fn drop(&mut self) {
		let session = self.session.get_mut();
		let preparing = session.cache.abandoned_preparing();
		if (session.busy || preparing) &&
			let Some(client) = self.client.take()
		{
			settle(client, preparing);
		}
	}
}

/// Give a connection with an abandoned statement back to the pool once the statement is over.
///
/// Statements on one connection run in order, so the empty one sent here answers when the
/// abandoned one has ended. A connection that does not answer in time, or fails, is closed
/// instead.
///
/// So is one that was abandoned while it prepared a statement, once it is idle: the server may
/// hold a statement that nothing names. `DEALLOCATE ALL` would drop it, and with it the
/// statements the driver keeps to look up types, which it would go on using. It is waited for
/// like any other, so that the pool does not open a connection in its place while its backend
/// still runs.
fn settle(client: deadpool_postgres::Client, preparing: bool) {
	let Ok(runtime) = tokio::runtime::Handle::try_current() else {
		drop(deadpool_postgres::Object::take(client));
		return;
	};
	runtime.spawn(async move {
		let idle = tokio::time::timeout(ABANDONED_WAIT, client.batch_execute("")).await;
		if preparing || !matches!(idle, Ok(Ok(()))) {
			drop(deadpool_postgres::Object::take(client));
		}
	});
}

/// A pool error as the statement error callers handle. Only a failing connection carries a
/// database error; the rest (the pool is closed, a wait timed out) are timeouts to a caller.
fn pool_error(error: deadpool_postgres::PoolError) -> Error {
	Error::Postgres(match error {
		deadpool_postgres::PoolError::Backend(e) => e,
		_ => tokio_postgres::Error::__private_api_timeout(),
	})
}

impl RequestClient {
	/// A client for one request. It takes no connection until it runs a statement.
	pub fn new(pool: &deadpool_postgres::Pool) -> Self {
		Self::with_explain(pool, false)
	}

	/// [`Self::new`], logging each statement at info level when `explain` is set.
	pub fn with_explain(pool: &deadpool_postgres::Pool, explain: bool) -> Self {
		let source = Source::Held { pool: pool.clone(), held: tokio::sync::OnceCell::new() };
		Self::of(source, explain)
	}

	/// A client that takes a connection from the pool for each statement and gives it back at
	/// once, after waiting for a permit of `gate`. A subscription lives for as long as its client
	/// stays connected, and must not keep a pooled connection that long. What it may ask for
	/// between two calls of [`Self::reset`] (one event) is at most [`MAX_EVENT_STATEMENTS`]
	/// statements and takes at most `within` altogether.
	pub fn pooled(
		pool: deadpool_postgres::Pool,
		gate: std::sync::Arc<tokio::sync::Semaphore>,
		explain: bool,
		within: Duration,
	) -> Self {
		let within = Within { limit: within, started: Default::default() };
		let mut client = Self::of(Source::Pooled { pool, gate, within }, explain);
		client.limit = MAX_EVENT_STATEMENTS;
		client
	}

	fn of(source: Source, explain: bool) -> Self {
		Self {
			source,
			statements: Arc::default(),
			limit: MAX_STATEMENTS,
			#[cfg(test)]
			round_trips: AtomicUsize::new(0),
			failures: AtomicUsize::new(0),
			refused: AtomicUsize::new(0),
			explain,
			cancelled: CancellationToken::new(),
		}
	}

	/// A client that may run `limit` statements.
	#[cfg(test)]
	pub(crate) fn with_limit(mut self, limit: usize) -> Self {
		self.limit = limit;
		self
	}

	/// How many statements passed `begin`: one for each, however many parents it answers.
	#[cfg(test)]
	pub(crate) fn round_trips(&self) -> usize {
		self.round_trips.load(Ordering::Relaxed)
	}

	/// A guard that cancels this client when it is dropped, for whoever owns the request to hold:
	/// whatever ends the request (its deadline, a client that hung up) ends its statements too.
	/// A statement that is running is abandoned, and its connection goes back to the pool when the
	/// client is dropped and the statement is over (see [`Lease`]); the ones that are still to run
	/// are refused.
	pub fn cancel_on_drop(&self) -> DropGuard {
		self.cancelled.clone().drop_guard()
	}

	/// Count the statements on `statements`, which the clients of one request share: a batch is
	/// one request, and the bound is on all of its operations together.
	pub fn counting_on(mut self, statements: Arc<AtomicUsize>) -> Self {
		self.statements = statements;
		self
	}

	/// Start counting again: the client serves the next event of a subscription, which has its
	/// own bound and its own time.
	pub fn reset(&self) {
		self.statements.store(0, Ordering::Relaxed);
		self.say_unlogged();
		if let Source::Pooled { within, .. } = &self.source {
			within.restart();
		}
	}

	/// The result of the statement `sql`, said if it failed: this is where every statement of
	/// every resolver passes, so that none has to log, and none can forget to. The first failures
	/// of a request are said in full, and the rest counted by [`Self::say_unlogged`].
	///
	/// What was refused for a value of the request is counted apart: it is logged at `debug`, and
	/// must not use up the lines of a failure of the database that comes after it.
	fn logged<T>(&self, sql: &str, result: Result<T, Error>) -> Result<T, Error> {
		if let Err(error @ Error::Postgres(_)) = &result {
			let count = if error.caused_by_client() { &self.refused } else { &self.failures };
			if count.fetch_add(1, Ordering::Relaxed) < MAX_LOGGED_FAILURES {
				error.log(sql);
			}
		}
		result
	}

	/// Say how many failed statements were not logged, and start counting again.
	fn say_unlogged(&self) {
		let failures = self.failures.swap(0, Ordering::Relaxed);
		if failures > MAX_LOGGED_FAILURES {
			tracing::warn!(
				more = failures - MAX_LOGGED_FAILURES,
				"More statements of the same request failed, and are not logged"
			);
		}
		let refused = self.refused.swap(0, Ordering::Relaxed);
		if refused > MAX_LOGGED_FAILURES {
			tracing::debug!(
				more = refused - MAX_LOGGED_FAILURES,
				"More statements of the same request were refused for its values, and are not logged"
			);
		}
	}

	/// Count a statement against the bound, and log it when `--query-explain` asks. A statement
	/// that counts as `weight` statements is counted `weight` times, all at once and before it
	/// runs: it is refused as a whole when they do not fit, and then costs nothing.
	fn begin(
		&self,
		weight: usize,
		sql: &str,
		params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
	) -> Result<(), Error> {
		if self.cancelled.is_cancelled() {
			return Err(Error::Cancelled);
		}
		let charged = self.statements.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |run| {
			run.checked_add(weight).filter(|total| *total <= self.limit)
		});
		if charged.is_err() {
			return Err(Error::TooManyStatements {
				limit: self.limit,
				event: matches!(self.source, Source::Pooled { .. }),
			});
		}
		#[cfg(test)]
		self.round_trips.fetch_add(1, Ordering::Relaxed);
		if self.explain {
			tracing::info!("SQL query: {sql} ({} parameters)", params.len());
		}
		Ok(())
	}

	/// The connection of a request, taken from the pool by the first statement that needs it.
	/// Statements that run at the same time wait for that one checkout.
	async fn connection<'a>(
		pool: &deadpool_postgres::Pool,
		held: &'a tokio::sync::OnceCell<Lease>,
	) -> Result<&'a Lease, Error> {
		held.get_or_try_init(|| async { Ok(Lease::new(checkout(pool).await?)) })
			.await
			.map_err(pool_error)
	}

	/// A connection for one statement of a pooled client, once the gate lets it through, and the
	/// permit that is kept until the statement is over.
	async fn lease<'a>(
		pool: &deadpool_postgres::Pool,
		gate: &'a tokio::sync::Semaphore,
	) -> Result<(Option<tokio::sync::SemaphorePermit<'a>>, Lease), Error> {
		// A closed gate is one nothing waits at any more: nothing closes it.
		let permit = gate.acquire().await.ok();
		Ok((permit, Lease::new(checkout(pool).await.map_err(pool_error)?)))
	}

	/// Execute a query using the shared connection and statement cache.
	pub async fn query(
		&self,
		sql: &str,
		params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
	) -> Result<Vec<tokio_postgres::Row>, Error> {
		self.query_charged(1, sql, params).await
	}

	/// [`Self::query`] for a statement that counts as `statements` against the bound, as the
	/// dataloader's do: one that answers a page of parents at once is charged for what it reads
	/// (see `resolvers::dataloader::Reads`), which is what bounds what a request reads. It is
	/// refused before it runs when the request has not that many left.
	pub async fn query_charged(
		&self,
		statements: usize,
		sql: &str,
		params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
	) -> Result<Vec<tokio_postgres::Row>, Error> {
		self.begin(statements, sql, params)?;
		let rows = self.until_cancelled(async {
			Ok(match &self.source {
				Source::Held { pool, held, .. } =>
					Self::connection(pool, held).await?.query(sql, params).await?,
				Source::Pooled { pool, gate, within } =>
					within
						.run(async {
							let (_permit, lease) = Self::lease(pool, gate).await?;
							Ok(lease.query(sql, params).await?)
						})
						.await?,
			})
		});
		self.logged(sql, rows.await)
	}

	/// Execute a query expecting exactly one row.
	pub async fn query_one(
		&self,
		sql: &str,
		params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
	) -> Result<tokio_postgres::Row, Error> {
		self.begin(1, sql, params)?;
		let rows = self.until_cancelled(async {
			Ok(match &self.source {
				Source::Held { pool, held, .. } =>
					Self::connection(pool, held).await?.query_one(sql, params).await?,
				Source::Pooled { pool, gate, within } =>
					within
						.run(async {
							let (_permit, lease) = Self::lease(pool, gate).await?;
							Ok(lease.query_one(sql, params).await?)
						})
						.await?,
			})
		});
		self.logged(sql, rows.await)
	}

	/// Execute a query expecting zero or one row.
	#[allow(dead_code)]
	pub async fn query_opt(
		&self,
		sql: &str,
		params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
	) -> Result<Option<tokio_postgres::Row>, Error> {
		self.begin(1, sql, params)?;
		let rows = self.until_cancelled(async {
			Ok(match &self.source {
				Source::Held { pool, held, .. } =>
					Self::connection(pool, held).await?.query_opt(sql, params).await?,
				Source::Pooled { pool, gate, within } =>
					within
						.run(async {
							let (_permit, lease) = Self::lease(pool, gate).await?;
							Ok(lease.query_opt(sql, params).await?)
						})
						.await?,
			})
		});
		self.logged(sql, rows.await)
	}

	/// `work`, which is dropped where it is when the client is cancelled: waiting for a connection
	/// or for the statement. A statement that was sent runs on in the server, and its connection
	/// is settled by [`Lease`]'s drop, as for a request that went past its deadline.
	async fn until_cancelled<T>(
		&self,
		work: impl std::future::Future<Output = Result<T, Error>>,
	) -> Result<T, Error> {
		tokio::select! {
			biased;
			_ = self.cancelled.cancelled() => Err(Error::Cancelled),
			result = work => result,
		}
	}
}

impl Drop for RequestClient {
	fn drop(&mut self) {
		self.say_unlogged();
	}
}

#[cfg(test)]
mod tests {
	use std::time::{Duration, Instant};

	use super::*;

	/// The bound is on the statements of a request, whether they run or fail, and on those of a
	/// client that outlives requests between two resets.
	#[tokio::test]
	async fn a_request_runs_a_bounded_number_of_statements() {
		let pool = unreachable_pool(1);
		let client = RequestClient::new(&pool).with_limit(3);
		for _ in 0..3 {
			assert!(matches!(client.query("SELECT 1", &[]).await, Err(Error::Postgres(_))));
		}
		for _ in 0..2 {
			let error = client.query_one("SELECT 1", &[]).await.unwrap_err();
			assert!(matches!(error, Error::TooManyStatements { .. }), "{error}");
			assert_eq!(error.to_string(), "The request ran more than 3 statements.");
		}
		assert_eq!(
			Error::TooManyStatements { limit: MAX_STATEMENTS, event: false }.to_string(),
			"The request ran more than 10000 statements."
		);
		// An event of a subscription has a bound much below a request's.
		let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
		let pooled = RequestClient::pooled(pool, gate, false, Duration::from_secs(30));
		assert_eq!(pooled.limit, MAX_EVENT_STATEMENTS);
		let pooled = pooled.with_limit(3);
		for round in 0..2 {
			for _ in 0..3 {
				assert!(matches!(pooled.query("SELECT 1", &[]).await, Err(Error::Postgres(_))));
			}
			let error = pooled.query("SELECT 1", &[]).await.unwrap_err();
			assert!(matches!(error, Error::TooManyStatements { .. }), "round {round}: {error}");
			assert_eq!(error.to_string(), "The event ran more than 3 statements.");
			// The next event of a subscription has a bound of its own.
			pooled.reset();
		}
	}

	/// A statement for many parents counts as one for each, before it runs: one that does not fit
	/// is refused as a whole and costs nothing, so that what is left still serves the next.
	#[tokio::test]
	async fn a_statement_for_many_parents_counts_for_each_and_is_refused_whole() {
		let pool = unreachable_pool(1);
		let client = RequestClient::new(&pool).with_limit(10);
		let ran = |client: &RequestClient| client.statements.load(Ordering::Relaxed);
		assert!(matches!(client.query_charged(6, "SELECT 1", &[]).await, Err(Error::Postgres(_))));
		assert_eq!((ran(&client), client.round_trips()), (6, 1));
		let error = client.query_charged(5, "SELECT 1", &[]).await.unwrap_err();
		assert!(matches!(error, Error::TooManyStatements { limit: 10, .. }), "{error}");
		assert_eq!((ran(&client), client.round_trips()), (6, 1));
		// What is left is still there.
		assert!(matches!(client.query_charged(4, "SELECT 1", &[]).await, Err(Error::Postgres(_))));
		assert_eq!(ran(&client), 10);
		assert!(matches!(
			client.query("SELECT 1", &[]).await,
			Err(Error::TooManyStatements { .. })
		));
		// More parents than the bound are refused whatever has run.
		client.reset();
		let error = client.query_charged(11, "SELECT 1", &[]).await.unwrap_err();
		assert!(matches!(error, Error::TooManyStatements { .. }), "{error}");
	}

	/// A client that is cancelled ends the statement it is running, and refuses the ones that are
	/// still to run without counting them. Its connection goes back to the pool idle once it is
	/// dropped and the statement that was abandoned is over.
	#[tokio::test]
	async fn a_cancelled_client_stops_its_statements() {
		let Some(pool) = pool::database_pool(1).await else { return };
		let client = Arc::new(RequestClient::new(&pool));
		let cancel = client.cancel_on_drop();
		let running = tokio::spawn({
			let client = client.clone();
			async move { client.query_one("SELECT pg_sleep(0.6)", &[]).await.map(|_| ()) }
		});
		tokio::time::sleep(Duration::from_millis(150)).await;
		let started = Instant::now();
		drop(cancel);
		let error = running.await.unwrap().unwrap_err();
		assert!(matches!(error, Error::Cancelled), "{error}");
		assert_eq!(error.to_string(), "The request was cancelled.");
		assert!(started.elapsed() < Duration::from_millis(300), "{:?}", started.elapsed());

		let ran = client.statements.load(Ordering::Relaxed);
		assert!(matches!(client.query("SELECT 1", &[]).await, Err(Error::Cancelled)));
		assert_eq!(client.statements.load(Ordering::Relaxed), ran);

		drop(client);
		for _ in 0..40 {
			if pool.status().available == 1 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
		assert_eq!(pool.status().available, 1);
		RequestClient::new(&pool).query_one("SELECT 1", &[]).await.unwrap();
	}

	/// What one event of a subscription asks of the database takes the time of a request, counted
	/// from its first statement, whatever it waits for. Past it a statement is not run, and the
	/// connection of one that is running is not given back until that statement is over. The next
	/// event has its own time.
	#[tokio::test]
	async fn an_event_has_the_time_of_a_request_for_its_statements() {
		let Some(pool) = pool::database_pool(2).await else { return };
		let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
		let client = RequestClient::pooled(pool.clone(), gate, false, Duration::from_millis(400));
		// A statement that waits for no one is well within it.
		client.query_one("SELECT pg_sleep(0.1)", &[]).await.unwrap();
		let started = Instant::now();
		let error = client.query_one("SELECT pg_sleep(2)", &[]).await.unwrap_err();
		assert!(matches!(error, Error::EventDeadline(_)), "{error}");
		assert_eq!(error.to_string(), "The event did not finish within 400 ms and was cancelled.");
		assert!(started.elapsed() < Duration::from_secs(1), "{:?}", started.elapsed());
		// What is left of the event asks nothing of the database.
		let started = Instant::now();
		let error = client.query_one("SELECT 1", &[]).await.unwrap_err();
		assert!(matches!(error, Error::EventDeadline(_)), "{error}");
		assert!(started.elapsed() < Duration::from_millis(100));

		// The next event has its own time, and what ran past the last one is settled before its
		// connection serves a statement again.
		client.reset();
		client.query_one("SELECT 1", &[]).await.unwrap();
	}

	/// A statement that fails under one row fails under every row. The first failures of a
	/// request are logged, the start of each statement only, and the rest are counted in one line.
	#[tokio::test]
	async fn the_failed_statements_of_a_request_are_not_all_logged() {
		let logs = crate::schema::testing::Logs::capture();
		let pool = unreachable_pool(1);
		let client = RequestClient::new(&pool);
		let long = format!("SELECT 1 /* {} */", "x".repeat(3 * MAX_LOGGED_SQL));
		for _ in 0..50 {
			assert!(client.query(&long, &[]).await.is_err());
		}
		assert!(!logs.text().contains("not logged"), "{}", logs.text());
		drop(client);
		let text = logs.text();
		assert_eq!(text.matches("Statement failed").count(), MAX_LOGGED_FAILURES, "{text}");
		assert!(text.contains("more=45"), "{text}");
		assert!(text.len() < 8 * MAX_LOGGED_SQL, "{} bytes logged", text.len());
	}

	/// What PostgreSQL refuses for a value of the request is logged at `debug` and counted apart:
	/// it writes no line at the default level, and leaves the lines of a failure of the database.
	#[tokio::test]
	async fn refused_values_do_not_use_up_the_lines_of_failures() {
		let Some(pool) = pool::database_pool(1).await else { return };
		let logs = crate::schema::testing::Logs::capture();
		let client = RequestClient::new(&pool);
		for _ in 0..20 {
			let refused = client.query("SELECT $1::text::int", &[&"not a number"]).await;
			assert!(refused.unwrap_err().caused_by_client());
		}
		assert!(client.query("SELECT * FROM no_such_table", &[]).await.is_err());
		drop(client);
		let text = logs.text();
		assert_eq!(text.matches("Statement failed").count(), 1, "{text}");
		assert!(!text.contains("not logged"), "{text}");
	}

	/// A pooled client runs as many statements at a time as its gate has permits, and gives the
	/// permit back when the statement is over, whether it worked or not.
	#[tokio::test]
	async fn a_pooled_client_waits_at_its_gate() {
		let Some(pool) = pool::database_pool(4).await else { return };
		let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
		let within = Duration::from_secs(30);
		let client =
			std::sync::Arc::new(RequestClient::pooled(pool.clone(), gate.clone(), false, within));
		let slow = {
			let client = client.clone();
			tokio::spawn(async move { client.query("SELECT pg_sleep(0.5)", &[]).await.map(|_| ()) })
		};
		while gate.available_permits() > 0 {
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
		// One statement is running: another waits, and the pool still has connections for
		// requests.
		let waiting = {
			let client = client.clone();
			tokio::spawn(async move { client.query_one("SELECT 1", &[]).await.map(|_| ()) })
		};
		tokio::time::sleep(Duration::from_millis(150)).await;
		assert!(!waiting.is_finished(), "the second statement did not wait for the gate");
		let request = RequestClient::new(&pool);
		let started = Instant::now();
		request.query_one("SELECT 1", &[]).await.unwrap();
		assert!(started.elapsed() < Duration::from_millis(300), "a request waited for the gate");
		slow.await.unwrap().unwrap();
		waiting.await.unwrap().unwrap();
		assert!(client.query("SELECT * FROM no_such_table", &[]).await.is_err());
		assert_eq!(gate.available_permits(), 1);
	}

	/// A statement whose caller went away is still running. Its connection is not idle, so it is
	/// not given back to the pool until the statement is over, and then it serves the next request
	/// at once.
	#[tokio::test]
	async fn a_connection_with_a_statement_still_running_is_not_given_back() {
		let Some(pool) = pool::database_pool(1).await else { return };
		let client = RequestClient::new(&pool);
		let slow = client.query("SELECT pg_sleep(1)", &[]);
		// The statement is sent, and then its caller is dropped, as when a client hangs up.
		assert!(tokio::time::timeout(Duration::from_millis(300), slow).await.is_err());
		drop(client);
		assert_eq!(pool.status().available, 0, "a busy connection went back to the pool");

		let started = Instant::now();
		let next = RequestClient::new(&pool);
		next.query_one("SELECT 1", &[]).await.unwrap();
		// It waited for the connection to be idle, and was not queued behind the statement on it.
		assert!(started.elapsed() < Duration::from_secs(3), "{:?}", started.elapsed());
		drop(next);
		let again = Instant::now();
		RequestClient::new(&pool).query_one("SELECT 1", &[]).await.unwrap();
		assert!(again.elapsed() < Duration::from_millis(500), "{:?}", again.elapsed());
		// One connection: the settled one is the one that came back, not a second.
		assert_eq!(pool.status().size, 1);
	}

	/// The driver keeps statements of its own on a connection, to look up a type it has not met.
	/// A connection that was settled still has them: a statement that names an enum for the first
	/// time on it is prepared like any other.
	#[tokio::test]
	async fn a_settled_connection_still_looks_up_a_type_it_has_not_met() {
		let ddl = "CREATE TYPE {s}.first AS ENUM ('a'); CREATE TYPE {s}.second AS ENUM ('b');";
		let Some(scratch) = crate::schema::testing::Scratch::create("settle", ddl, 1).await else {
			return;
		};
		let client = RequestClient::new(&scratch.pool);
		client.query(&format!("SELECT 'a'::{}.first", scratch.name), &[]).await.unwrap();
		let slow = client.query("SELECT pg_sleep(1)", &[]);
		assert!(tokio::time::timeout(Duration::from_millis(300), slow).await.is_err());
		drop(client);

		let next = RequestClient::new(&scratch.pool);
		let met = next.query(&format!("SELECT 'b'::{}.second", scratch.name), &[]).await;
		drop(next);
		scratch.remove().await;
		met.unwrap();
	}

	/// A statement abandoned while it was being prepared may be left on the server with no one to
	/// close it, so its connection is closed, and the next request gets a new one.
	#[tokio::test]
	async fn a_connection_abandoned_while_it_prepared_is_closed() {
		let Some(pool) = pool::database_pool(1).await else { return };
		let backend = "SELECT pg_backend_pid()";
		let client = RequestClient::new(&pool);
		let first: i32 = client.query_one(backend, &[]).await.unwrap().get(0);
		// Polled once: the statement is sent to be prepared, and the answer is not waited for.
		tokio::select! {
			biased;
			_ = client.query("SELECT 1 AS abandoned", &[]) => panic!("answered in one poll"),
			() = std::future::ready(()) => {},
		}
		drop(client);
		closed(&pool).await;

		let second: i32 = RequestClient::new(&pool).query_one(backend, &[]).await.unwrap().get(0);
		assert_ne!(first, second);
		assert_eq!(pool.status().size, 1);

		// The same when the request went on after it, and its last statement finished: the engine
		// drops the fields beside one that failed, and resolves the rest.
		let client = RequestClient::new(&pool);
		tokio::select! {
			biased;
			_ = client.query("SELECT 2 AS abandoned", &[]) => panic!("answered in one poll"),
			() = std::future::ready(()) => {},
		}
		client.query_one("SELECT 3", &[]).await.unwrap();
		drop(client);
		closed(&pool).await;
	}

	/// A connection that is to be closed is waited for first: its backend may still run a
	/// statement, and the pool must not open another in its place until that one is over.
	#[tokio::test]
	async fn a_connection_to_close_is_waited_for_while_its_statement_runs() {
		let Some(pool) = pool::database_pool(1).await else { return };
		let client = RequestClient::new(&pool);
		client.query_one("SELECT 1", &[]).await.unwrap();
		// A statement abandoned while it is prepared, then one abandoned while it runs.
		tokio::select! {
			biased;
			_ = client.query("SELECT 4 AS abandoned", &[]) => panic!("answered in one poll"),
			() = std::future::ready(()) => {},
		}
		let slow = client.query("SELECT pg_sleep(1)", &[]);
		assert!(tokio::time::timeout(Duration::from_millis(200), slow).await.is_err());
		drop(client);
		tokio::time::sleep(Duration::from_millis(200)).await;
		assert_eq!(pool.status().size, 1, "closed while its statement ran");
		closed(&pool).await;
	}

	/// Wait until the pool has closed its one connection: it is closed once it is idle, and never
	/// given back.
	async fn closed(pool: &deadpool_postgres::Pool) {
		for _ in 0..200 {
			assert_eq!(pool.status().available, 0, "the connection went back to the pool");
			if pool.status().size == 0 {
				return;
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		panic!("the connection was kept");
	}

	/// A request that finishes its statements, or fails them, gives its connection back at once.
	#[tokio::test]
	async fn an_idle_connection_goes_back_to_the_pool_at_once() {
		let Some(pool) = pool::database_pool(1).await else { return };
		let client = RequestClient::new(&pool);
		client.query_one("SELECT 1", &[]).await.unwrap();
		assert!(client.query("SELECT * FROM no_such_table", &[]).await.is_err());
		assert_eq!(pool.status().available, 0);
		drop(client);
		assert_eq!(pool.status().available, 1);
	}
}
