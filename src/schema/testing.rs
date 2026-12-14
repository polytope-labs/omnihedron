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

//! A real schema over the test database, for the tests of what runs against it.

use std::sync::Arc;

use async_graphql::dynamic::Schema;
use deadpool_postgres::Pool;

use crate::{
	config::{Cli, Config},
	introspection::{Introspection, introspect},
	schema::build_schema,
};

/// The schema `name` of the test database as the service builds it, with `flags` (after
/// `--name` and `--max-connection`, which come from `name` and `pool`) and the configuration it was
/// built with. `None` when the database has no such schema, so the test is skipped; with `CI` set
/// it must be there.
pub async fn database_schema(
	pool: &Arc<Pool>,
	name: &str,
	flags: &[&str],
) -> Option<(Schema, Arc<Config>)> {
	let max = pool.status().max_size.to_string();
	let args = ["omnihedron", "--name", name, "--max-connection", &max]
		.into_iter()
		.chain(flags.iter().copied());
	let Cli::Serve(cfg) = Cli::try_parse_from(args).expect("flags") else {
		panic!("a server command line");
	};
	let cfg = Arc::new(*cfg);
	let Introspection { tables, enums, search_functions, .. } =
		introspect(pool, name).await.expect("introspection");
	if tables.is_empty() {
		assert!(std::env::var("CI").is_err(), "the schema {name} is missing and CI is set");
		eprintln!("SKIP: no schema {name}");
		return None;
	}
	let schema = build_schema(&tables, &enums, cfg.clone(), "blockHeight", &search_functions)
		.expect("schema")
		.schema;
	Some((schema, cfg))
}

/// Send `query` to `schema` over the pool, and read the answer and how many statements it ran (a
/// statement that answers a page of parents counts once). They are counted by the
/// request's own client: tests run at the same time, and the metric of the process is shared by
/// all of them.
pub async fn query_counting(
	pool: &Arc<Pool>,
	schema: &(Schema, Arc<Config>),
	query: &str,
) -> (serde_json::Value, usize) {
	let (answer, sent, _) = query_bounded(pool, schema, query, crate::db::MAX_STATEMENTS).await;
	(answer, sent)
}

/// [`query_counting`] for a request that may run `limit` statements, which it counts against the
/// bound as the request does (a statement for many parents by what it reads for each): the
/// answer, the statements that began (`RequestClient::round_trips`), and the statements charged.
pub async fn query_bounded(
	pool: &Arc<Pool>,
	schema: &(Schema, Arc<Config>),
	query: &str,
	limit: usize,
) -> (serde_json::Value, usize, usize) {
	use std::sync::atomic::{AtomicUsize, Ordering};

	use crate::{
		db::RequestClient,
		pipeline::apollo::{Prepared, prepare, with_client},
	};

	let Prepared { request, state, .. } =
		prepare(&schema.0, &schema.1, query, None, None).expect("a valid request");
	let charged = Arc::new(AtomicUsize::new(0));
	let client = Arc::new(RequestClient::new(pool).counting_on(charged.clone()).with_limit(limit));
	let mut response = schema.0.execute(with_client(request, client.clone())).await;
	response.errors.extend(state.take_field_errors());
	let answer = serde_json::to_value(&response).expect("a JSON answer");
	(answer, client.round_trips(), charged.load(Ordering::Relaxed))
}

/// A schema of the test database that a test creates and drops, for what the fixtures cannot
/// hold: tables that the service must survive (a name that collides, a column that is not a
/// GraphQL name) and whatever a test has to change under a running service.
pub struct Scratch {
	/// The schema's name: `omni_<tag>_<process id>`, so that tests running together do not meet.
	pub name: String,
	pub pool: Arc<Pool>,
	admin: tokio_postgres::Client,
}

impl Scratch {
	/// The schema `omni_<tag>_<process id>`, holding what `ddl` creates (`{s}` stands for the
	/// schema's name), and a pool of `connections` connections to the database. `None` when the
	/// database cannot be reached, so the test is skipped; with `CI` set it must be there.
	pub async fn create(tag: &str, ddl: &str, connections: usize) -> Option<Scratch> {
		let pool = Arc::new(crate::db::pool::database_pool(connections).await?);
		let name = format!("omni_{tag}_{}", std::process::id());
		let admin = crate::db::pool::test_admin().await;
		admin
			.batch_execute(&format!(
				"DROP SCHEMA IF EXISTS {name} CASCADE; CREATE SCHEMA {name}; {}",
				ddl.replace("{s}", &name)
			))
			.await
			.expect("the scratch schema is created");
		Some(Scratch { name, pool, admin })
	}

	/// Run more statements in the schema (`{s}` as in [`Self::create`]), as a role that may write.
	pub async fn execute(&self, sql: &str) {
		self.admin
			.batch_execute(&sql.replace("{s}", &self.name))
			.await
			.expect("the statements ran");
	}

	/// What the service reads of the schema, as it does on start.
	pub async fn introspect(&self) -> Introspection {
		introspect(&self.pool, &self.name).await.expect("introspection")
	}

	/// The schema as the service builds it, with `flags` as in [`database_schema`].
	pub async fn schema(&self, flags: &[&str]) -> (Schema, Arc<Config>) {
		database_schema(&self.pool, &self.name, flags).await.expect("a schema")
	}

	/// Send `query` to `schema` the way a client does, and read the answer.
	pub async fn query(&self, schema: &(Schema, Arc<Config>), query: &str) -> serde_json::Value {
		use crate::pipeline::apollo::{ApqCache, Ctx, run_http_query};
		let apq = ApqCache::default();
		let ctx =
			Ctx { schema: schema.0.clone(), cfg: &schema.1, pool: Some(&self.pool), apq: &apq };
		let reply =
			run_http_query(&ctx, &axum::http::Method::POST, serde_json::json!({ "query": query }))
				.await;
		serde_json::from_str(&reply.body).expect("a JSON answer")
	}

	/// Drop the schema, and what it holds.
	pub async fn remove(self) {
		self.admin
			.batch_execute(&format!("DROP SCHEMA {} CASCADE", self.name))
			.await
			.expect("the scratch schema is dropped");
	}
}

/// What the service logs while a test runs, for a test of what must be said: a warning that names
/// the object that was left out. Only what the test's own thread logs is caught, which is
/// everything on the current-thread runtime `#[tokio::test]` makes.
///
/// One subscriber for the whole test binary writes to a buffer of the thread that logs: a
/// subscriber set for one test would lose events to the tests that run beside it, which decide
/// whether a call site is enabled for all of them.
pub struct Logs;

thread_local! {
	static CAPTURED: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

struct ThreadBuffer;

impl std::io::Write for ThreadBuffer {
	fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
		CAPTURED.with(|captured| captured.borrow_mut().extend_from_slice(bytes));
		Ok(bytes.len())
	}

	fn flush(&mut self) -> std::io::Result<()> {
		Ok(())
	}
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for ThreadBuffer {
	type Writer = ThreadBuffer;

	fn make_writer(&'a self) -> ThreadBuffer {
		ThreadBuffer
	}
}

impl Logs {
	/// Start catching what this thread logs, from nothing.
	pub fn capture() -> Logs {
		static INSTALL: std::sync::Once = std::sync::Once::new();
		INSTALL.call_once(|| {
			let subscriber = tracing_subscriber::fmt()
				.with_writer(ThreadBuffer)
				.with_ansi(false)
				.with_max_level(tracing::Level::WARN)
				.finish();
			let _ = tracing::subscriber::set_global_default(subscriber);
		});
		CAPTURED.with(|captured| captured.borrow_mut().clear());
		Logs
	}

	/// Everything this thread logged since [`Self::capture`], one line per event.
	pub fn text(&self) -> String {
		CAPTURED.with(|captured| String::from_utf8_lossy(&captured.borrow()).into_owned())
	}
}
