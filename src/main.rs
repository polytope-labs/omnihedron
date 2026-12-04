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

mod accept;
mod config;
mod db;
mod healthcheck;
mod hot_reload;
mod introspection;
mod logging;
mod metrics;
mod pipeline;
mod resolvers;
mod schema;
mod server;
mod sql;
mod validation;
mod websocket;
mod yargs;

use std::sync::{
	Arc,
	atomic::{AtomicBool, AtomicUsize, Ordering},
};

use std::{fs::OpenOptions, path::Path, sync::Mutex};

use tokio::sync::RwLock;
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt, fmt::writer::BoxMakeWriter, prelude::*};

use config::{Cli, Command, Config, DEFAULT_PORT, DbConfig, requested_port};
use db::{create_pool, discover_schema};
use hot_reload::{Reloader, SchemaState, Timing, listen_for_changes, load_schema};
use server::{AppState, SharedSchema, build_metrics_router, build_router};
use websocket::Sockets;

/// Stack of each runtime worker thread. The default 2 MiB leaves little room for the recursion of
/// a deeply nested but legal query; the limits in [`validation::guard`] are what keep a hostile
/// one from using any of it.
const WORKER_STACK: usize = 8 * 1024 * 1024;

fn main() -> anyhow::Result<()> {
	match Cli::parse() {
		Cli::Command(Command::Healthcheck(args)) => std::process::exit(healthcheck::run(&args)),
		Cli::Serve(cfg) => tokio::runtime::Builder::new_multi_thread()
			.enable_all()
			.thread_stack_size(WORKER_STACK)
			.build()?
			.block_on(serve(*cfg)),
	}
}

async fn serve(mut cfg: Config) -> anyhow::Result<()> {
	setup_logging(&cfg)?;
	logging::log_panics();

	info!(version = env!("CARGO_PKG_VERSION"), "Starting omnihedron");
	// The command line is read as yargs reads it: a flag nobody defined is ignored, so a misspelt
	// one (`--unsfae`) takes no effect, and would say nothing.
	let args: Vec<String> = std::env::args().collect();
	for flag in yargs::ignored_flags(&Cli::command(), &args) {
		tracing::warn!(
			flag = ?flag,
			"Unknown command-line flag, ignored (the TypeScript service ignores it too): a misspelt \
			 flag takes no effect"
		);
	}

	// ── Database ──────────────────────────────────────────────────────────────
	// Match TS: use DB_HOST_READ for queries ONLY when subscriptions are disabled.
	// When subscriptions are enabled, all connections go to the primary (LISTEN/NOTIFY
	// only works on the primary).
	let db_cfg = DbConfig::from_env()?;
	let for_subscription = cfg.subscription;
	let pool = Arc::new(create_pool(&db_cfg, &cfg, for_subscription)?);
	// The schema is read on the primary, never on a replica: the notification that it changed is
	// sent there, and a replica that has not replayed the change yet would answer with the old one.
	let schema_pool = if !for_subscription && db_cfg.host_read.is_some() {
		info!(
			host = %db_cfg.host_read.as_deref().unwrap_or(""),
			"Using read replica for queries"
		);
		Arc::new(create_pool(&db_cfg, &cfg, true)?)
	} else {
		pool.clone()
	};

	// What the pools set in each session must have taken effect: see `verify_session`.
	db::pool::verify_session(&pool, &cfg).await?;
	if !Arc::ptr_eq(&pool, &schema_pool) {
		db::pool::verify_session(&schema_pool, &cfg).await?;
	}

	// ── Schema discovery ──────────────────────────────────────────────────────
	let schema_name = discover_schema(&schema_pool, &cfg.name).await?;
	info!(schema = %schema_name, "Resolved PostgreSQL schema");
	// The project name and the PostgreSQL schema are two things when the name is found in
	// `public.subqueries`. Everything that follows, from resolvers to the reload channel, wants the
	// schema, as the TypeScript service's `dbSchema` does.
	cfg.name = schema_name.clone();
	let cfg = Arc::new(cfg);
	log_limits(&cfg);

	// ── Metrics ──────────────────────────────────────────────────────────────
	// Before anything sets a gauge: a value set before the recorder is installed is lost, and the
	// schema's state sets its own as soon as it exists.
	let metrics_handle = if cfg.metrics {
		let handle = metrics::init_recorder();
		metrics::start_runtime_sampler(handle.clone());
		// Seed pool max_size so the gauge is available before any requests arrive
		let pool_status = pool.status();
		metrics::set_db_pool_metrics(
			pool_status.size as f64,
			pool_status.available as f64,
			pool_status.max_size as f64,
		);
		match cfg.metrics_address {
			Some(address) =>
				info!(%address, "Prometheus metrics enabled at /metrics of the address"),
			None => info!("Prometheus metrics enabled at /metrics"),
		}
		Some(handle)
	} else {
		None
	};

	// ── Hot reload ────────────────────────────────────────────────────────────
	// Listening starts before the schema is read: a change made while that is going on is
	// announced to a connection that is already there, and rebuilds the schema right after.
	let listening = listen_for_changes(&cfg, &db_cfg).await;

	// ── Introspection, history mode, and the GraphQL schema ──────────────────────
	let loaded = load_schema(&schema_pool, &cfg).await?;
	info!(
		tables = loaded.tables,
		enums = loaded.enums,
		search_functions = loaded.search_functions,
		"GraphQL schema built"
	);
	let shared_schema: SharedSchema = Arc::new(RwLock::new(loaded.schema));

	// ── Schema state (for health checks) ─────────────────────────────────────
	let schema_state = SchemaState::new(schema_name.clone(), loaded.listed);
	let schema_state = Arc::new(if Arc::ptr_eq(&pool, &schema_pool) {
		schema_state
	} else {
		schema_state.with_replica()
	});

	if let Some(listening) = listening {
		Reloader {
			pool: pool.clone(),
			schema_pool,
			schema: shared_schema.clone(),
			cfg: cfg.clone(),
			db: db_cfg,
			state: schema_state.clone(),
			timing: Timing::default(),
			built_from: loaded.built_from.into(),
		}
		.start(listening);
	}

	// ── HTTP server ───────────────────────────────────────────────────────────
	let listener = listen(cfg.port, std::env::var("PORT").ok().as_deref()).await?;
	let actual_port = listener.local_addr()?.port();

	info!(port = actual_port, "Server listening");

	if cfg.playground {
		info!(url = %format!("http://localhost:{actual_port}/"), "GraphiQL playground available");
	}

	// ── Shutdown state ───────────────────────────────────────────────────────
	let shutting_down = Arc::new(AtomicBool::new(false));
	let in_flight = Arc::new(AtomicUsize::new(0));
	let shutdown_timeout = cfg.shutdown_timeout;

	let sockets = Arc::new(Sockets::new(&cfg));
	let state = AppState {
		schema: shared_schema,
		cfg: cfg.clone(),
		pool: pool.clone(),
		metrics_handle,
		schema_state,
		shutting_down: shutting_down.clone(),
		in_flight: in_flight.clone(),
		apq: Default::default(),
		database_check: Default::default(),
		sockets: sockets.clone(),
	};
	// `/metrics` on an address of its own, bound before anything is served so that an address that
	// cannot be used is an error at start, not a service without the metrics it was asked for.
	let metrics_server = match cfg.metrics_address.filter(|_| cfg.metrics) {
		Some(address) => {
			let listener = tokio::net::TcpListener::bind(address)
				.await
				.map_err(|e| anyhow::anyhow!("Cannot serve /metrics on {address}: {e}"))?;
			Some((listener, build_metrics_router(state.clone())))
		},
		None => {
			if cfg.metrics_address.is_some() {
				tracing::warn!("--metrics-address is ignored: --metrics is off");
			}
			None
		},
	};
	let app = build_router(state);

	let shutdown_signal = {
		let shutting_down = shutting_down.clone();
		let in_flight = in_flight.clone();
		async move {
			// Wait for SIGINT or SIGTERM
			let signal_name = {
				let ctrl_c = tokio::signal::ctrl_c();
				let mut sigterm =
					tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
						.expect("failed to register SIGTERM handler");
				tokio::select! {
					_ = ctrl_c => "SIGINT",
					_ = sigterm.recv() => "SIGTERM",
				}
			};

			info!("Received {signal_name}, starting graceful shutdown");

			// Mark as shutting down — health endpoint will return 503
			shutting_down.store(true, Ordering::SeqCst);
			// WebSockets are closed with a frame that says why, and a client that has not read it
			// by the deadline is cut off with the rest.
			sockets.close();

			// Drain in-flight requests and open sockets
			let busy = || in_flight.load(Ordering::Relaxed) + sockets.open();
			let current = busy();
			if current > 0 {
				info!(
					in_flight = in_flight.load(Ordering::Relaxed),
					sockets = sockets.open(),
					timeout_secs = shutdown_timeout,
					"Waiting for in-flight requests and open sockets to end"
				);

				let deadline =
					tokio::time::Instant::now() + std::time::Duration::from_secs(shutdown_timeout);

				loop {
					let remaining = busy();
					if remaining == 0 {
						info!("All in-flight requests and sockets ended");
						break;
					}
					if tokio::time::Instant::now() >= deadline {
						tracing::warn!(
							remaining,
							"Shutdown timeout reached, {remaining} requests and sockets forcefully terminated"
						);
						break;
					}
					tokio::time::sleep(std::time::Duration::from_millis(100)).await;
				}
			}
		}
	};

	// The metrics are served until the server is done, so that they can be read while it drains.
	let done = tokio_util::sync::CancellationToken::new();
	let serve_graphql = async {
		accept::serve(listener, app, shutdown_signal, accept::Timeouts::DEFAULT).await;
		done.cancel();
	};
	let serve_metrics = async {
		if let Some((listener, router)) = metrics_server {
			accept::serve(listener, router, done.cancelled(), accept::Timeouts::DEFAULT).await;
		}
	};
	tokio::join!(serve_graphql, serve_metrics);

	info!("Server shut down");
	Ok(())
}

/// One line that says which limits are in effect, so that an operator sees what a flag did, or did
/// not do: unsafe mode, the page size, the time a statement and a request have, the limits of a
/// query that are set, and what is bounded without a flag.
fn log_limits(cfg: &Config) {
	let limit = |value: Option<usize>| value.map_or_else(|| "off".to_string(), |v| v.to_string());
	info!(
		unsafe_mode = cfg.unsafe_mode,
		query_limit = cfg.query_limit,
		query_timeout_ms = cfg.query_timeout,
		request_deadline_ms = cfg.request_deadline().as_millis() as u64,
		query_depth_limit = %limit(cfg.query_depth_limit),
		query_complexity = %limit(cfg.query_complexity),
		query_alias_limit = %limit(cfg.query_alias_limit),
		query_batch_limit = cfg.batch_limit(),
		max_connection = cfg.max_connection,
		max_in_flight = cfg.max_in_flight(),
		subscription = cfg.subscription,
		"Limits in effect"
	);
}

/// The port to serve on, chosen as the TypeScript service does: the `PORT` variable, then
/// `--port`, then the first free port from 3000 to 3010. A value `parseInt` cannot read is
/// passed over; port 0 is an error, never "any port".
async fn listen(flag: Option<u16>, env: Option<&str>) -> anyhow::Result<tokio::net::TcpListener> {
	match requested_port(flag, env)? {
		Some(port) => Ok(bind(port).await?),
		None => {
			for port in DEFAULT_PORT..=DEFAULT_PORT + 10 {
				match bind(port).await {
					Ok(listener) => return Ok(listener),
					Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => continue,
					Err(e) => return Err(e.into()),
				}
			}
			anyhow::bail!(
				"Unable to find available port (tried ports in range ({DEFAULT_PORT}..{})). Try setting a free port manually by setting the PORT environment variable or by setting the --port flag",
				DEFAULT_PORT + 10
			)
		},
	}
}

/// Listen on every interface, IPv6 and IPv4 together where the host has IPv6, as Node does.
async fn bind(port: u16) -> std::io::Result<tokio::net::TcpListener> {
	match tokio::net::TcpListener::bind(("::", port)).await {
		Err(e) if e.kind() != std::io::ErrorKind::AddrInUse =>
			tokio::net::TcpListener::bind(("0.0.0.0", port)).await,
		result => result,
	}
}

fn setup_logging(cfg: &Config) -> anyhow::Result<()> {
	let level = match cfg.log_level.as_str() {
		"fatal" | "error" => "error",
		"warn" => "warn",
		"info" => "info",
		"debug" => "debug",
		"trace" => "trace",
		"silent" => "off",
		_ => "info",
	};

	// RUST_LOG takes precedence; fallback: omnihedron + tower_http at configured level
	let filter = EnvFilter::try_from_default_env()
		.unwrap_or_else(|_| EnvFilter::new(format!("omnihedron={level},tower_http={level}")));

	// `--log-path` replaces stdout with a file.
	let writer = match &cfg.log_path {
		None => BoxMakeWriter::new(std::io::stdout),
		Some(path) if cfg.log_rotate =>
			BoxMakeWriter::new(Mutex::new(logging::RotatingFile::open(Path::new(path))?)),
		Some(path) =>
			BoxMakeWriter::new(Mutex::new(OpenOptions::new().create(true).append(true).open(path)?)),
	};
	let colors = cfg.log_path.is_none();

	if cfg.output_fmt == "json" {
		tracing_subscriber::registry()
			.with(filter)
			.with(
				fmt::layer()
					.json()
					.with_writer(writer)
					.with_file(false)
					.with_line_number(false)
					.with_target(false),
			)
			.init();
	} else {
		tracing_subscriber::registry()
			.with(filter)
			.with(
				fmt::layer()
					.compact()
					.with_writer(writer)
					.with_ansi(colors)
					.with_file(false)
					.with_line_number(false)
					.with_target(false),
			)
			.init();
	}
	Ok(())
}
