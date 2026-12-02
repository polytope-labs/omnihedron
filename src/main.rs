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
mod yargs;

use std::sync::{
	Arc,
	atomic::{AtomicBool, AtomicUsize, Ordering},
};

use std::{fs::OpenOptions, path::Path, sync::Mutex};

use tokio::sync::RwLock;
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt, fmt::writer::BoxMakeWriter, prelude::*};

use config::{Cli, Command, Config, DbConfig};
use db::{create_pool, discover_schema};
use hot_reload::start_schema_listener;
use introspection::{introspect_enums, introspect_schema, introspect_search_functions};
use schema::build_schema;
use server::{AppState, SchemaState, SharedSchema, build_router};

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

	info!(version = env!("CARGO_PKG_VERSION"), "Starting omnihedron");

	// ── Database ──────────────────────────────────────────────────────────────
	// Match TS: use DB_HOST_READ for queries ONLY when subscriptions are disabled.
	// When subscriptions are enabled, all connections go to the primary (LISTEN/NOTIFY
	// only works on the primary).
	let db_cfg = DbConfig::from_env()?;
	let for_subscription = cfg.subscription;
	let pool = Arc::new(create_pool(&db_cfg, &cfg, for_subscription)?);
	if !for_subscription && db_cfg.host_read.is_some() {
		info!(
			host = %db_cfg.host_read.as_deref().unwrap_or(""),
			"Using read replica for queries"
		);
	}

	// ── Schema discovery ──────────────────────────────────────────────────────
	let schema_name = discover_schema(&pool, &cfg.name).await?;
	info!(schema = %schema_name, "Resolved PostgreSQL schema");
	// The project name and the PostgreSQL schema are two things when the name is found in
	// `public.subqueries`. Everything that follows, from resolvers to the reload channel, wants the
	// schema, as the TypeScript service's `dbSchema` does.
	cfg.name = schema_name.clone();
	let cfg = Arc::new(cfg);

	// ── Introspection ─────────────────────────────────────────────────────────
	let tables = introspect_schema(&pool, &schema_name).await?;
	let enums = introspect_enums(&pool, &schema_name).await?;
	let search_fns = introspect_search_functions(&pool, &schema_name).await?;

	// ── Detect historical mode ────────────────────────────────────────────────
	let historical_arg = resolvers::metadata::historical_arg_name(&pool, &schema_name).await;
	info!(historical_arg = %historical_arg, "Historical argument name");

	// ── Build GraphQL schema ──────────────────────────────────────────────────
	let gql_schema =
		build_schema(&tables, &enums, pool.clone(), cfg.clone(), &historical_arg, &search_fns)?;
	let shared_schema: SharedSchema = Arc::new(RwLock::new(gql_schema));
	info!(
		tables = tables.len(),
		enums = enums.len(),
		search_functions = search_fns.len(),
		"GraphQL schema built"
	);

	// ── Schema state (for health checks) ─────────────────────────────────────
	let schema_state = Arc::new(SchemaState::new(schema_name.clone(), tables.len()));

	// ── Hot reload ────────────────────────────────────────────────────────────
	start_schema_listener(pool.clone(), shared_schema.clone(), cfg.clone(), schema_state.clone())
		.await;

	// ── HTTP server ───────────────────────────────────────────────────────────
	let listener = listen(cfg.port, std::env::var("PORT").ok().as_deref()).await?;
	let actual_port = listener.local_addr()?.port();

	info!(port = actual_port, "Server listening");

	if cfg.playground {
		info!(url = %format!("http://localhost:{actual_port}/"), "GraphiQL playground available");
	}

	// ── Metrics ──────────────────────────────────────────────────────────────
	let metrics_handle = if cfg.metrics {
		let handle = metrics::init_recorder();
		metrics::start_runtime_sampler();
		// Seed pool max_size so the gauge is available before any requests arrive
		let pool_status = pool.status();
		metrics::set_db_pool_metrics(
			pool_status.size as f64,
			pool_status.available as f64,
			pool_status.max_size as f64,
		);
		info!("Prometheus metrics enabled at /metrics");
		Some(handle)
	} else {
		None
	};

	// ── Shutdown state ───────────────────────────────────────────────────────
	let shutting_down = Arc::new(AtomicBool::new(false));
	let in_flight = Arc::new(AtomicUsize::new(0));
	let shutdown_timeout = cfg.shutdown_timeout;

	let app = build_router(AppState {
		schema: shared_schema,
		cfg,
		pool: pool.clone(),
		metrics_handle,
		schema_state,
		shutting_down: shutting_down.clone(),
		in_flight: in_flight.clone(),
		apq: Default::default(),
	});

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

			// Drain in-flight requests
			let current = in_flight.load(Ordering::Relaxed);
			if current > 0 {
				info!(
					in_flight = current,
					timeout_secs = shutdown_timeout,
					"Waiting for in-flight requests to complete"
				);

				let deadline =
					tokio::time::Instant::now() + std::time::Duration::from_secs(shutdown_timeout);

				loop {
					let remaining = in_flight.load(Ordering::Relaxed);
					if remaining == 0 {
						info!("All in-flight requests completed");
						break;
					}
					if tokio::time::Instant::now() >= deadline {
						tracing::warn!(
							remaining,
							"Shutdown timeout reached, {remaining} requests forcefully terminated"
						);
						break;
					}
					tokio::time::sleep(std::time::Duration::from_millis(100)).await;
				}
			}
		}
	};

	axum::serve(listener, app).with_graceful_shutdown(shutdown_signal).await?;

	info!("Server shut down");
	Ok(())
}

/// The port to serve on, chosen as the TypeScript service does: the `PORT` variable, then
/// `--port`, then the first free port from 3000 to 3010. A value `parseInt` cannot read is
/// passed over; port 0 is an error, never "any port".
async fn listen(flag: Option<u16>, env: Option<&str>) -> anyhow::Result<tokio::net::TcpListener> {
	const DEFAULT_PORT: u16 = 3000;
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

/// The port asked for: `PORT` if `parseInt` can read it, else `--port`, else none.
fn requested_port(flag: Option<u16>, env: Option<&str>) -> anyhow::Result<Option<u16>> {
	match env.and_then(yargs::parse_int).or(flag.map(i64::from)) {
		Some(port @ 1..=65535) => Ok(Some(port as u16)),
		Some(port) => anyhow::bail!("Invalid port {port}"),
		None => Ok(None),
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

#[cfg(test)]
mod tests {
	use super::requested_port;

	#[test]
	fn the_port_variable_beats_the_flag() {
		assert_eq!(requested_port(Some(5000), Some("4000")).unwrap(), Some(4000));
		assert_eq!(requested_port(Some(5000), None).unwrap(), Some(5000));
		assert_eq!(requested_port(None, None).unwrap(), None);
	}

	#[test]
	fn a_variable_parse_int_cannot_read_is_passed_over() {
		for env in ["", "abc", "  "] {
			assert_eq!(requested_port(Some(5000), Some(env)).unwrap(), Some(5000), "{env:?}");
		}
		assert_eq!(requested_port(None, Some("4000abc")).unwrap(), Some(4000));
		assert_eq!(requested_port(None, Some(" 4000")).unwrap(), Some(4000));
	}

	#[test]
	fn port_zero_and_out_of_range_are_errors() {
		for env in ["0", "-1", "65536", "99999"] {
			assert!(requested_port(None, Some(env)).is_err(), "{env}");
		}
	}
}
