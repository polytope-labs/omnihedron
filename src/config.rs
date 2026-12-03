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

use clap::{Args, CommandFactory, FromArgMatches, Parser, Subcommand, builder::BoolishValueParser};

use crate::yargs::{self, positive, whole};

/// Omnihedron — high-performance GraphQL query service for SubQuery indexers
#[derive(Parser, Debug, Clone)]
#[command(
	name = "omnihedron",
	version,
	about = "High-performance GraphQL query service for SubQuery indexers"
)]
pub struct Config {
	// ── Project ────────────────────────────────────────────────────────────────
	/// PostgreSQL schema name (project name)
	#[arg(short = 'n', long, env = "OMNIHEDRON_NAME")]
	pub name: String,

	// ── Server ─────────────────────────────────────────────────────────────────
	/// Port to listen on
	#[arg(short = 'p', long, env = "OMNIHEDRON_PORT", value_parser = whole::<u16>)]
	pub port: Option<u16>,

	/// Enable GraphiQL playground
	#[arg(long, env = "OMNIHEDRON_PLAYGROUND", default_value_t = false, num_args = 0..=1, default_missing_value = "true", value_parser = BoolishValueParser::new())]
	pub playground: bool,

	/// Enable GraphQL subscriptions
	#[arg(long, env = "OMNIHEDRON_SUBSCRIPTION", default_value_t = false, num_args = 0..=1, default_missing_value = "true", value_parser = BoolishValueParser::new())]
	pub subscription: bool,

	// ── Query limits ───────────────────────────────────────────────────────────
	/// Max records returned per entity query (default: 100)
	#[arg(long, env = "OMNIHEDRON_QUERY_LIMIT", default_value_t = 100, value_parser = whole::<usize>)]
	pub query_limit: usize,

	/// Max queries allowed in a single batch request
	#[arg(long, env = "OMNIHEDRON_QUERY_BATCH_LIMIT", value_parser = whole::<usize>)]
	pub query_batch_limit: Option<usize>,

	/// Max query nesting depth
	#[arg(long, env = "OMNIHEDRON_QUERY_DEPTH_LIMIT", value_parser = whole::<usize>)]
	pub query_depth_limit: Option<usize>,

	/// Max field aliases per query
	#[arg(long, env = "OMNIHEDRON_QUERY_ALIAS_LIMIT", value_parser = whole::<usize>)]
	pub query_alias_limit: Option<usize>,

	/// Max query complexity score
	#[arg(long, env = "OMNIHEDRON_QUERY_COMPLEXITY", value_parser = whole::<usize>)]
	pub query_complexity: Option<usize>,

	/// Query execution timeout in milliseconds, at least 1 (default: 10000)
	#[arg(long, env = "OMNIHEDRON_QUERY_TIMEOUT", default_value_t = 10_000, value_parser = positive::<u64>)]
	pub query_timeout: u64,

	/// Remove the default page size. An explicit `first`/`last` is still capped at
	/// --query-limit, and the depth, alias, complexity and batch limits still apply
	#[arg(long = "unsafe", visible_alias = "unsafe-mode", env = "OMNIHEDRON_UNSAFE", default_value_t = false, num_args = 0..=1, default_missing_value = "true", value_parser = BoolishValueParser::new())]
	pub unsafe_mode: bool,

	// ── Features ───────────────────────────────────────────────────────────────
	/// Enable the aggregate functions (sum, min, max, ...). The `aggregates` and
	/// `groupedAggregates` fields stay either way (default: true)
	#[arg(long, env = "OMNIHEDRON_AGGREGATE", default_value_t = true, num_args = 0..=1, default_missing_value = "true", value_parser = BoolishValueParser::new())]
	pub aggregate: bool,

	/// Enable dictionary optimisation for distinct queries
	#[arg(long, env = "OMNIHEDRON_DICTIONARY_OPTIMISATION", default_value_t = false, num_args = 0..=1, default_missing_value = "true", value_parser = BoolishValueParser::new())]
	pub dictionary_optimisation: bool,

	/// Disable historical block-range filtering (_block_range @> N).
	/// Use this when all tables are append-only and never updated, which
	/// avoids a redundant per-row range check on every query.
	#[arg(long, env = "OMNIHEDRON_NO_HISTORICAL", default_value_t = false, num_args = 0..=1, default_missing_value = "true", value_parser = BoolishValueParser::new())]
	pub no_historical: bool,

	/// Log every GraphQL query and the SQL statements it runs
	#[arg(long, env = "OMNIHEDRON_QUERY_EXPLAIN", default_value_t = false, num_args = 0..=1, default_missing_value = "true", value_parser = BoolishValueParser::new())]
	pub query_explain: bool,

	/// URL of the indexer service for metadata fallback
	#[arg(long, env = "OMNIHEDRON_INDEXER")]
	pub indexer: Option<String>,

	// ── Observability ─────────────────────────────────────────────────────────
	/// Enable Prometheus metrics endpoint at /metrics
	#[arg(long, env = "OMNIHEDRON_METRICS", default_value_t = true, num_args = 0..=1, default_missing_value = "true", value_parser = BoolishValueParser::new())]
	pub metrics: bool,

	/// Serve /metrics on this address (for example 127.0.0.1:9090), and nothing else there,
	/// instead of on the public port. Without it /metrics is on the public port, as it always
	/// was. /health stays on the public port, where load balancers and the container's health
	/// check ask for it
	#[arg(long, env = "OMNIHEDRON_METRICS_ADDRESS")]
	pub metrics_address: Option<std::net::SocketAddr>,

	/// Graceful shutdown timeout in seconds (default: 30)
	#[arg(long, env = "OMNIHEDRON_SHUTDOWN_TIMEOUT", default_value_t = 30, value_parser = whole::<u64>)]
	pub shutdown_timeout: u64,

	// ── Schema reload ──────────────────────────────────────────────────────────
	/// Disable hot schema reload via PostgreSQL LISTEN/NOTIFY
	#[arg(long, env = "OMNIHEDRON_DISABLE_HOT_SCHEMA", default_value_t = false, num_args = 0..=1, default_missing_value = "true", value_parser = BoolishValueParser::new())]
	pub disable_hot_schema: bool,

	/// Schema listener keep-alive interval in milliseconds (default: 180000)
	#[arg(long, env = "OMNIHEDRON_SL_KEEP_ALIVE_INTERVAL", default_value_t = 180_000, value_parser = whole::<u64>)]
	pub sl_keep_alive_interval: u64,

	// ── Database ───────────────────────────────────────────────────────────────
	/// PostgreSQL max connection pool size, at least 1 (default: 10)
	#[arg(long, env = "OMNIHEDRON_MAX_CONNECTION", default_value_t = 10, value_parser = positive::<usize>)]
	pub max_connection: usize,

	/// Path to PostgreSQL CA certificate
	#[arg(long, env = "OMNIHEDRON_PG_CA")]
	pub pg_ca: Option<String>,

	/// Path to PostgreSQL client key
	#[arg(long, env = "OMNIHEDRON_PG_KEY")]
	pub pg_key: Option<String>,

	/// Path to PostgreSQL client certificate
	#[arg(long, env = "OMNIHEDRON_PG_CERT")]
	pub pg_cert: Option<String>,

	// ── Logging ────────────────────────────────────────────────────────────────
	/// Log level: fatal|error|warn|info|debug|trace (default: info)
	#[arg(long, env = "OMNIHEDRON_LOG_LEVEL", default_value = "info", value_parser = ["fatal", "error", "warn", "info", "debug", "trace", "silent"])]
	pub log_level: String,

	/// Output format: json|colored (default: colored)
	#[arg(long, env = "OMNIHEDRON_OUTPUT_FMT", default_value = "colored", value_parser = ["json", "colored"])]
	pub output_fmt: String,

	/// Path to log file
	#[arg(long, env = "OMNIHEDRON_LOG_PATH")]
	pub log_path: Option<String>,

	/// Enable log file rotation
	#[arg(long, env = "OMNIHEDRON_LOG_ROTATE", default_value_t = false, num_args = 0..=1, default_missing_value = "true", value_parser = BoolishValueParser::new())]
	pub log_rotate: bool,

	/// `NODE_ENV=production`, which the TypeScript service answers by turning introspection off.
	/// Read from the environment after parsing, never from the command line.
	#[arg(skip)]
	pub production: bool,
}

/// Arguments for `omnihedron healthcheck`.
#[derive(Args, Debug, Clone)]
pub struct HealthcheckArgs {
	/// Full URL to probe. Overrides --port. Defaults to http://127.0.0.1:<port>/health
	#[arg(long, env = "OMNIHEDRON_HEALTHCHECK_URL")]
	pub url: Option<String>,

	/// The server's --port (used when --url is not set). The port is chosen as the server
	/// chooses it: PORT, --port, SUBQL_QUERY_PORT, OMNIHEDRON_PORT, else 3000
	#[arg(short = 'p', long)]
	pub port: Option<u16>,

	/// Request timeout in seconds
	#[arg(
		long,
		env = "OMNIHEDRON_HEALTHCHECK_TIMEOUT",
		default_value_t = 3,
		value_parser = clap::value_parser!(u64).range(1..)
	)]
	pub timeout: u64,
}

impl HealthcheckArgs {
	/// The URL to probe: `--url` if given, else `/health` on the port a server started with this
	/// `--port` in this environment listens on. The probe runs in the server's container, so it
	/// must read the port from the same variables or it reports a healthy server as down.
	pub fn target_url(&self, env: &dyn Fn(&str) -> Option<String>) -> String {
		self.url.clone().unwrap_or_else(|| {
			let flag = self.port.or_else(|| {
				["SUBQL_QUERY_PORT", "OMNIHEDRON_PORT"]
					.iter()
					.find_map(|name| whole(&env(name)?).ok())
			});
			let port = requested_port(flag, env("PORT").as_deref())
				.ok()
				.flatten()
				.unwrap_or(DEFAULT_PORT);
			format!("http://127.0.0.1:{port}/health")
		})
	}
}

/// The port the server tries first when none is asked for.
pub const DEFAULT_PORT: u16 = 3000;

/// The port asked for: `PORT` if `parseInt` can read it, else `--port`, else none.
pub fn requested_port(flag: Option<u16>, env: Option<&str>) -> anyhow::Result<Option<u16>> {
	match env.and_then(yargs::parse_int).or(flag.map(i64::from)) {
		Some(port @ 1..=65535) => Ok(Some(port as u16)),
		Some(port) => anyhow::bail!("Invalid port {port}"),
		None => Ok(None),
	}
}

// NOTE: clap's `Subcommand` derive lifts the enum's doc comment onto the parent
// command as its `about`, so this enum deliberately has no doc comment.
#[derive(Subcommand, Debug, Clone)]
pub enum Command {
	/// Probe a running omnihedron's /health endpoint; exits 0 on a 2xx response, 1 otherwise
	Healthcheck(HealthcheckArgs),
}

/// Parsed command line: either run the server (default, no subcommand) or a subcommand.
#[derive(Debug)]
pub enum Cli {
	Serve(Box<Config>),
	Command(Command),
}

impl Cli {
	/// The full clap command tree: the server args plus every subcommand.
	pub fn command() -> clap::Command {
		Command::augment_subcommands(Config::command())
			.subcommand_negates_reqs(true)
			.args_conflicts_with_subcommands(true)
			.disable_help_subcommand(true)
	}

	/// Parse a command line the way the TypeScript service's yargs does, see [`crate::yargs`].
	/// `env` supplies the `SUBQL_QUERY_*` variables.
	pub fn try_parse_with_env<I, T>(
		itr: I,
		env: &dyn Fn(&str) -> Option<String>,
	) -> Result<Self, clap::Error>
	where
		I: IntoIterator<Item = T>,
		T: Into<std::ffi::OsString> + Clone,
	{
		let mut cmd = Self::command();
		let args: Vec<String> =
			itr.into_iter().map(|a| a.into().to_string_lossy().into_owned()).collect();
		let mut matches = cmd.try_get_matches_from_mut(yargs::normalize(&cmd, &args, env))?;
		let parsed = if matches.subcommand().is_some() {
			Command::from_arg_matches_mut(&mut matches).map(Cli::Command)
		} else {
			Config::from_arg_matches_mut(&mut matches).map(|cfg| Cli::Serve(Box::new(cfg)))
		};
		parsed.map_err(|e| e.format(&mut cmd))
	}

	/// [`Self::try_parse_with_env`] with no environment, for tests.
	#[cfg(test)]
	pub fn try_parse_from<I, T>(itr: I) -> Result<Self, clap::Error>
	where
		I: IntoIterator<Item = T>,
		T: Into<std::ffi::OsString> + Clone,
	{
		Self::try_parse_with_env(itr, &|_| None)
	}

	pub fn parse() -> Self {
		let env = |name: &str| std::env::var(name).ok();
		match Self::try_parse_with_env(std::env::args_os(), &env) {
			Ok(Cli::Serve(mut cfg)) => {
				cfg.apply_environment(&env);
				Cli::Serve(cfg)
			},
			Ok(other) => other,
			Err(e) => e.exit(),
		}
	}
}

/// Most operations in one batch request when `--query-batch-limit` does not say. The batching link
/// of Apollo Client sends at most ten at a time; each operation of a batch is a request of its
/// own for everything that bounds one, and a batch is one request to a proxy that rate-limits.
pub const DEFAULT_QUERY_BATCH_LIMIT: usize = 50;

/// Requests that may be in flight for each connection of the pool. A request waits for a connection
/// and then holds it for the statements it runs, a few milliseconds each for what the client
/// applications send, so 50 requests behind each connection wait a few seconds at the most: a
/// queue that is worth waiting in. Past that a request would wait, and every one behind it, for
/// longer than the deadline of the request, only to be cancelled.
pub const REQUESTS_PER_CONNECTION: usize = 50;

/// A request has this many times `--query-timeout` to finish. The timeout bounds each statement;
/// an operation runs several, one after the other, and nothing else bounds their sum.
pub const REQUEST_DEADLINE_FACTOR: u64 = 3;

impl Config {
	/// Most operations a batch request may hold: `--query-batch-limit`, or the default when it is
	/// not given or is 0. The TypeScript service reads 0 as no limit; a batch of any size is
	/// something no deployment should have.
	pub fn batch_limit(&self) -> usize {
		self.query_batch_limit
			.filter(|limit| *limit > 0)
			.unwrap_or(DEFAULT_QUERY_BATCH_LIMIT)
	}

	/// Most GraphQL requests that may be in flight at once: [`REQUESTS_PER_CONNECTION`] for each
	/// connection of the pool. The next one is answered with 503.
	pub fn max_in_flight(&self) -> usize {
		self.max_connection.saturating_mul(REQUESTS_PER_CONNECTION)
	}

	/// Whether `/metrics` is served on the public port: it is on, and is not asked to be elsewhere.
	pub fn metrics_on_public_port(&self) -> bool {
		self.metrics && self.metrics_address.is_none()
	}

	/// Most WebSockets that may be open at once: as many as there may be requests in flight. A
	/// socket that waits for events holds no connection of the pool, so these are counted beside
	/// the requests and not among them. The next upgrade is answered with 503.
	pub fn max_sockets(&self) -> usize {
		self.max_in_flight()
	}

	/// How long a request may take altogether, whatever it is waiting for.
	pub fn request_deadline(&self) -> std::time::Duration {
		std::time::Duration::from_millis(self.query_timeout.saturating_mul(REQUEST_DEADLINE_FACTOR))
	}

	/// The plain environment variables the TypeScript service reads through its `Config` class
	/// (`process.env[KEY.toUpperCase()] ?? flag`): `NAME` replaces the project name, `PLAYGROUND`
	/// turns the playground on, and `NODE_ENV` set to `production` turns introspection off.
	///
	/// The TypeScript service takes any non-empty `PLAYGROUND` as "on", `false` included. That is
	/// not copied: an empty value or a word for "no" leaves the playground off.
	pub fn apply_environment(&mut self, env: &dyn Fn(&str) -> Option<String>) {
		if let Some(name) = env("NAME") {
			self.name = name;
		}
		if let Some(playground) = env("PLAYGROUND") {
			self.playground = !matches!(
				playground.to_ascii_lowercase().as_str(),
				"" | "false" | "0" | "no" | "off"
			);
		}
		self.production = env("NODE_ENV").as_deref() == Some("production");
	}
}

/// Database connection settings — read from environment variables.
#[derive(Debug, Clone)]
pub struct DbConfig {
	pub host: String,
	/// Optional read-replica host (not used for subscription connections)
	pub host_read: Option<String>,
	pub port: u16,
	pub user: String,
	pub password: String,
	pub database: String,
}

impl DbConfig {
	/// The connection settings, with the fallbacks node-postgres applies when the TypeScript
	/// service passes `undefined`: `DB_*`, then libpq's `PG*`, then the defaults.
	pub fn from_env() -> anyhow::Result<Self> {
		Self::from_lookup(&|name| std::env::var(name).ok())
	}

	fn from_lookup(env: &dyn Fn(&str) -> Option<String>) -> anyhow::Result<Self> {
		let get = |db: &str, pg: &str| env(db).or_else(|| env(pg));
		let user = get("DB_USER", "PGUSER")
			.or_else(|| env("USER"))
			.unwrap_or_else(|| "postgres".into());
		Ok(Self {
			host: get("DB_HOST", "PGHOST").unwrap_or_else(|| "localhost".into()),
			host_read: env("DB_HOST_READ"),
			port: get("DB_PORT", "PGPORT").unwrap_or_else(|| "5432".into()).parse()?,
			password: get("DB_PASS", "PGPASSWORD").unwrap_or_default(),
			database: get("DB_DATABASE", "PGDATABASE").unwrap_or_else(|| user.clone()),
			user,
		})
	}
}

#[cfg(test)]
mod tests {
	use clap::error::ErrorKind;

	use super::*;

	#[test]
	fn cli_definition_is_valid() {
		Cli::command().debug_assert();
	}

	#[test]
	fn no_subcommand_serves() {
		let cli = Cli::try_parse_from(["omnihedron", "--name", "app", "--port", "3000"]).unwrap();
		match cli {
			Cli::Serve(cfg) => {
				assert_eq!(cfg.name, "app");
				assert_eq!(cfg.port, Some(3000));
			},
			other => panic!("expected serve, got {other:?}"),
		}
	}

	#[test]
	fn healthcheck_does_not_need_a_name() {
		let cli = Cli::try_parse_from(["omnihedron", "healthcheck"]).unwrap();
		assert!(matches!(cli, Cli::Command(Command::Healthcheck(_))));
	}

	#[test]
	fn healthcheck_url_overrides_port() {
		let cli = Cli::try_parse_from([
			"omnihedron",
			"healthcheck",
			"--url",
			"http://10.0.0.1:9/health",
			"--port",
			"4000",
		])
		.unwrap();
		match cli {
			Cli::Command(Command::Healthcheck(args)) => {
				assert_eq!(args.target_url(&|_| None), "http://10.0.0.1:9/health");
			},
			other => panic!("expected healthcheck, got {other:?}"),
		}
	}

	/// The URL `omnihedron healthcheck <args>` probes in an environment holding `vars`.
	fn probed(args: &[&str], vars: &'static [(&'static str, &'static str)]) -> String {
		let line = ["omnihedron", "healthcheck"].iter().chain(args).copied();
		match Cli::try_parse_from(line).unwrap() {
			Cli::Command(Command::Healthcheck(args)) =>
				args.target_url(&|k| vars.iter().find(|(n, _)| *n == k).map(|(_, v)| v.to_string())),
			other => panic!("expected healthcheck, got {other:?}"),
		}
	}

	#[test]
	fn healthcheck_port_builds_url() {
		assert_eq!(probed(&["--port", "4000"], &[]), "http://127.0.0.1:4000/health");
		assert_eq!(probed(&[], &[]), "http://127.0.0.1:3000/health");
	}

	/// The probe finds a server whose port was set the TypeScript way, in the server's order.
	#[test]
	fn healthcheck_reads_the_port_as_the_server_does() {
		let port = |args: &[&str], vars| {
			probed(args, vars)
				.trim_start_matches("http://127.0.0.1:")
				.trim_end_matches("/health")
				.to_string()
		};
		assert_eq!(port(&[], &[("OMNIHEDRON_PORT", "4001")]), "4001");
		assert_eq!(port(&[], &[("OMNIHEDRON_PORT", "4001"), ("SUBQL_QUERY_PORT", "4002")]), "4002");
		assert_eq!(port(&["--port", "4003"], &[("SUBQL_QUERY_PORT", "4002")]), "4003");
		assert_eq!(port(&["--port", "4003"], &[("PORT", "4004")]), "4004");
		assert_eq!(port(&[], &[("PORT", "abc"), ("SUBQL_QUERY_PORT", "4002")]), "4002");
	}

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

	/// PostgreSQL reads a statement timeout of 0 as none, and a pool of 0 connections never
	/// serves: neither is something anyone means, and both used to be accepted without a word.
	#[test]
	fn a_timeout_or_a_pool_size_of_zero_is_refused_at_startup() {
		let parse = |args: &[&str], env: &[(&str, &str)]| {
			let args = ["omnihedron", "--name", "app"].iter().chain(args).copied();
			let env: std::collections::HashMap<String, String> =
				env.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
			Cli::try_parse_with_env(args, &|k| env.get(k).cloned())
		};
		for (args, env) in [
			(vec!["--query-timeout", "0"], vec![]),
			(vec!["--query-timeout="], vec![]),
			(vec!["--query-timeout", "0x0"], vec![]),
			(vec!["--max-connection", "0"], vec![]),
			(vec!["--max-connection="], vec![]),
			(vec![], vec![("SUBQL_QUERY_QUERY_TIMEOUT", "0")]),
			(vec![], vec![("SUBQL_QUERY_QUERY_TIMEOUT", "")]),
			(vec![], vec![("SUBQL_QUERY_MAX_CONNECTION", "0")]),
		] {
			let error = parse(&args, &env).unwrap_err();
			assert_eq!(error.kind(), ErrorKind::ValueValidation, "{args:?} {env:?}");
			assert!(error.to_string().contains("must be at least 1"), "{error}");
		}
		let Ok(Cli::Serve(cfg)) = parse(&["--query-timeout", "1", "--max-connection", "1"], &[])
		else {
			panic!("1 is a timeout and a pool size");
		};
		assert_eq!((cfg.query_timeout, cfg.max_connection), (1, 1));
	}

	#[test]
	fn a_batch_has_a_limit_when_none_is_given() {
		let limit = |flags: &[&str]| match Cli::try_parse_from(
			["omnihedron", "--name", "app"].iter().chain(flags).copied(),
		) {
			Ok(Cli::Serve(cfg)) => cfg.batch_limit(),
			other => panic!("{other:?}"),
		};
		assert_eq!(limit(&[]), DEFAULT_QUERY_BATCH_LIMIT);
		assert_eq!(limit(&["--query-batch-limit", "5"]), 5);
		assert_eq!(limit(&["--query-batch-limit", "5000"]), 5000);
		// 0 is "not given" here, where the TypeScript service reads it as no limit.
		assert_eq!(limit(&["--query-batch-limit", "0"]), DEFAULT_QUERY_BATCH_LIMIT);
	}

	#[test]
	fn a_request_has_three_times_the_statement_timeout() {
		let deadline = |flags: &[&str]| match Cli::try_parse_from(
			["omnihedron", "--name", "app"].iter().chain(flags).copied(),
		) {
			Ok(Cli::Serve(cfg)) => cfg.request_deadline(),
			other => panic!("{other:?}"),
		};
		assert_eq!(deadline(&[]), std::time::Duration::from_secs(30));
		assert_eq!(deadline(&["--query-timeout", "20"]), std::time::Duration::from_millis(60));
		assert_eq!(
			deadline(&["--query-timeout", "18446744073709551615"]).as_millis(),
			u64::MAX as u128
		);
	}

	#[test]
	fn healthcheck_timeout_must_be_positive() {
		let err = Cli::try_parse_from(["omnihedron", "healthcheck", "--timeout", "0"]).unwrap_err();
		assert_eq!(err.kind(), ErrorKind::ValueValidation);
	}

	#[test]
	fn root_port_cannot_be_combined_with_healthcheck() {
		let err = Cli::try_parse_from(["omnihedron", "-p", "4000", "healthcheck"]).unwrap_err();
		assert_eq!(err.kind(), ErrorKind::ArgumentConflict);
	}

	#[test]
	fn root_name_cannot_be_combined_with_healthcheck() {
		let err = Cli::try_parse_from(["omnihedron", "--name", "app", "healthcheck"]).unwrap_err();
		assert_eq!(err.kind(), ErrorKind::ArgumentConflict);
	}

	#[test]
	fn version_is_displayed() {
		let err = Cli::try_parse_from(["omnihedron", "--version"]).unwrap_err();
		assert_eq!(err.kind(), ErrorKind::DisplayVersion);
	}

	#[test]
	fn subcommands_do_not_change_the_about_text() {
		// The `Subcommand` derive lifts the enum's doc comment onto the parent;
		// make sure the program description still comes from `Config`.
		assert_eq!(Cli::command().get_about(), Config::command().get_about());
	}

	#[test]
	fn missing_name_is_an_error() {
		// The environment can satisfy `--name`; only assert when it is unset.
		if std::env::var_os("OMNIHEDRON_NAME").is_some() {
			return;
		}

		let err = Cli::try_parse_from(["omnihedron"]).unwrap_err();
		assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
	}

	/// What the TypeScript service's yargs made of each command line, recorded by running the real
	/// thing (`tests/fixtures/cli_ts_cases.json`, produced from the reference container).
	#[test]
	fn every_command_line_the_typescript_service_accepts_starts_the_same_way() {
		use serde_json::{Map, Value, json};

		// Command lines where yargs does something no one should copy: a name that comes out
		// empty or as a list, a number that is NaN, a fraction or a negative, a repeated port.
		let different = [
			"name-short-glued",
			"name-twice",
			"name-dash-value",
			"num/nan",
			"num/float",
			"num/negative",
			"num/negative-eq",
			"num/twice",
			"num/port-big",
			"env/query-limit-nan",
			// `--unsafe-mode` is not a yargs option, but it is one of ours.
			"unsafe-mode-rust-spelling",
		];
		let cases: Vec<Value> =
			serde_json::from_str(include_str!("../tests/fixtures/cli_ts_cases.json")).unwrap();
		assert!(cases.len() > 150);
		for case in cases {
			let id = case["id"].as_str().unwrap();
			if different.contains(&id) {
				continue;
			}
			let mut args = vec!["omnihedron".to_owned()];
			args.extend(
				case["argv"].as_array().unwrap().iter().map(|a| a.as_str().unwrap().to_owned()),
			);
			let env: std::collections::HashMap<String, String> = case["env"]
				.as_object()
				.unwrap()
				.iter()
				.map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
				.collect();
			let parsed = Cli::try_parse_with_env(args.clone(), &|k| env.get(k).cloned());
			let ts = &case["ts"];
			if !ts["ok"].as_bool().unwrap() {
				assert!(
					parsed.is_err(),
					"{id}: yargs rejects {args:?} ({}) but we accept it",
					ts["message"]
				);
				continue;
			}
			let Cli::Serve(cfg) =
				parsed.unwrap_or_else(|e| panic!("{id}: yargs accepts {args:?}: {e}"))
			else {
				panic!("{id}: not a server command line");
			};
			let mut ours = Map::new();
			let mut put = |key: &str, value: Value| {
				ours.insert(key.to_owned(), value);
			};
			put("name", json!(cfg.name));
			put("aggregate", json!(cfg.aggregate));
			put("disable-hot-schema", json!(cfg.disable_hot_schema));
			put("dictionary-optimisation", json!(cfg.dictionary_optimisation));
			put("log-level", json!(cfg.log_level));
			put("log-rotate", json!(cfg.log_rotate));
			put("max-connection", json!(cfg.max_connection));
			put("output-fmt", json!(cfg.output_fmt));
			put("playground", json!(cfg.playground));
			put("query-limit", json!(cfg.query_limit));
			put("query-timeout", json!(cfg.query_timeout));
			put("query-explain", json!(cfg.query_explain));
			put("unsafe", json!(cfg.unsafe_mode));
			put("subscription", json!(cfg.subscription));
			put("sl-keep-alive-interval", json!(cfg.sl_keep_alive_interval));
			for (key, value) in [
				("indexer", cfg.indexer.as_ref().map(|v| json!(v))),
				("log-path", cfg.log_path.as_ref().map(|v| json!(v))),
				("pg-ca", cfg.pg_ca.as_ref().map(|v| json!(v))),
				("pg-key", cfg.pg_key.as_ref().map(|v| json!(v))),
				("pg-cert", cfg.pg_cert.as_ref().map(|v| json!(v))),
				("port", cfg.port.map(|v| json!(v))),
				("query-batch-limit", cfg.query_batch_limit.map(|v| json!(v))),
				("query-depth-limit", cfg.query_depth_limit.map(|v| json!(v))),
				("query-alias-limit", cfg.query_alias_limit.map(|v| json!(v))),
				("query-complexity", cfg.query_complexity.map(|v| json!(v))),
			] {
				if let Some(value) = value {
					put(key, value);
				}
			}
			// yargs leaves the booleans nobody set undefined, and options we do not mirror are
			// not compared.
			for (key, expected) in ts["values"].as_object().unwrap() {
				if key == "_" || key == "__unknown" {
					continue;
				}
				assert_eq!(ours.get(key), Some(expected), "{id}: {args:?} {key}");
			}
			for (key, ours) in &ours {
				if !ts["values"].as_object().unwrap().contains_key(key) {
					assert!(
						ours == &json!(false) || ours.is_null(),
						"{id}: {args:?} we set {key} = {ours} but yargs left it unset"
					);
				}
			}
		}
	}

	#[test]
	fn the_other_environment_variables_work_like_the_typescript_service() {
		let mut cfg = match Cli::try_parse_from(["omnihedron", "--name", "app"]).unwrap() {
			Cli::Serve(cfg) => cfg,
			other => panic!("{other:?}"),
		};
		let env = |pairs: &'static [(&'static str, &'static str)]| {
			move |k: &str| pairs.iter().find(|(n, _)| *n == k).map(|(_, v)| v.to_string())
		};
		cfg.apply_environment(&env(&[]));
		assert_eq!((cfg.name.as_str(), cfg.playground, cfg.production), ("app", false, false));
		cfg.apply_environment(&env(&[
			("NAME", "other"),
			("PLAYGROUND", "anything"),
			("NODE_ENV", "production"),
		]));
		assert_eq!((cfg.name.as_str(), cfg.playground, cfg.production), ("other", true, true));
		cfg.apply_environment(&env(&[("PLAYGROUND", ""), ("NODE_ENV", "development")]));
		assert_eq!((cfg.playground, cfg.production), (false, false));
	}

	#[test]
	fn a_playground_variable_that_says_no_leaves_it_off() {
		let mut cfg = match Cli::try_parse_from(["omnihedron", "--name", "app", "--playground"]) {
			Ok(Cli::Serve(cfg)) => cfg,
			other => panic!("{other:?}"),
		};
		for (value, on) in
			[("false", false), ("FALSE", false), ("0", false), ("no", false), ("off", false)]
				.into_iter()
				.chain([("true", true), ("1", true), ("yes", true)])
		{
			cfg.apply_environment(&|name| (name == "PLAYGROUND").then(|| value.to_string()));
			assert_eq!(cfg.playground, on, "PLAYGROUND={value}");
		}
	}

	#[test]
	fn database_settings_fall_back_like_node_postgres() {
		let lookup = |pairs: &'static [(&'static str, &'static str)]| {
			move |k: &str| pairs.iter().find(|(n, _)| *n == k).map(|(_, v)| v.to_string())
		};
		let db = DbConfig::from_lookup(&lookup(&[])).unwrap();
		assert_eq!((db.host.as_str(), db.port, db.password.as_str()), ("localhost", 5432, ""));
		let db = DbConfig::from_lookup(&lookup(&[
			("PGHOST", "pg"),
			("PGUSER", "u"),
			("PGPORT", "6543"),
		]))
		.unwrap();
		assert_eq!(
			(db.host.as_str(), db.port, db.user.as_str(), db.database.as_str()),
			("pg", 6543, "u", "u")
		);
		let db = DbConfig::from_lookup(&lookup(&[
			("DB_HOST", "a"),
			("PGHOST", "b"),
			("DB_USER", "x"),
			("DB_DATABASE", "d"),
		]))
		.unwrap();
		assert_eq!((db.host.as_str(), db.user.as_str(), db.database.as_str()), ("a", "x", "d"));
	}
}
