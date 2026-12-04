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

//! `deadpool-postgres` connection pool factory.
//!
//! [`create_pool`] constructs a [`deadpool_postgres::Pool`] from a
//! [`DbConfig`] and [`Config`].  When TLS certificates are configured
//! (`--pg-ca`, `--pg-key`, `--pg-cert`) a `native-tls` connector is used;
//! otherwise a plain TCP connection is made.

use crate::config::{Config, DbConfig};
use anyhow::{Context, Result};
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use native_tls::{Certificate, Identity, TlsConnector};
use postgres_native_tls::MakeTlsConnector;
use std::fs;
use tokio_postgres::Config as PgConfig;

/// How long a connection may take to open before it is given up.
const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// The settings of every session the service opens, in the one place they are made.
///
/// - `default_transaction_read_only`: the service only reads. A role that can write, which the
///   database user may be, cannot be made to by anything a request does. `LISTEN` works in a
///   read-only session.
/// - `IntervalStyle`, `DateStyle`, `bytea_output`, `extra_float_digits`: the text the database
///   writes for an interval, a date, a `bytea` and a float is what the code reads back (an interval
///   in any style but `postgres` is read as all zeros) and what `groupBy` keys are made of, so a
///   database or role default must not change it. Each is PostgreSQL's own default. `DateStyle` is
///   the output style only, so the server's date order stays.
/// - `TimeZone` is left to the server, as the TypeScript service does: `timestamptz` values and the
///   day that `…_TRUNCATED_TO_DAY` cuts follow it.
///
/// `statement_timeout` is for the sessions that run requests, not for the ones that wait for
/// notifications.
pub fn session_config(
	db: &DbConfig,
	cfg: &Config,
	host: &str,
	statement_timeout: bool,
) -> PgConfig {
	let mut options = String::from(
		"-c default_transaction_read_only=on -c intervalstyle=postgres -c datestyle=ISO \
		 -c bytea_output=hex -c extra_float_digits=1",
	);
	if statement_timeout {
		options.push_str(&format!(" -c statement_timeout={}", cfg.query_timeout));
	}
	let mut pg_config = PgConfig::new();
	pg_config
		.host(host)
		.port(db.port)
		.user(&db.user)
		.password(db.password.as_str())
		.dbname(&db.database)
		.options(&options)
		.connect_timeout(CONNECT_TIMEOUT);
	pg_config
}

/// The settings of [`session_config`] as the database reports them, for a session that has them:
/// what [`verify_session`] looks for.
fn wanted_settings(cfg: &Config) -> [(&'static str, String); 5] {
	[
		("default_transaction_read_only", "on".into()),
		("IntervalStyle", "postgres".into()),
		("bytea_output", "hex".into()),
		("extra_float_digits", "1".into()),
		("statement_timeout", cfg.query_timeout.to_string()),
	]
}

/// Read the settings of a session of `pool` back, once at start, and refuse to go on when they did
/// not take effect.
///
/// They travel in the `options` start-up parameter ([`session_config`]), and not every path to
/// PostgreSQL passes it on: PgBouncer in transaction mode drops it. Without them nothing keeps the
/// service read-only, a request has no statement timeout, and an interval or a date is read in
/// whatever style the database has. That must be known at start, not found out as a wrong answer
/// or a write.
pub async fn verify_session(pool: &Pool, cfg: &Config) -> Result<()> {
	let client = pool.get().await.context("Cannot open a connection to PostgreSQL")?;
	let wanted = wanted_settings(cfg);
	let names: Vec<&str> = wanted.iter().map(|(name, _)| *name).chain(["DateStyle"]).collect();
	let rows = client
		.query("SELECT name, setting FROM pg_catalog.pg_settings WHERE name = ANY ($1)", &[&names])
		.await
		.context("Cannot read the settings of the session back")?;
	let found = |name: &str| -> Option<String> {
		rows.iter()
			.find(|row| row.get::<_, &str>(0) == name)
			.map(|row| row.get::<_, String>(1))
	};
	let mut wrong: Vec<String> = wanted
		.iter()
		.filter(|(name, value)| found(name).as_deref() != Some(value.as_str()))
		.map(|(name, value)| {
			format!("{name} is {} (wanted {value})", found(name).as_deref().unwrap_or("unknown"))
		})
		.collect();
	// `ISO, MDY`: the output style only, as the order of day and month stays the server's.
	if !found("DateStyle").is_some_and(|style| style.starts_with("ISO")) {
		wrong.push(format!(
			"DateStyle is {} (wanted ISO)",
			found("DateStyle").as_deref().unwrap_or("unknown")
		));
	}
	if wrong.is_empty() {
		return Ok(());
	}
	anyhow::bail!(
		"A connection to PostgreSQL did not take the session settings omnihedron sets in its \
		 start-up options: {}. Something between omnihedron and PostgreSQL drops the `options` \
		 start-up parameter that carries them (PgBouncer in transaction mode does). Without them \
		 the service is not read-only, a request has no statement timeout, and values are read in \
		 the database's own style. Set DB_HOST to PostgreSQL itself, or to a pooler in session \
		 mode that passes `options` through.",
		wrong.join(", ")
	)
}

fn host(db: &DbConfig, primary: bool) -> &str {
	match &db.host_read {
		Some(replica) if !primary => replica,
		_ => &db.host,
	}
}

/// A pool of connections to `DB_HOST`, or to `DB_HOST_READ` when it is set and `primary` is not.
pub fn create_pool(db: &DbConfig, cfg: &Config, primary: bool) -> Result<Pool> {
	let tls = build_tls_connector(cfg)?;
	let pg_config = session_config(db, cfg, host(db, primary), true);

	let manager = Manager::from_config(
		pg_config,
		tls,
		ManagerConfig { recycling_method: RecyclingMethod::Fast },
	);

	Pool::builder(manager)
		.max_size(cfg.max_connection)
		.build()
		.context("Failed to build PostgreSQL connection pool")
}

/// Build a TLS connector from the configuration.
/// Exposed as `pub` so the hot-reload listener can create a raw connection.
pub fn build_tls_connector(cfg: &Config) -> Result<MakeTlsConnector> {
	let mut builder = TlsConnector::builder();

	if let Some(ca_path) = &cfg.pg_ca {
		let ca_pem = fs::read(ca_path)
			.with_context(|| format!("Failed to read CA certificate: {ca_path}"))?;
		let cert = Certificate::from_pem(&ca_pem)
			.with_context(|| format!("Failed to parse CA certificate: {ca_path}"))?;
		builder.add_root_certificate(cert);
	}

	if let (Some(key_path), Some(cert_path)) = (&cfg.pg_key, &cfg.pg_cert) {
		let key_pem =
			fs::read(key_path).with_context(|| format!("Failed to read client key: {key_path}"))?;
		let cert_pem = fs::read(cert_path)
			.with_context(|| format!("Failed to read client certificate: {cert_path}"))?;
		let identity = Identity::from_pkcs8(&cert_pem, &key_pem)
			.context("Failed to build TLS identity from key + certificate")?;
		builder.identity(identity);
	}

	if cfg.pg_ca.is_none() {
		builder.danger_accept_invalid_certs(true);
	}

	Ok(MakeTlsConnector::new(builder.build().context("Failed to build TLS connector")?))
}

/// A pool that cannot connect (nothing listens on port 1), for tests of what must not need a
/// connection: building the pool connects to nothing.
#[cfg(test)]
pub fn unreachable_pool(max_connection: usize) -> Pool {
	let args = ["omnihedron", "--name", "t", "--max-connection", &max_connection.to_string()];
	let crate::config::Cli::Serve(cfg) = crate::config::Cli::try_parse_from(args).expect("flags")
	else {
		panic!("a server command line");
	};
	let db = DbConfig {
		host: "127.0.0.1".into(),
		host_read: None,
		port: 1,
		user: "u".into(),
		password: String::new(),
		database: "d".into(),
	};
	create_pool(&db, &cfg, false).expect("a pool is built without connecting")
}

/// The database the tests read: the one the environment names, read as the service reads it
/// (`DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASS`, `DB_DATABASE`). What listens for notifications
/// reads the environment itself, so a test database with defaults of its own would be another
/// one than the one those tests wait for events from.
#[cfg(test)]
pub fn test_database() -> DbConfig {
	DbConfig { host_read: None, ..DbConfig::from_env().expect("DB_PORT is a number") }
}

/// The configuration of a service with a pool of `max_connection` connections.
#[cfg(test)]
pub fn test_config(max_connection: usize) -> Config {
	let args = ["omnihedron", "--name", "app", "--max-connection", &max_connection.to_string()];
	match crate::config::Cli::try_parse_from(args).expect("flags") {
		crate::config::Cli::Serve(cfg) => *cfg,
		other => panic!("a server command line, not {other:?}"),
	}
}

/// A connection to the test database that may write, for a test that creates what it reads. The
/// service's own sessions cannot.
#[cfg(test)]
pub async fn test_admin() -> tokio_postgres::Client {
	let db = test_database();
	let mut config = PgConfig::new();
	config
		.host(&db.host)
		.port(db.port)
		.user(&db.user)
		.password(db.password.as_str())
		.dbname(&db.database);
	let (client, connection) =
		config.connect(tokio_postgres::NoTls).await.expect("a writable connection");
	tokio::spawn(connection);
	client
}

/// A pool of `max_connection` connections to the test database. `None` when it cannot be
/// reached, so a test that needs it is skipped; with `CI` set it must be there.
#[cfg(test)]
pub async fn database_pool(max_connection: usize) -> Option<Pool> {
	let db = test_database();
	let pool = create_pool(&db, &test_config(max_connection), false)
		.expect("a pool is built without connecting");
	let reached = tokio::time::timeout(std::time::Duration::from_secs(3), pool.get()).await;
	if reached.is_ok_and(|connection| connection.is_ok()) {
		return Some(pool);
	}
	let named = format!("{}@{}:{}/{}", db.user, db.host, db.port, db.database);
	assert!(
		std::env::var("CI").is_err(),
		"CI is set and the database {named} cannot be reached: DB_HOST, DB_PORT, DB_USER, DB_PASS \
		 and DB_DATABASE name it"
	);
	eprintln!("SKIP: no database {named} (DB_HOST, DB_PORT, DB_USER, DB_PASS, DB_DATABASE)");
	None
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::db::RequestClient;

	fn replica_db() -> DbConfig {
		DbConfig { host: "primary".into(), host_read: Some("replica".into()), ..test_database() }
	}

	/// Queries go to the replica when there is one; the schema, and anything that listens, to the
	/// primary.
	#[test]
	fn the_primary_is_asked_for_when_a_replica_is_set() {
		assert_eq!(host(&replica_db(), false), "replica");
		assert_eq!(host(&replica_db(), true), "primary");
		let alone = DbConfig { host_read: None, ..replica_db() };
		assert_eq!((host(&alone, false), host(&alone, true)), ("primary", "primary"));
	}

	#[test]
	fn every_session_has_a_connect_timeout_and_only_a_request_session_a_statement_timeout() {
		let (db, cfg) = (replica_db(), test_config(1));
		let requests = session_config(&db, &cfg, "primary", true);
		let listening = session_config(&db, &cfg, "primary", false);
		assert_eq!(requests.get_connect_timeout(), Some(&CONNECT_TIMEOUT));
		assert_eq!(listening.get_connect_timeout(), Some(&CONNECT_TIMEOUT));
		assert!(requests.get_options().unwrap().contains("statement_timeout=10000"));
		assert!(!listening.get_options().unwrap().contains("statement_timeout"));
		for config in [&requests, &listening] {
			assert!(config.get_options().unwrap().contains("default_transaction_read_only=on"));
		}
	}

	/// The settings are read back at start, and a connection that did not take them is refused with
	/// a message that says why and what to do: here, a session opened without the `options`
	/// start-up parameter, as a pooler in transaction mode opens it.
	#[tokio::test]
	async fn a_session_that_did_not_take_its_settings_is_refused() {
		let Some(pool) = database_pool(1).await else { return };
		let cfg = test_config(1);
		verify_session(&pool, &cfg)
			.await
			.expect("a direct connection takes its settings");

		let db = test_database();
		let mut bare = PgConfig::new();
		bare.host(&db.host)
			.port(db.port)
			.user(&db.user)
			.password(db.password.as_str())
			.dbname(&db.database);
		let manager = Manager::from_config(
			bare,
			tokio_postgres::NoTls,
			ManagerConfig { recycling_method: RecyclingMethod::Fast },
		);
		let pooled = Pool::builder(manager).max_size(1).build().unwrap();
		let error = verify_session(&pooled, &cfg).await.unwrap_err().to_string();
		for expected in [
			"default_transaction_read_only is off (wanted on)",
			"statement_timeout is 0 (wanted 10000)",
			"`options` start-up parameter",
			"DB_HOST",
		] {
			assert!(error.contains(expected), "{expected}: {error}");
		}
	}

	/// A role or database whose defaults differ from PostgreSQL's does not change what the service
	/// reads back, and the service cannot write whatever the role may do. The time zone is the
	/// role's, as in the TypeScript service.
	#[tokio::test]
	async fn a_session_is_read_only_and_pins_the_settings_the_code_reads_back() {
		if database_pool(1).await.is_none() {
			return;
		}
		let admin = test_admin().await;
		let role = format!("omni_session_{}", std::process::id());
		admin
			.batch_execute(&format!(
				"DROP ROLE IF EXISTS {role}; \
				 CREATE ROLE {role} LOGIN PASSWORD 'pw'; \
				 ALTER ROLE {role} SET intervalstyle = 'iso_8601'; \
				 ALTER ROLE {role} SET datestyle = 'SQL, DMY'; \
				 ALTER ROLE {role} SET bytea_output = 'escape'; \
				 ALTER ROLE {role} SET extra_float_digits = -3; \
				 ALTER ROLE {role} SET timezone = 'Asia/Kolkata'; \
				 ALTER ROLE {role} SET default_transaction_read_only = off;"
			))
			.await
			.unwrap();
		let db = DbConfig { user: role.clone(), password: "pw".into(), ..test_database() };
		let pool = create_pool(&db, &test_config(1), false).unwrap();
		let client = RequestClient::new(&pool);
		let settings = client
			.query_one(
				"SELECT current_setting('intervalstyle'), current_setting('datestyle'), \
				 current_setting('bytea_output'), current_setting('extra_float_digits'), \
				 current_setting('timezone'), current_setting('default_transaction_read_only'), \
				 current_setting('statement_timeout'), (interval '1 day 2 hours')::text",
				&[],
			)
			.await
			.unwrap();
		let text = |i: usize| settings.get::<_, String>(i);
		assert_eq!(
			[text(0), text(2), text(3), text(4), text(5), text(6), text(7)],
			["postgres", "hex", "1", "Asia/Kolkata", "on", "10s", "1 day 02:00:00"]
		);
		assert!(text(1).starts_with("ISO"), "{}", text(1));

		// Nothing can be written, however the role is set up.
		let error =
			client.query("CREATE TABLE omni_session_probe (id int)", &[]).await.unwrap_err();
		assert!(error.detail().contains("read-only transaction"));
		drop(client);
		drop(pool);

		// A session that only listens is read-only too, and has no statement timeout.
		let tls = build_tls_connector(&test_config(1)).unwrap();
		let (listener, connection) = session_config(&db, &test_config(1), &db.host, false)
			.connect(tls)
			.await
			.unwrap();
		let driver = tokio::spawn(connection);
		listener.batch_execute("LISTEN omni_session_probe").await.unwrap();
		let timeout = listener.query_one("SELECT current_setting('statement_timeout')", &[]).await;
		assert_eq!(timeout.unwrap().get::<_, String>(0), "0");
		drop(listener);
		driver.abort();

		admin.batch_execute(&format!("DROP ROLE {role}")).await.unwrap();
	}
}
