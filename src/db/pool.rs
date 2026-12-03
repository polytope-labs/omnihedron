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

pub fn create_pool(db: &DbConfig, cfg: &Config, for_subscription: bool) -> Result<Pool> {
	let host = if for_subscription || db.host_read.is_none() {
		db.host.clone()
	} else {
		db.host_read.clone().unwrap()
	};

	let tls = build_tls_connector(cfg)?;

	let mut pg_config = PgConfig::new();
	pg_config
		.host(&host)
		.port(db.port)
		.user(&db.user)
		.password(db.password.as_str())
		.dbname(&db.database)
		.options(&format!("-c statement_timeout={}", cfg.query_timeout));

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

/// A pool of `max_connection` connections to the database the integration tests read: `DB_HOST`,
/// `DB_PORT`, `DB_DATABASE`, `DB_USER` and `DB_PASS`, as the CI job and the local setup give them.
/// `None` when it cannot be reached, so a test that needs it is skipped; with `CI` set it must be
/// there.
#[cfg(test)]
pub async fn database_pool(max_connection: usize) -> Option<Pool> {
	let var = |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.into());
	let args = ["omnihedron", "--name", "app", "--max-connection", &max_connection.to_string()];
	let crate::config::Cli::Serve(cfg) = crate::config::Cli::try_parse_from(args).expect("flags")
	else {
		panic!("a server command line");
	};
	let db = DbConfig {
		host: var("DB_HOST", "localhost"),
		host_read: None,
		port: var("DB_PORT", "5432").parse().expect("DB_PORT"),
		user: var("DB_USER", "postgres"),
		password: var("DB_PASS", "postgres"),
		database: var("DB_DATABASE", "indexer"),
	};
	let pool = create_pool(&db, &cfg, false).expect("a pool is built without connecting");
	let reached = tokio::time::timeout(std::time::Duration::from_secs(3), pool.get()).await;
	if reached.is_ok_and(|connection| connection.is_ok()) {
		return Some(pool);
	}
	assert!(std::env::var("CI").is_err(), "the database is not reachable and CI is set");
	eprintln!("SKIP: no database at {}:{}", db.host, db.port);
	None
}
