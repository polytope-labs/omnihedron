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

//! GraphQL field resolvers.
//!
//! Each sub-module handles one category of resolver:
//! - [`connection`]  — list queries with filtering, ordering, and pagination
//! - [`single`]      — single-record lookup by primary key or nodeId
//! - [`relations`]   — forward (FK → parent) and backward (reverse FK → children) relations
//! - [`aggregates`]  — aggregate functions (count, sum, min, max, avg, stddev, variance)
//! - [`metadata`]    — `_metadata` and `_metadatas` queries

pub mod aggregates;
pub mod connection;
pub mod dataloader;
pub mod metadata;
pub mod relations;
pub mod search;
pub mod single;

use crate::db::Error;

/// Extract the actual PostgreSQL error message from a statement's error.
///
/// `tokio_postgres::Error`'s `Display` just shows "db error" for server-side
/// errors.  The real message (e.g. "canceling statement due to statement timeout")
/// is inside the `DbError` accessible via `.as_db_error()`.
pub fn pg_error_detail(e: &Error) -> String {
	match e {
		Error::Postgres(e) => match e.as_db_error() {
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

/// Convert the error of a statement into an `async_graphql::Error`. The message is PostgreSQL's
/// own, with nothing added, which is what the TypeScript service sends.
pub fn pg_to_gql_error(e: impl Into<Error>) -> async_graphql::Error {
	async_graphql::Error::new(match e.into() {
		Error::Postgres(e) => match e.as_db_error() {
			Some(db) => db.message().to_string(),
			None => e.to_string(),
		},
		other => other.to_string(),
	})
}

/// The error of a statement a resolver ran: the client gets PostgreSQL's message, and the log the
/// statement that failed (its placeholders, never its values). A request that ran out of
/// statements is the client's doing and is not logged once for each statement it asked for.
pub fn statement_failed(sql: &str, error: Error) -> async_graphql::Error {
	if matches!(error, Error::Postgres(_)) {
		tracing::error!(sql = %sql, error = %pg_error_detail(&error), "Statement failed");
	}
	pg_to_gql_error(error)
}
