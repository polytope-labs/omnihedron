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

/// Whether PostgreSQL refused a statement because of what the client sent: a value it cannot read
/// as the type of the column (`22P02`, any error of class 22: a number out of range, a negative
/// `LIMIT`), a comparison of types it has no operator for or a sort of a type that cannot be sorted
/// (`42804`, `42846`, `42883`), or a statement past one of its limits (class 54). The statement is
/// the service's and right; what it was given is not.
fn client_caused(error: &Error) -> bool {
	let Error::Postgres(error) = error else { return false };
	error.code().is_some_and(|state| {
		let code = state.code();
		code.starts_with("22") ||
			code.starts_with("54") ||
			matches!(code, "42804" | "42846" | "42883")
	})
}

/// The error of a statement a resolver ran: the client gets PostgreSQL's message, and the log the
/// statement that failed (its placeholders, never its values). A request that ran out of
/// statements is the client's doing and is not logged once for each statement it asked for.
///
/// What a client sent is not an error of the service, and is logged where an operator asks for
/// detail: at `debug`, because the client has the message already. A failure that is the service's
/// or the database's (a timeout, a missing relation, a connection that broke) is an `error`. The
/// message of PostgreSQL quotes the client's value, line breaks included, so it is written
/// escaped: a client must not be able to write a line of its own into the log.
pub fn statement_failed(sql: &str, error: Error) -> async_graphql::Error {
	if matches!(error, Error::Postgres(_)) {
		let message = pg_error_detail(&error);
		if client_caused(&error) {
			tracing::debug!(sql = ?sql, error = ?message, "Statement refused for a value of the request");
		} else {
			tracing::error!(sql = ?sql, error = ?message, "Statement failed");
		}
	}
	pg_to_gql_error(error)
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::{
		db::RequestClient,
		schema::testing::{Logs, Scratch},
	};

	/// A statement PostgreSQL refuses for a value of the request is not an error of the service,
	/// and is not logged as one: the client has the message. A failure that is the service's or
	/// the database's is, and what it says is written escaped, so that a line break in a value
	/// that PostgreSQL quotes cannot make a line of its own.
	#[tokio::test]
	async fn a_value_of_the_request_is_not_an_error_of_the_service_and_is_never_logged_raw() {
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY, price numeric); \
			INSERT INTO {s}.items VALUES ('a', 1);";
		let Some(scratch) = Scratch::create("logged", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let logs = Logs::capture();

		// The client's value is what PostgreSQL rejects, and it quotes it with its line break.
		let query = r#"{ items(filter: { price: { equalTo: "x\nFAKE LINE" } }) { totalCount } }"#;
		let answer = scratch.query(&schema, query).await;
		assert!(
			answer["errors"][0]["message"]
				.as_str()
				.unwrap()
				.contains("invalid input syntax"),
			"the client has the message: {answer}"
		);
		assert_eq!(logs.text(), "", "a value of the request is not logged as an error");

		// The database's failure is an error, on one line, whatever its message holds.
		let client = RequestClient::new(&scratch.pool);
		let failed = client
			.query("DO $$ BEGIN RAISE EXCEPTION E'first line\\nFAKE LINE \\x1b[31m'; END $$", &[])
			.await
			.map(|_| ())
			.unwrap_err();
		statement_failed("DO …", failed);
		let text = logs.text();
		assert_eq!(text.lines().count(), 1, "{text}");
		assert!(text.contains("ERROR") && text.contains("Statement failed"), "{text}");
		assert!(text.contains("first line\\nFAKE LINE"), "{text}");
		assert!(!text.contains('\x1b'), "{text:?}");
		scratch.remove().await;
	}
}
