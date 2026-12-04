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

/// Convert the error of a statement into an `async_graphql::Error`. The message is PostgreSQL's
/// own, with nothing added, which is what the TypeScript service sends. A resolver only converts:
/// the failed statement is logged by [`crate::db::RequestClient`], which every statement passes.
pub fn pg_to_gql_error(e: impl Into<Error>) -> async_graphql::Error {
	async_graphql::Error::new(match e.into() {
		Error::Postgres(e) => match e.as_db_error() {
			Some(db) => db.message().to_string(),
			None => e.to_string(),
		},
		other => other.to_string(),
	})
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use crate::{
		db::RequestClient,
		schema::testing::{Logs, Scratch},
	};

	/// A statement PostgreSQL refuses for a value of the request is not an error of the service,
	/// and is not logged as one: the client has the message. A failure that is the service's or
	/// the database's is, and what it says is written escaped, so that a line break in a value
	/// that PostgreSQL quotes cannot make a line of its own. Every statement is logged where it
	/// passes, `RequestClient`, so a resolver that only converts the error logs it too.
	#[tokio::test]
	async fn a_value_of_the_request_is_not_an_error_of_the_service_and_is_never_logged_raw() {
		let ddl = "CREATE TABLE {s}.items (id text PRIMARY KEY, price numeric); \
			INSERT INTO {s}.items VALUES ('a', 1); \
			CREATE TABLE {s}.things (id uuid PRIMARY KEY);";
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
		// So are the aggregates and a `nodeId` that holds no uuid, which only converted the error.
		let aggregates =
			r#"{ items(filter: { price: { equalTo: "x" } }) { aggregates { sum { price } } } }"#;
		assert!(scratch.query(&schema, aggregates).await["errors"][0]["message"].is_string());
		let node_id = crate::schema::cursor::encode_node_id("things", &[json!("not a uuid\nFAKE")]);
		let by_node_id = scratch
			.query(&schema, &format!(r#"{{ thingByNodeId(nodeId: "{node_id}") {{ id }} }}"#))
			.await;
		assert!(by_node_id["data"]["thingByNodeId"].is_null(), "{by_node_id}");
		assert_eq!(logs.text(), "", "a value of the request is not logged as an error");

		// The database's failure is an error, on one line, whatever its message holds, whichever
		// way the statement was asked.
		let client = RequestClient::new(&scratch.pool);
		let raise = "DO $$ BEGIN RAISE EXCEPTION E'first line\\nFAKE LINE \\x1b[31m'; END $$";
		client.query(raise, &[]).await.map(|_| ()).unwrap_err();
		client.query_one(raise, &[]).await.map(|_| ()).unwrap_err();
		client.query_opt(raise, &[]).await.map(|_| ()).unwrap_err();
		let text = logs.text();
		assert_eq!(text.lines().count(), 3, "{text}");
		for line in text.lines() {
			assert!(line.contains("ERROR") && line.contains("Statement failed"), "{line}");
			assert!(line.contains("first line\\nFAKE LINE"), "{line}");
		}
		assert!(!text.contains('\x1b'), "{text:?}");
		scratch.remove().await;
	}
}
