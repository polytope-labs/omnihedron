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

//! The layout production runs on: a database written by Omniplex.
//!
//! `tests/fixtures/omniplex.sql` holds Omniplex's tables with a sample of real rows. Two things
//! are checked on it:
//!
//! 1. Every query the client applications send answers exactly as the TypeScript service answers
//!    it. The documents and the variable shapes of each call site are recorded in
//!    `tests/fixtures/omniplex_client_queries.json`.
//! 2. The places where Omniplex differs from a SubQuery database, which the TypeScript service does
//!    not read: the names of its metadata tables, `lastProcessedTimestamp` stored as text, and
//!    `@singleForeignFieldName`. These are checked on this service alone.
//!
//! The schema as a whole is compared in `parity_schema.rs`.

#[allow(unused)]
mod common;

use common::*;
use regex::Regex;
use serde_json::{Value, json};

fn clients() -> Option<(TestClient, TestClient)> {
	omniplex_services_available()
		.then(|| (TestClient::new(&omniplex_ts_url()), TestClient::new(&omniplex_rust_url())))
}

/// Every recorded client query, in every shape its call site can send: the same data, in the
/// same order, with the same error paths.
#[tokio::test]
async fn client_queries_answer_as_the_typescript_service_does() {
	let Some((ts, rust)) = clients() else { return };
	let recorded: Value =
		serde_json::from_str(include_str!("fixtures/omniplex_client_queries.json")).unwrap();
	let cases = recorded["cases"].as_array().unwrap();
	assert!(cases.len() > 150, "the recorded cases are missing");

	// An answer that holds a row, a group or a non-zero count.
	let rows = Regex::new(r#""(nodes|edges|groupedAggregates)":\[\{|"totalCount":[1-9]"#).unwrap();
	let (mut failures, mut with_rows) = (Vec::new(), 0);
	for case in cases {
		let key = case["query"].as_str().unwrap();
		let query = recorded["queries"][key].as_str().expect("a recorded document");
		let name = format!("{key}: {}", case["shape"].as_str().unwrap());
		let (theirs, ours) = (
			ts.query_vars(query, case["variables"].clone()).await,
			rust.query_vars(query, case["variables"].clone()).await,
		);
		let paths = |resp: &Value| -> Vec<Value> {
			resp["errors"]
				.as_array()
				.map(|errors| errors.iter().map(|e| e["path"].clone()).collect())
				.unwrap_or_default()
		};
		if theirs.get("data") != ours.get("data") || paths(&theirs) != paths(&ours) {
			failures.push(format!("{name}\n    TS  : {theirs}\n    Rust: {ours}"));
		}
		if rows.is_match(&ours["data"].to_string()) {
			with_rows += 1;
		}
	}
	assert!(
		failures.is_empty(),
		"{} of {} client queries differ:\n{}",
		failures.len(),
		cases.len(),
		failures.iter().take(5).cloned().collect::<Vec<_>>().join("\n")
	);
	// A comparison of empty answers proves little: most cases must find rows in the fixture.
	assert!(with_rows * 2 > cases.len(), "only {with_rows} of {} cases found rows", cases.len());
}

/// Omniplex names a chain's metadata table after its own hash of the chain's name, so the table
/// SubQuery would name does not exist. `_metadata(chainId:)` reads Omniplex's table then. The
/// TypeScript service fails there.
#[tokio::test]
async fn a_chain_is_found_in_the_table_omniplex_names_after_it() {
	let Some((ts, rust)) = clients() else { return };
	let chains = rust
		.query("{ _metadatas { totalCount nodes { chain lastProcessedHeight } } }")
		.await["data"]["_metadatas"]
		.clone();
	let nodes = chains["nodes"].as_array().expect("metadata nodes");
	assert_eq!(chains["totalCount"], json!(nodes.len()));
	assert!(nodes.len() > 1, "the fixture has one metadata table per chain");

	// Every chain, an EVM chain id and a Substrate chain name alike, and not only the first table.
	for node in nodes {
		let chain = node["chain"].as_str().expect("a chain name");
		let gql = format!(
			"{{ _metadata(chainId: {}) {{ chain lastProcessedHeight }} }}",
			serde_json::to_string(chain).unwrap()
		);
		let ours = rust.query(&gql).await;
		assert!(!has_graphql_errors(&ours), "{chain}: {ours}");
		assert_eq!(ours["data"]["_metadata"], *node, "the table of {chain}");
		let theirs = ts.query(&gql).await;
		assert!(has_graphql_errors(&theirs), "the TypeScript service reads {chain} now: {theirs}");
	}

	// An unknown chain is an error on both, not the first table.
	let gql = r#"{ _metadata(chainId: "no-such-chain") { chain } }"#;
	assert_same("an unknown chain", &ts.query(gql).await, &rust.query(gql).await);
}

/// Omniplex stores `lastProcessedTimestamp` as the digits in a string, where SubQuery stores a
/// number. Both are served as the digits. The TypeScript service answers `null` for a string.
#[tokio::test]
async fn a_timestamp_stored_as_text_is_served() {
	let Some((ts, rust)) = clients() else { return };
	let gql = "{ _metadatas { nodes { chain lastProcessedTimestamp } } }";
	let ours = rust.query(gql).await;
	let nodes = ours["data"]["_metadatas"]["nodes"].as_array().expect("metadata nodes");
	for node in nodes {
		let timestamp = node["lastProcessedTimestamp"].as_str().unwrap_or_default();
		assert!(
			timestamp.len() == 13 && timestamp.bytes().all(|b| b.is_ascii_digit()),
			"milliseconds since the epoch, as digits: {node}"
		);
	}
	let theirs = ts.query(gql).await;
	assert!(
		theirs["data"]["_metadatas"]["nodes"][0]["lastProcessedTimestamp"].is_null(),
		"the TypeScript service reads a text timestamp now: {theirs}"
	);
}

/// `@singleForeignFieldName latestActivity` names the one-to-one field of `relayer_activities`.
/// The TypeScript service does not read that spelling and calls the field
/// `relayerActivityByRelayerId`; the rows are the same.
#[tokio::test]
async fn single_foreign_field_name_names_the_one_to_one_field() {
	let Some((ts, rust)) = clients() else { return };
	let query = |field: &str| {
		format!(
			"{{ relayerV2s(orderBy: ID_ASC) {{ nodes {{ id activity: {field} {{ id lastUpdatedAt }} }} }} }}"
		)
	};
	let ours = rust.query(&query("latestActivity")).await;
	assert_same("latestActivity", &ts.query(&query("relayerActivityByRelayerId")).await, &ours);
	let relayers = ours["data"]["relayerV2s"]["nodes"].as_array().expect("relayers");
	assert!(relayers.iter().any(|relayer| !relayer["activity"].is_null()), "no activity: {ours}");
}
