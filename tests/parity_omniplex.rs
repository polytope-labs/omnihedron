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
//! `tests/fixtures/omniplex.sql` holds Omniplex's tables with a sample of real rows. Three things
//! are checked on it:
//!
//! 1. Every query the client applications send is answered without an error, and exactly as the
//!    TypeScript service answers it. The documents and the variable shapes of each call site are
//!    recorded in `tests/fixtures/omniplex_client_queries.json`.
//! 2. What this service reads and the TypeScript service does not: the names Omniplex gives its
//!    metadata tables, `lastProcessedTimestamp` stored as text, and the `@singleForeignFieldName`
//!    tag. Each test shows this service's answer and that the TypeScript service's differs.
//! 3. A walk by the numbers the clients order by (a `numeric` column, a sum of a relation's
//!    amounts, a count) reads every row once, in either direction.
//!
//! Omniplex also announces schema changes on the channel omnihedron 1.x listened on. The tests
//! cannot write to the database, so only that channel's name is checked, in `db::hash`.
//!
//! The schema as a whole is compared in `parity_schema.rs`.

#[allow(unused)]
mod common;

use common::*;
use serde_json::{Value, json};

fn clients() -> Option<(TestClient, TestClient)> {
	omniplex_services_available()
		.then(|| (TestClient::new(&omniplex_ts_url()), TestClient::new(&omniplex_rust_url())))
}

/// Whether an answer holds anything: a text, or a number other than zero, somewhere in it. An
/// empty page (`nodes: []`, `totalCount: 0`, a `pageInfo` of nulls and `false`) holds nothing.
fn holds_rows(data: &Value) -> bool {
	match data {
		Value::Null | Value::Bool(_) => false,
		Value::Number(number) => number.as_f64() != Some(0.0),
		Value::String(text) => !text.is_empty() && text != "0",
		Value::Array(items) => items.iter().any(holds_rows),
		Value::Object(fields) => fields.values().any(holds_rows),
	}
}

/// Every recorded client query, in every shape its call site can send: no error, the same data
/// in the same order, and an answer that holds something where the fixture has rows for it.
///
/// An error fails the case even when the TypeScript service answers with the same error: a
/// query that both services reject is a broken client, not parity.
#[tokio::test]
async fn client_queries_answer_as_the_typescript_service_does() {
	let Some((ts, rust)) = clients() else { return };
	let recorded: Value =
		serde_json::from_str(include_str!("fixtures/omniplex_client_queries.json")).unwrap();
	let cases = recorded["cases"].as_array().unwrap();
	assert!(cases.len() > 150, "the recorded cases are missing");

	let mut failures = Vec::new();
	for case in cases {
		let key = case["query"].as_str().unwrap();
		let query = recorded["queries"][key].as_str().expect("a recorded document");
		let name = format!("{key}: {}", case["shape"].as_str().unwrap());
		let (theirs, ours) = (
			ts.query_vars(query, case["variables"].clone()).await,
			rust.query_vars(query, case["variables"].clone()).await,
		);
		// The groups of `groupedAggregates` are a set here: see `sort_groups`.
		let (mut theirs_data, mut our_data) =
			(theirs.get("data").cloned(), ours.get("data").cloned());
		for data in [&mut theirs_data, &mut our_data].into_iter().flatten() {
			sort_groups(data);
		}
		let problem = if has_graphql_errors(&ours) {
			Some("answered with an error")
		} else if theirs_data != our_data || has_graphql_errors(&theirs) {
			Some("differs from the TypeScript service")
		} else if case["rows"] == json!(true) && !holds_rows(&ours["data"]) {
			// A comparison of two empty answers proves little.
			Some("found no rows, where the fixture had rows when the case was recorded")
		} else {
			None
		};
		if let Some(problem) = problem {
			failures.push(format!("{name}: {problem}\n    TS  : {theirs}\n    Rust: {ours}"));
		}
	}
	assert!(
		failures.is_empty(),
		"{} of {} client queries fail:\n{}",
		failures.len(),
		cases.len(),
		failures.iter().take(5).cloned().collect::<Vec<_>>().join("\n")
	);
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

/// The ids of `field(orderBy: <order>)` read page by page with `size` rows to a page, forwards or
/// backwards, in the order of the connection.
async fn walk(
	client: &TestClient,
	field: &str,
	order: &str,
	size: usize,
	backwards: bool,
) -> Vec<String> {
	let mut pages: Vec<Vec<String>> = Vec::new();
	let mut cursor: Option<String> = None;
	for _ in 0..200 {
		let window = match (&cursor, backwards) {
			(None, false) => format!("first: {size}"),
			(None, true) => format!("last: {size}"),
			(Some(c), false) => format!("first: {size}, after: \"{c}\""),
			(Some(c), true) => format!("last: {size}, before: \"{c}\""),
		};
		let query = format!(
			"{{ {field}(orderBy: [{order}], {window}) {{ nodes {{ id }} pageInfo {{ hasNextPage hasPreviousPage startCursor endCursor }} }} }}"
		);
		let answer = client.query(&query).await;
		let connection = &answer["data"][field];
		assert!(connection.is_object(), "{query}: {answer}");
		let nodes = connection["nodes"].as_array().expect("nodes");
		pages.push(nodes.iter().map(|n| n["id"].as_str().unwrap().to_string()).collect());
		let (more, next) = if backwards {
			(&connection["pageInfo"]["hasPreviousPage"], &connection["pageInfo"]["startCursor"])
		} else {
			(&connection["pageInfo"]["hasNextPage"], &connection["pageInfo"]["endCursor"])
		};
		if more != true || nodes.is_empty() {
			break;
		}
		cursor = next.as_str().map(str::to_string);
	}
	if backwards {
		pages.reverse();
	}
	pages.concat()
}

/// A walk over a `numeric` column, over the sum of the amounts of a relation (which PostGraphile
/// casts to text) and over a price that is text, in either direction, reads every row once and in
/// the order of one request. The cursor of the first page is the TypeScript service's, byte for
/// byte: a `numeric` that a double holds is written as the number PostGraphile writes, and only
/// what a double would round is written as text.
#[tokio::test]
async fn a_walk_by_a_number_visits_every_row_once() {
	let Some((ts, rust)) = clients() else { return };
	for (field, order, size) in [
		("iOrderV3s", "DEADLINE_ASC", 7),
		("iOrderV3s", "BLOCK_NUMBER_DESC", 40),
		("iOrderV3s", "FEES_ASC", 7),
		("iOrderV3s", "INPUT_ASSETS_SUM_AMOUNT_ASC", 7),
		("iOrderV3s", "INPUT_ASSETS_SUM_AMOUNT_DESC", 40),
		("iOrderV3s", "CANCELLATIONS_COUNT_DESC", 40),
		("tokenPrices", "PRICE_ASC", 2),
	] {
		let first = format!(
			"{{ {field}(orderBy: [{order}], first: 3) {{ nodes {{ id }} pageInfo {{ hasNextPage endCursor }} }} }}"
		);
		assert_same(order, &ts.query(&first).await, &rust.query(&first).await);

		let everything = rust
			.query(&format!("{{ {field}(orderBy: [{order}]) {{ nodes {{ id }} }} }}"))
			.await;
		let expected: Vec<String> = everything["data"][field]["nodes"]
			.as_array()
			.expect("nodes")
			.iter()
			.map(|n| n["id"].as_str().unwrap().to_string())
			.collect();
		assert!(expected.len() > 4, "{order}");
		for backwards in [false, true] {
			let walked = walk(&rust, field, order, size, backwards).await;
			assert_eq!(walked, expected, "{order}, pages of {size}, backwards: {backwards}");
		}
	}
}
