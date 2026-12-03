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

//! `aggregates` and `groupedAggregates` against the TypeScript service, finding by finding.
//!
//! Every test sends one query to both services and requires the same answer: data,
//! including row (group) order and JSON types, and the path of every error. The ids (F3, …)
//! are those of the aggregates audit.
//!
//! Not covered here, because they belong to other areas: aggregates on nested, search and
//! many-to-many connections (F1, F16, F25), the cursor (F2), ordering by relation aggregates
//! (F5, F22–F24), filtering by them (F15), and `--aggregate=false` on the command line
//! (F18; its schema is a unit test in `src/schema/aggregates.rs`).

#[allow(unused)]
mod common;
use common::*;
use pretty_assertions::assert_eq;
use serde_json::{Value, json};

/// A TS service and the Rust one over the same schema.
struct Pair {
	ts: TestClient,
	rs: TestClient,
}

impl Pair {
	/// The repo fixture (`app`), or `None` when the services are not running.
	fn app() -> Option<Self> {
		if !services_available() {
			eprintln!("SKIP: services not available");
			return None;
		}
		Some(Self { ts: TestClient::new(&ts_url()), rs: TestClient::new(&rust_url()) })
	}

	/// `tests/fixtures/edge.sql`.
	fn edge() -> Option<Self> {
		if !edge_services_available() {
			eprintln!("SKIP: edge services not available");
			return None;
		}
		Some(Self { ts: TestClient::new(&edge_ts_url()), rs: TestClient::new(&edge_rust_url()) })
	}

	/// The same answer from both services, errors and their paths included.
	async fn same(&self, name: &str, gql: &str) -> Value {
		assert_parity(&self.ts, &self.rs, name, gql).await
	}

	/// [`Self::same`] for a query that must succeed: a query both services reject proves
	/// nothing.
	async fn ok(&self, name: &str, gql: &str) -> Value {
		let resp = self.same(name, gql).await;
		assert!(!has_graphql_errors(&resp), "'{name}' failed on both services: {resp}");
		resp
	}

	async fn ok_all(&self, cases: &[(&str, &str)]) {
		for (name, gql) in cases {
			self.ok(name, gql).await;
		}
	}

	async fn same_all(&self, cases: &[(&str, &str)]) {
		for (name, gql) in cases {
			self.same(name, gql).await;
		}
	}

	/// Same data and the same error messages. For an error TS raises itself: the
	/// path of such an error is the http area's to match, not an aggregate rule.
	async fn same_data_and_messages(&self, name: &str, gql: &str) {
		let (ts, rs) = (self.ts.query(gql).await, self.rs.query(gql).await);
		assert_eq!(ts.get("data"), rs.get("data"), "'{name}': data differs");
		let messages = |r: &Value| -> Vec<String> {
			r["errors"]
				.as_array()
				.map(|e| {
					e.iter().map(|e| e["message"].as_str().unwrap_or("").to_string()).collect()
				})
				.unwrap_or_default()
		};
		assert_eq!(messages(&ts), messages(&rs), "'{name}': error messages differ");
	}
}

/// The `data` of a response, which must hold no error.
fn data(resp: &Value) -> &Value {
	assert!(!has_graphql_errors(resp), "unexpected errors: {resp}");
	&resp["data"]
}

// ── F3, F4, F7, F8: the values ───────────────────────────────────────────────────────────

/// F3: `min` / `max` of float and smallint columns were always null.
#[tokio::test]
async fn f03_min_max_of_float_and_smallint_columns() {
	let Some(p) = Pair::app() else { return };
	let both = "colFloat8 colFloat4 colInt2 colInt4";
	let q = format!("{{ typeCoverages {{ aggregates {{ min {{ {both} }} max {{ {both} }} }} }} }}");
	let resp = p.ok("min/max", &q).await;
	assert_eq!(data(&resp)["typeCoverages"]["aggregates"]["max"]["colInt2"], json!(32767));
	assert_eq!(data(&resp)["typeCoverages"]["aggregates"]["max"]["colFloat4"], json!(3.14));
	p.ok(
		"min/max in a group",
		r#"{ typeCoverages(filter: {id: {equalTo: "type-test-1"}}) { groupedAggregates(groupBy: [COL_BOOL]) { keys min { colFloat8 colFloat4 colInt2 } max { colFloat8 colInt4 } } } }"#,
	)
	.await;
}

/// F4: `sum` is `BigInt!` / `BigFloat!` / `Float!`; nothing to add up is 0, not null.
#[tokio::test]
async fn f04_sum_of_nothing_is_zero() {
	let Some(p) = Pair::app() else { return };
	let resp = p
		.same(
			"empty filter",
			r#"{ assetTeleporteds(filter: {id: {equalTo: "nope"}}) { aggregates { sum { amount blockNumber } } } }"#,
		)
		.await;
	assert_eq!(
		data(&resp)["assetTeleporteds"]["aggregates"]["sum"],
		json!({"amount": "0", "blockNumber": "0"})
	);
	p.ok_all(&[
		("empty table", "{ dustCollecteds { aggregates { sum { amount } } } }"),
		(
			"all-NULL row",
			r#"{ typeCoverages(filter: {id: {equalTo: "type-test-null"}}) { aggregates { sum { colInt2 colInt4 colInt8 colFloat4 colFloat8 colNumeric } } } }"#,
		),
		(
			"one group of nothing",
			r#"{ typeCoverages(filter: {id: {equalTo: "type-test-null"}}) { groupedAggregates(groupBy: []) { keys sum { colInt4 colFloat8 } } } }"#,
		),
	])
	.await;
}

/// F7: the aggregates of `Float` columns are JSON numbers.
#[tokio::test]
async fn f07_float_aggregates_are_numbers() {
	let Some(p) = Pair::app() else { return };
	let resp = p
		.same(
			"float aggregates",
			"{ typeCoverages { aggregates { sum { colFloat4 colFloat8 } average { colFloat4 colFloat8 } stddevPopulation { colFloat8 } variancePopulation { colFloat8 } } } }",
		)
		.await;
	let agg = &data(&resp)["typeCoverages"]["aggregates"];
	assert!(agg["average"]["colFloat8"].is_f64(), "{agg}");
	assert_eq!(agg["variancePopulation"]["colFloat8"], json!(0));
}

/// F8: `stddev*` and `variance*` of integer and numeric columns went through a JavaScript
/// number in TS: at most 17 digits, no trailing zeros, exponent form when large.
#[tokio::test]
async fn f08_statistics_print_like_a_javascript_number() {
	let Some(p) = Pair::app() else { return };
	let resp = p
		.same(
			"variance of an integer",
			"{ testAuthors { aggregates { varianceSample { birthYear } variancePopulation { birthYear } stddevSample { birthYear } stddevPopulation { birthYear } average { birthYear } } } }",
		)
		.await;
	assert_eq!(
		data(&resp)["testAuthors"]["aggregates"]["variancePopulation"]["birthYear"],
		json!("8.25")
	);
	let resp = p
		.same(
			"variance of a numeric",
			"{ orders { aggregates { varianceSample { fees } variancePopulation { fees } } } }",
		)
		.await;
	assert!(
		data(&resp)["orders"]["aggregates"]["varianceSample"]["fees"]
			.as_str()
			.is_some_and(|s| s.contains("e+")),
		"{resp}"
	);
}

// ── F6, F12, F13, F17, F26: groups and their keys ────────────────────────────────────────

/// F6: a key is what PostgreSQL prints for `(expression)::text`, whatever the column type.
#[tokio::test]
async fn f06_group_keys_are_postgres_text() {
	let Some(p) = Pair::app() else { return };
	p.ok_all(&[
		(
			"truncated to day",
			"{ assetTeleporteds { groupedAggregates(groupBy: [CREATED_AT_TRUNCATED_TO_DAY]) { keys distinctCount { id } } } }",
		),
		(
			"fractional seconds",
			r#"{ requests(filter: {createdAt: {greaterThan: "2025-07-23T20:46:30", lessThan: "2025-07-23T20:46:40"}}) { groupedAggregates(groupBy: [CREATED_AT]) { keys } } }"#,
		),
	])
	.await;

	// Every column type of `type_coverage`, one group each. Grouping by `json`, `point` and
	// `box` fails in PostgreSQL itself (no equality operator), on both sides.
	let enum_values =
		p.ts.query(r#"{ __type(name: "TypeCoverageGroupBy") { enumValues { name } } }"#)
			.await;
	let values: Vec<String> = data(&enum_values)["__type"]["enumValues"]
		.as_array()
		.unwrap()
		.iter()
		.map(|v| v["name"].as_str().unwrap().to_string())
		.filter(|v| !matches!(v.as_str(), "COL_JSON" | "COL_POINT" | "COL_BOX"))
		.collect();
	assert!(values.len() > 40, "{values:?}");
	for value in values {
		let q = format!(
			r#"{{ typeCoverages(filter: {{id: {{equalTo: "type-test-1"}}}}) {{ groupedAggregates(groupBy: [{value}]) {{ keys }} }} }}"#
		);
		p.ok(&format!("keys of {value}"), &q).await;
	}
}

/// F12: a NULL key is `keys: null` and an error at the item, not the string `""`.
#[tokio::test]
async fn f12_null_group_key() {
	let Some(p) = Pair::app() else { return };
	let resp = p
		.same(
			"null key",
			"{ testCollectionBooks { groupedAggregates(groupBy: [COLLECTION_ID]) { keys distinctCount { id } } } }",
		)
		.await;
	let groups = resp["data"]["testCollectionBooks"]["groupedAggregates"].as_array().unwrap();
	assert!(groups.iter().any(|g| g["keys"].is_null()), "{groups:?}");
	assert_eq!(resp["errors"].as_array().map(Vec::len), Some(1), "{resp}");
}

/// F13: every `groupBy` entry has its own key, also when two entries are the same column.
#[tokio::test]
async fn f13_same_column_twice() {
	let Some(p) = Pair::app() else { return };
	let resp = p
		.same(
			"day and hour",
			"{ assetTeleporteds { groupedAggregates(groupBy: [CREATED_AT_TRUNCATED_TO_DAY, CREATED_AT_TRUNCATED_TO_HOUR]) { keys distinctCount { id } } } }",
		)
		.await;
	let first = &data(&resp)["assetTeleporteds"]["groupedAggregates"][0]["keys"];
	assert_ne!(first[0], first[1], "day and hour must differ: {first}");
	p.ok(
		"three variants",
		"{ assetTeleporteds { groupedAggregates(groupBy: [CREATED_AT, CREATED_AT_TRUNCATED_TO_HOUR, CREATED_AT_TRUNCATED_TO_DAY]) { keys } } }",
	)
	.await;
}

/// F17: no `ORDER BY`: the groups come in the order PostgreSQL produces them.
#[tokio::test]
async fn f17_group_order_is_postgres_order() {
	let Some(p) = Pair::app() else { return };
	p.ok_all(&[
		(
			"keys only",
			"{ assetTeleporteds { groupedAggregates(groupBy: [DEST]) { keys sum { blockNumber } } } }",
		),
		(
			"keys only, two groups",
			"{ testAuthorProfiles { groupedAggregates(groupBy: [ID]) { keys } } }",
		),
		(
			"with distinctCount",
			"{ assetTeleporteds { groupedAggregates(groupBy: [DEST]) { keys distinctCount { id } } } }",
		),
	])
	.await;
}

/// F26: `numeric` keys beyond 2^96 (uint256 amounts), NULL groups, timestamp keys, bytea,
/// arrays, enums and uuids, on the `edge` schema.
#[tokio::test]
async fn f26_edge_group_keys_of_every_type() {
	let Some(p) = Pair::edge() else { return };
	for (column, value) in [
		("amount", "AMOUNT"),
		("big", "BIG"),
		("score", "SCORE"),
		("ratio4", "RATIO4"),
		("flag", "FLAG"),
		("createdAt", "CREATED_AT"),
		("createdTz", "CREATED_TZ"),
		("day", "DAY"),
		("meta", "META"),
		("tags", "TAGS"),
		("nums", "NUMS"),
		("status", "STATUS"),
		("kind", "KIND"),
		("uid", "UID"),
		("name", "NAME"),
		("ownerId", "OWNER_ID"),
	] {
		// NULL keys are F12; leave them out so the keys themselves are compared.
		let q = format!(
			"{{ items(filter: {{{column}: {{isNull: false}}}}) {{ groupedAggregates(groupBy: [{value}]) {{ keys sum {{ score }} distinctCount {{ id }} }} }} }}"
		);
		let resp = p.ok(&format!("items by {value}"), &q).await;
		let groups = data(&resp)["items"]["groupedAggregates"].as_array().unwrap().len();
		assert!(groups > 0, "{value}: the filter left nothing to group");
	}
	p.ok_all(&[
		(
			"day, instant and hour of one timestamp",
			"{ items(filter: {createdAt: {isNull: false}}) { groupedAggregates(groupBy: [CREATED_AT_TRUNCATED_TO_DAY, CREATED_AT, CREATED_AT_TRUNCATED_TO_HOUR]) { keys max { score } } } }",
		),
		(
			"timestamptz",
			"{ items(filter: {createdTz: {isNull: false}}) { groupedAggregates(groupBy: [CREATED_TZ_TRUNCATED_TO_HOUR, CREATED_TZ_TRUNCATED_TO_DAY]) { keys max { score } } } }",
		),
		(
			"events by timestamp",
			"{ events(filter: {ts: {isNull: false}}) { groupedAggregates(groupBy: [TS, TS_TRUNCATED_TO_HOUR, TS_TRUNCATED_TO_DAY]) { keys distinctCount { id } } } }",
		),
		(
			"uint256 sums and statistics",
			"{ items { aggregates { sum { amount big score } min { amount big score } max { amount big score } average { amount big score } stddevPopulation { amount big score } varianceSample { amount big score } } } }",
		),
		(
			"reserved words",
			"{ reservedWords(filter: {limit: {isNull: false}}) { aggregates { distinctCount { id type limit offset select desc end table } } groupedAggregates(groupBy: [LIMIT]) { keys distinctCount { id } } } }",
		),
		(
			"events",
			"{ events(filter: {grp: {isNull: false}}) { aggregates { sum { seq grp val } average { seq grp val } stddevSample { val seq } variancePopulation { seq } min { val } max { val } distinctCount { id ts } } groupedAggregates(groupBy: [GRP]) { keys sum { val } max { seq } } } }",
		),
		(
			"owners",
			"{ owners(filter: {name: {isNull: false}}) { aggregates { sum { rank } min { rank } distinctCount { id name } } groupedAggregates(groupBy: [NAME]) { keys sum { rank } } } }",
		),
	])
	.await;
}

// ── F9, F10, F11: having, the enum type name, the group type ─────────────────────────────

/// F9: `having`. Intended difference: `sum`, `min`, `max` and `average` are compared as the numbers
/// they are. TS compares the text it selects, in which `"2154921"` and `"40973454"` are both less
/// than `"5"`, and a sum of 10 is not above 9.
#[tokio::test]
async fn f09_having() {
	let Some(p) = Pair::app() else { return };
	let resp = p
		.same(
			"sum above a number",
			"{ assetTeleporteds { groupedAggregates(groupBy: [DEST], having: {sum: {blockNumber: {greaterThan: 3000000}}}) { keys sum { blockNumber } } } }",
		)
		.await;
	assert_eq!(
		data(&resp)["assetTeleporteds"]["groupedAggregates"].as_array().map(Vec::len),
		Some(1)
	);

	// The sums are 2154921 and 40973454, and the greatest block numbers 2154921 and 2157150.
	let groups =
		|resp: &Value| data(resp)["assetTeleporteds"]["groupedAggregates"].as_array().map(Vec::len);
	for (name, having, theirs, ours) in [
		("sum above 5", "sum: {blockNumber: {greaterThan: 5}}", 0, 2),
		("sum below 5", "sum: {blockNumber: {lessThan: 5}}", 2, 0),
		("max below 22", "max: {blockNumber: {lessThan: 22}}", 2, 0),
		("max below 2157150", "max: {blockNumber: {lessThan: 2157150}}", 1, 1),
		("max at 2157150", "max: {blockNumber: {equalTo: 2157150}}", 1, 1),
	] {
		let query = format!(
			"{{ assetTeleporteds {{ groupedAggregates(groupBy: [DEST], having: {{{having}}}) {{ keys }} }} }}"
		);
		let (ts, rs) = (p.ts.query(&query).await, p.rs.query(&query).await);
		assert_eq!(groups(&ts), Some(theirs), "'{name}' in TS (text): {ts}");
		assert_eq!(groups(&rs), Some(ours), "'{name}': {rs}");
	}

	p.ok_all(&[
		(
			"distinctCount compares as a number",
			"{ assetTeleporteds { groupedAggregates(groupBy: [DEST], having: {distinctCount: {blockNumber: {greaterThan: 5}}}) { keys } } }",
		),
		(
			"AND of two",
			r#"{ assetTeleporteds { groupedAggregates(groupBy: [DEST], having: {AND: [{distinctCount: {blockNumber: {greaterThan: 1}}}, {min: {blockNumber: {lessThan: 3000000}}}]}) { keys } } }"#,
		),
		(
			"OR of two",
			"{ assetTeleporteds { groupedAggregates(groupBy: [DEST], having: {OR: [{min: {blockNumber: {equalTo: 1}}}, {distinctCount: {blockNumber: {equalTo: 2}}}]}) { keys distinctCount { id } } } }",
		),
		(
			"every operator on one value",
			r#"{ assetTeleporteds { groupedAggregates(groupBy: [DEST], having: {variancePopulation: {blockNumber: {greaterThan: 1, greaterThanOrEqualTo: 1, notEqualTo: 0}}}) { keys } } }"#,
		),
		(
			"an empty having filters nothing",
			"{ assetTeleporteds { groupedAggregates(groupBy: [DEST], having: {}) { keys } } }",
		),
		(
			"an empty having needs no groupBy",
			"{ assetTeleporteds { groupedAggregates(groupBy: [], having: {}) { keys } } }",
		),
		(
			"having on a datetime column",
			r#"{ assetTeleporteds { groupedAggregates(groupBy: [DEST], having: {min: {createdAt: {greaterThan: "2024-01-01T00:00:00"}}}) { keys } } }"#,
		),
	])
	.await;

	// A having that filters something needs something to group by.
	p.same_data_and_messages(
		"having without groupBy",
		"{ assetTeleporteds { groupedAggregates(groupBy: [], having: {distinctCount: {blockNumber: {greaterThan: 3}}}) { keys } } }",
	)
	.await;

	let vars = json!({"g": ["DEST"], "h": {"sum": {"blockNumber": {"greaterThan": 3000000}}}});
	assert_parity_vars(
		&p.ts,
		&p.rs,
		"having as a variable",
		"query($g: [AssetTeleportedsGroupBy!]!, $h: AssetTeleportedsHavingInput) { assetTeleporteds { groupedAggregates(groupBy: $g, having: $h) { keys sum { blockNumber } } } }",
		vars,
	)
	.await;
}

/// Intended difference: the groups of `groupedAggregates` come in the order of their keys, by the
/// values grouped on (a number as a number, a date as a date) and not in the order of PostgreSQL's
/// hash aggregate, which the TypeScript service lists and which follows the plan. The other tests
/// compare the groups as a set.
#[tokio::test]
async fn f09_groups_come_in_the_order_of_their_keys() {
	let Some(p) = Pair::app() else { return };
	let keys = |resp: &Value| -> Vec<String> {
		data(resp)["assetTeleporteds"]["groupedAggregates"]
			.as_array()
			.expect("groups")
			.iter()
			.map(|group| group["keys"][0].as_str().expect("a key").to_string())
			.collect()
	};
	for group in ["DEST", "BLOCK_NUMBER"] {
		let query = format!(
			"{{ assetTeleporteds {{ groupedAggregates(groupBy: [{group}]) {{ keys }} }} }}"
		);
		let ours = keys(&p.rs.query(&query).await);
		assert!(ours.len() > 1, "{group}: {ours:?}");
		let mut sorted = ours.clone();
		if group == "BLOCK_NUMBER" {
			// 9 before 10, which their text does not give.
			sorted.sort_by_key(|key| key.parse::<i64>().unwrap());
		} else {
			sorted.sort();
		}
		assert_eq!(ours, sorted, "{group}");
		// The same groups as the TypeScript service has, in whatever order it lists them.
		let mut theirs = keys(&p.ts.query(&query).await);
		theirs.sort_by_key(|key| ours.iter().position(|k| k == key));
		assert_eq!(ours, theirs, "{group}");
	}
}

/// F9 on `edge`: numeric (`BigFloat`) and timestamp operands.
#[tokio::test]
async fn f09_edge_having() {
	let Some(p) = Pair::edge() else { return };
	p.ok_all(&[
		(
			"bigfloat operand",
			r#"{ events(filter: {grp: {isNull: false}}) { groupedAggregates(groupBy: [GRP], having: {sum: {val: {greaterThan: "1"}}}) { keys sum { val } } } }"#,
		),
		(
			"two aggregates",
			r#"{ events(filter: {grp: {isNull: false}}) { groupedAggregates(groupBy: [GRP], having: {distinctCount: {seq: {greaterThanOrEqualTo: 2}}, OR: [{stddevPopulation: {val: {greaterThan: "0.5"}}}, {average: {seq: {lessThan: 100}}}]}) { keys distinctCount { id } } } }"#,
		),
		(
			"timestamp operand",
			r#"{ events(filter: {grp: {isNull: false}}) { groupedAggregates(groupBy: [GRP], having: {min: {ts: {greaterThan: "2020-01-01T00:00:00"}}}) { keys } } }"#,
		),
		(
			"min below a number",
			"{ events(filter: {grp: {isNull: false}}) { groupedAggregates(groupBy: [GRP], having: {min: {seq: {lessThan: 9}}}) { keys min { seq } } } }",
		),
	])
	.await;
	let vars = json!({"g": ["GRP"], "h": {"sum": {"seq": {"greaterThan": 1}}}});
	assert_parity_vars(
		&p.ts,
		&p.rs,
		"having as a variable",
		"query($g: [EventsGroupBy!]!, $h: EventsHavingInput) { events(filter: {grp: {isNull: false}}) { groupedAggregates(groupBy: $g, having: $h) { keys sum { seq } } } }",
		vars,
	)
	.await;
}

/// F10: `groupBy` as a variable is typed `[{Plural}GroupBy!]!`.
#[tokio::test]
async fn f10_group_by_enum_type_name() {
	let Some(p) = Pair::app() else { return };
	assert_parity_vars(
		&p.ts,
		&p.rs,
		"groupBy variable",
		"query($g: [AssetTeleportedsGroupBy!]!) { assetTeleporteds { groupedAggregates(groupBy: $g) { keys sum { blockNumber } } } }",
		json!({"g": ["DEST"]}),
	)
	.await;
	// A table whose name is not plural keeps it.
	let resp = assert_parity_vars(
		&p.ts,
		&p.rs,
		"singular table",
		"query($g: [TypeCoverageGroupBy!]!) { typeCoverages(filter: {id: {equalTo: \"type-test-1\"}}) { groupedAggregates(groupBy: $g) { keys } } }",
		json!({"g": ["COL_INT4"]}),
	)
	.await;
	assert!(!has_graphql_errors(&resp), "{resp}");
}

/// F11: a group is an `{Entity}Aggregates`, so one fragment serves `aggregates` and a group.
#[tokio::test]
async fn f11_group_items_are_the_aggregates_type() {
	let Some(p) = Pair::app() else { return };
	let resp = p
		.same(
			"shared fragment and __typename",
			"fragment G on AssetTeleportedAggregates { sum { blockNumber } } { assetTeleporteds { aggregates { ...G } groupedAggregates(groupBy: [DEST]) { __typename keys ...G ... on AssetTeleportedAggregates { max { blockNumber } } } } }",
		)
		.await;
	assert_eq!(
		data(&resp)["assetTeleporteds"]["groupedAggregates"][0]["__typename"],
		json!("AssetTeleportedAggregates")
	);
}

// ── F14, F19, F20, F21: what is selected, what exists, what is refused ─────────────────

/// F14: only the selected columns are counted: a `json` column elsewhere in the table must
/// not fail `distinctCount { id }`.
#[tokio::test]
async fn f14_only_selected_columns_are_computed() {
	let Some(p) = Pair::app() else { return };
	let resp = p
		.same(
			"distinctCount of one column",
			"{ typeCoverages { aggregates { distinctCount { id } } } }",
		)
		.await;
	assert_eq!(data(&resp)["typeCoverages"]["aggregates"]["distinctCount"], json!({"id": "2"}));
	p.ok(
		"in a group",
		r#"{ typeCoverages(filter: {id: {equalTo: "type-test-1"}}) { groupedAggregates(groupBy: [COL_INT4]) { keys distinctCount { id } } } }"#,
	)
	.await;
	// Skipped fields are not computed either.
	p.ok(
		"@skip",
		"{ typeCoverages { aggregates { distinctCount { id colJson @skip(if: true) } } } }",
	)
	.await;
}

/// F19: `keys` on `aggregates`, `oid` columns. The reference also offers `_id` and `_blockRange`
/// under `distinctCount`, which are hidden columns: this service does not.
#[tokio::test]
async fn f19_fields_ts_has() {
	let Some(p) = Pair::app() else { return };
	let resp = p
		.same("keys", "{ testBooks { aggregates { distinctCount { id } keys } } }")
		.await;
	assert!(data(&resp)["testBooks"]["aggregates"]["keys"].is_null());
	let hidden = "{ testBooks { aggregates { distinctCount { _id _blockRange id } keys } } }";
	assert!(!has_graphql_errors(&p.ts.query(hidden).await), "the reference answers it");
	assert!(has_graphql_errors(&p.rs.query(hidden).await), "a hidden column was accepted");
	p.ok("oid", "{ typeCoverages { aggregates { min { colOid } max { colOid } } } }")
		.await;
}

/// F20: `groupBy` is required, and a unique column cannot be grouped by.
#[tokio::test]
async fn f20_what_ts_rejects() {
	let Some(p) = Pair::app() else { return };
	p.same_all(&[
		("groupBy omitted", "{ assetTeleporteds { groupedAggregates { keys } } }"),
		("groupBy null", "{ assetTeleporteds { groupedAggregates(groupBy: null) { keys } } }"),
		("unique id", "{ testAuthors { groupedAggregates(groupBy: [ID]) { keys } } }"),
		(
			"unique foreign key",
			"{ testAuthorProfiles { groupedAggregates(groupBy: [AUTHOR_ID]) { keys } } }",
		),
		(
			"unique id of a collection",
			"{ testCollections { groupedAggregates(groupBy: [ID]) { keys } } }",
		),
	])
	.await;
	// A column that is only unique with its history is fine.
	p.same(
		"id of a historical table",
		"{ testBooks { groupedAggregates(groupBy: [ID]) { keys } } }",
	)
	.await;
}

/// PostGraphile computes the aggregates in the root field's one statement, so a database error
/// in them fails the root field: it is `null`, the error has its path and PostgreSQL's message.
#[tokio::test]
async fn a_failing_aggregate_fails_the_root_field() {
	let Some(p) = Pair::app() else { return };
	for (name, gql) in [
		("avg of oid", "{ typeCoverages { nodes { id } aggregates { average { colOid } } } }"),
		("group by json", "{ typeCoverages { groupedAggregates(groupBy: [COL_JSON]) { keys } } }"),
		(
			"the sibling root field still answers",
			"{ a: testAuthors(first: 1) { totalCount } b: typeCoverages { aggregates { sum { colOid } } } }",
		),
	] {
		let resp = p.same(name, gql).await;
		assert!(has_graphql_errors(&resp), "'{name}' must fail: {resp}");
		// The groups are ordered by their values, so a type with no ordering operator fails there,
		// where TS fails on the equality of its `GROUP BY`: PostgreSQL says so in other words.
		if name == "group by json" {
			let theirs = p.ts.query(gql).await;
			assert_eq!(
				theirs["errors"][0]["message"],
				"could not identify an equality operator for type json"
			);
			assert_eq!(
				resp["errors"][0]["message"],
				"could not identify an ordering operator for type json"
			);
			continue;
		}
		p.same_data_and_messages(name, gql).await;
	}
}

/// F21: `groupBy` is resolved through the real column name, so camelCase columns work.
#[tokio::test]
async fn f21_camel_case_column_group_by() {
	let Some(p) = Pair::app() else { return };
	p.ok_all(&[
		(
			"camelCase column",
			"{ _globals { groupedAggregates(groupBy: [REWIND_TIMESTAMP]) { keys } } }",
		),
		(
			"truncated camelCase column",
			"{ _globals { groupedAggregates(groupBy: [CREATED_AT_TRUNCATED_TO_DAY, UPDATED_AT]) { keys distinctCount { chainId } } } }",
		),
	])
	.await;
}

// ── The schema ────────────────────────────────────────────────────────────────────────

const INTROSPECTION: &str = r#"{ __schema { types { kind name
	fields(includeDeprecated: true) { name deprecationReason type { ...T } args { name type { ...T } } }
	inputFields { name type { ...T } } enumValues { name } } } }
	fragment T on __Type { kind name ofType { kind name ofType { kind name ofType { kind name ofType { kind name } } } } }"#;

fn type_str(t: &Value) -> String {
	match t["kind"].as_str() {
		Some("NON_NULL") => format!("{}!", type_str(&t["ofType"])),
		Some("LIST") => format!("[{}]", type_str(&t["ofType"])),
		_ => t["name"].as_str().unwrap_or("?").to_string(),
	}
}

fn is_aggregate_type(name: &str) -> bool {
	name.ends_with("Aggregates") ||
		name.ends_with("GroupBy") ||
		name.ends_with("HavingInput") ||
		(name.contains("Having") && name.ends_with("Input")) ||
		(name.starts_with("Having") && name.ends_with("Filter"))
}

/// The fields the reference offers of a column the schema hides (`_id` and `_block_range` of every
/// historical table, the columns tagged `@omit` of the fixtures), which this service does not:
/// `ACCEPTED` in `parity_schema.rs`, and `tests/test_hidden.rs` for what is offered instead.
const HIDDEN_FIELDS: [&str; 8] = [
	"_id",
	"_blockRange",
	"secret",
	"secretAmount",
	"secretLevel",
	"secretSeen",
	"secretNote",
	"secretWeight",
];

/// What a type looks like to a client, minus the Rust-only `aggregates { count }` and the fields of
/// hidden columns.
fn describe(t: &Value) -> Value {
	let fields = |key: &str| -> Value {
		json!(t[key].as_array().map(|fields| {
			fields
				.iter()
				.filter(|f| f["name"] != "count")
				.filter(|f| !HIDDEN_FIELDS.iter().any(|hidden| f["name"] == *hidden))
				.map(|f| {
					let args: Vec<Value> = f["args"]
						.as_array()
						.map(|a| {
							a.iter().map(|a| json!([a["name"], type_str(&a["type"])])).collect()
						})
						.unwrap_or_default();
					json!([f["name"], type_str(&f["type"]), args, f["deprecationReason"]])
				})
				.collect::<Vec<_>>()
		}))
	};
	let values: Value = json!(
		t["enumValues"]
			.as_array()
			.map(|v| v.iter().map(|v| v["name"].clone()).collect::<Vec<_>>())
	);
	json!({"kind": t["kind"], "fields": fields("fields"), "inputFields": fields("inputFields"), "enumValues": values})
}

/// Every aggregate type (containers, per-aggregate types, `groupBy` enums, `having` inputs
/// and filters) and the two aggregate fields of every connection, as TS declares them:
/// names, order, types, nullability, arguments (F3, F7, F9, F10, F11, F19, F20).
async fn compare_schema(p: &Pair, only_prefixes: &[&str]) {
	let types = |resp: Value| -> std::collections::BTreeMap<String, Value> {
		data(&resp)["__schema"]["types"]
			.as_array()
			.unwrap()
			.iter()
			.map(|t| (t["name"].as_str().unwrap().to_string(), t.clone()))
			.collect()
	};
	let (ts, rs) = (types(p.ts.query(INTROSPECTION).await), types(p.rs.query(INTROSPECTION).await));
	let wanted =
		|name: &str| only_prefixes.is_empty() || only_prefixes.iter().any(|p| name.starts_with(p));

	let mut compared = 0;
	for (name, ts_type) in &ts {
		let (ts_desc, rs_desc) = if is_aggregate_type(name) && wanted(name) {
			let Some(rs_type) = rs.get(name) else { panic!("Rust has no type {name}") };
			(describe(ts_type), describe(rs_type))
		} else if name.ends_with("Connection") && wanted(name) {
			let only_aggregates = |t: &Value| {
				let mut d = describe(t);
				d["fields"] = json!(d["fields"].as_array().map(|f| {
					f.iter()
						.filter(|f| f[0] == "aggregates" || f[0] == "groupedAggregates")
						.cloned()
						.collect::<Vec<_>>()
				}));
				d
			};
			let Some(rs_type) = rs.get(name) else { continue };
			(only_aggregates(ts_type), only_aggregates(rs_type))
		} else {
			continue;
		};
		assert_eq!(ts_desc, rs_desc, "type {name} differs");
		compared += 1;
	}
	assert!(compared > 20, "only {compared} types compared");
}

#[tokio::test]
async fn aggregate_types_match_ts_schema() {
	let Some(p) = Pair::app() else { return };
	compare_schema(&p, &[]).await;
}

#[tokio::test]
async fn edge_aggregate_types_match_ts_schema() {
	let Some(p) = Pair::edge() else { return };
	compare_schema(&p, &[]).await;
}
