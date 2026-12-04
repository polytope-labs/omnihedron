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

//! Value serialisation, the PostgreSQL → GraphQL type mapping and `_metadata`, compared with the
//! TypeScript service value by value (strict: row order and JSON types count).
//!
//! Needs the `app` pair and the `edge` pair, with `tests/fixtures/edge_values.sql` loaded into
//! `edge` (the `value_rows` table).
//!
//! Known differences, left out of the comparisons below:
//! - a list item that is `null` where the item type is an enum or an object (`Interval`, `Point`,
//!   `…Range`): async-graphql's dynamic executor cannot return one;
//! - integers beyond 2^53 inside `json`/`jsonb`: JavaScript rounds them, this service keeps every
//!   digit.

#[allow(unused)]
mod common;
use std::collections::BTreeMap;

use common::*;
use serde_json::{Value, json};

struct Pair {
	ts: TestClient,
	rust: TestClient,
}

fn app() -> Option<Pair> {
	services_available()
		.then(|| Pair { ts: TestClient::new(&ts_url()), rust: TestClient::new(&rust_url()) })
}

fn edge() -> Option<Pair> {
	edge_services_available().then(|| Pair {
		ts: TestClient::new(&edge_ts_url()),
		rust: TestClient::new(&edge_rust_url()),
	})
}

impl Pair {
	async fn same(&self, name: &str, gql: &str) -> Value {
		assert_parity(&self.ts, &self.rust, name, gql).await
	}
}

// ── F1, U1, U4: dates and times ──────────────────────────────────────────────

#[tokio::test]
async fn f1_timestamp_keeps_fractional_seconds() {
	if let Some(app) = app() {
		let resp = app
			.same("requests.createdAt", "{ requests(orderBy: ID_ASC) { nodes { id createdAt } } }")
			.await;
		assert!(
			resp.pointer("/data/requests/nodes")
				.and_then(Value::as_array)
				.is_some_and(|rows| rows
					.iter()
					.any(|r| r["createdAt"].as_str().is_some_and(|s| s.contains('.')))),
			"the fixture has timestamps with a fraction"
		);
	}
	if let Some(edge) = edge() {
		edge.same(
			"items.createdAt",
			"{ items(orderBy: ID_ASC) { nodes { id createdAt createdTz day } } }",
		)
		.await;
	}
}

#[tokio::test]
async fn u1_u2_u4_times_and_special_dates() {
	let Some(edge) = edge() else { return };
	// `.5` is not padded, `timetz` keeps its offset, `24:00:00`, `infinity` and BC dates are
	// PostgreSQL's text.
	let resp = edge
		.same(
			"valueRows temporal",
			"{ valueRows(orderBy: ID_ASC) { nodes { id cTimetz cTime cTs cTstz cDate aTimetz aDate aTstz aTs } } }",
		)
		.await;
	let first = &resp["data"]["valueRows"]["nodes"][0];
	assert_eq!(first["cTstz"], "2024-01-15T10:30:00.5+00:00");
	assert_eq!(first["cTime"], "14:30:00.5");
	assert_eq!(first["cTimetz"], "14:30:00+02");
	assert_eq!(first["aDate"], json!(["2024-01-15", "0044-03-15 BC"]));
	let special = &resp["data"]["valueRows"]["nodes"][1];
	assert_eq!(special["cTs"], "infinity");
	assert_eq!(special["cTstz"], "-infinity");
}

// ── F2, U5: numbers ──────────────────────────────────────────────────────────

#[tokio::test]
async fn f2_numeric_is_exact() {
	let Some(edge) = edge() else { return };
	edge.same(
		"items.amount",
		r#"{ items(orderBy: ID_ASC, filter: {id: {in: ["i-03","i-04","i-06"]}}) { nodes { id amount } } }"#,
	)
	.await;
	// A NOT NULL numeric above 2^96, `NaN`, a negative with 36 decimals, and arrays of numerics.
	let resp = edge
		.same(
			"valueRows numerics",
			"{ valueRows(orderBy: ID_ASC) { nodes { id huge amount aNum } } }",
		)
		.await;
	assert_eq!(
		resp["data"]["valueRows"]["nodes"][0]["huge"],
		"115792089237316195423570985008687907853269984665640564039457584007913129639935"
	);
	assert_eq!(resp["data"]["valueRows"]["nodes"][1]["amount"], "NaN");
}

#[tokio::test]
async fn f19_f24_f26_floats() {
	if let Some(app) = app() {
		app.same(
			"typeCoverages floats",
			"{ typeCoverages(orderBy: ID_ASC) { nodes { id colFloat4 colFloat8 colFloat4Arr colFloat8Arr } } }",
		)
		.await;
	}
	let Some(edge) = edge() else { return };
	// `real` is not widened, whole numbers print without `.0`, `1e21` and `1e-7` keep their form.
	edge.same(
		"items.ratio",
		r#"{ items(orderBy: ID_ASC, filter: {id: {in: ["i-01","i-02","i-06","i-07","i-08","i-09","i-11"]}}) { nodes { id ratio ratio4 } } }"#,
	)
	.await;
	// `NaN` and `±Infinity` are errors on the field, which is `null`.
	let resp = edge
		.same(
			"items.ratio NaN",
			r#"{ items(orderBy: ID_ASC, filter: {id: {in: ["i-03","i-04","i-05"]}}) { nodes { id ratio ratio4 } } }"#,
		)
		.await;
	assert_eq!(resp["errors"].as_array().map(Vec::len), Some(6));
	assert_eq!(resp["data"]["items"]["nodes"][0]["ratio"], Value::Null);
}

#[tokio::test]
async fn u5_money_and_other_types() {
	let Some(edge) = edge() else { return };
	let resp = edge
		.same(
			"valueRows misc",
			"{ valueRows(orderBy: ID_ASC) { nodes { id cMoney aMoney cOid aOid cChar aChar cRegclass cXml cTsv cBox cLine cLseg cPath cPolygon cCircle } } }",
		)
		.await;
	let first = &resp["data"]["valueRows"]["nodes"][0];
	assert_eq!(first["cMoney"], json!(12.34));
	assert_eq!(first["cOid"], "12345");
	assert_eq!(first["cChar"], "A");
	assert_eq!(first["cBox"], "(3,4),(0,0)");
}

// ── F4, F7: bytea and arrays ─────────────────────────────────────────────────

#[tokio::test]
async fn f4_bytea_keeps_its_prefix() {
	if let Some(app) = app() {
		let resp = app
			.same(
				"typeCoverages bytea",
				"{ typeCoverages(orderBy: ID_ASC) { nodes { id colBytea colByteaArr } } }",
			)
			.await;
		assert_eq!(resp["data"]["typeCoverages"]["nodes"][0]["colBytea"], "\\xdeadbeef");
	}
	if let Some(edge) = edge() {
		edge.same("items.data", "{ items(orderBy: ID_ASC) { nodes { id data } } }")
			.await;
		edge.same(
			"valueRows bytea",
			"{ valueRows(orderBy: ID_ASC) { nodes { id cBytea aBytea } } }",
		)
		.await;
	}
}

#[tokio::test]
async fn f7_arrays_keep_null_elements() {
	let Some(edge) = edge() else { return };
	let resp = edge
		.same(
			"items arrays",
			r#"{ items(orderBy: ID_ASC, filter: {id: {in: ["i-01","i-02","i-03","i-05"]}}) { nodes { id tags nums } } }"#,
		)
		.await;
	assert_eq!(resp["data"]["items"]["nodes"][2]["tags"], json!(["a,b", "c d", "e\"f", null]));
	assert_eq!(resp["data"]["items"]["nodes"][3]["tags"], json!([null]));
}

#[tokio::test]
async fn arrays_of_every_element_type() {
	if let Some(app) = app() {
		app.same(
			"typeCoverages arrays",
			"{ typeCoverages(orderBy: ID_ASC) { nodes { id colBoolArr colInt2Arr colInt4Arr colInt8Arr colFloat4Arr colFloat8Arr colTextArr colNumericArr colUuidArr colTimestampArr colTimestamptzArr colDateArr colTimeArr colJsonbArr colByteaArr colInetArr colMacaddrArr } } }",
		)
		.await;
	}
	let Some(edge) = edge() else { return };
	// Two-dimensional arrays are flattened; `interval[]`, `point[]`, `money[]`, `oid[]`,
	// `timetz[]`, `cidr[]`, `bit[]`, `"char"[]`, `real[]`, `json[]` and `inet[]` are lists.
	edge.same(
		"valueRows arrays",
		"{ valueRows(orderBy: ID_ASC, filter: {id: {in: [\"vr-01\", \"vr-03\", \"vr-04\"]}}) { nodes { id aIntGrid aTextGrid aMoney aOid aTimetz aCidr aBit aChar aFloat4 aJson aBool aUuid aInet aState aInterval aPoint aRange } } }",
	)
	.await;
}

// ── F16, F17, F23, F25, F41: composite and unmapped types ────────────────────

#[tokio::test]
async fn f16_null_interval_and_point_are_null() {
	if let Some(app) = app() {
		let resp = app
			.same(
				"typeCoverage null interval",
				r#"{ typeCoverage(id: "type-test-null") { colInterval { years months days hours minutes seconds } colPoint { x y } colBox colOid colCidr } }"#,
			)
			.await;
		assert_eq!(resp["data"]["typeCoverage"]["colInterval"], Value::Null);
		assert_eq!(resp["data"]["typeCoverage"]["colPoint"], Value::Null);
	}
	if let Some(edge) = edge() {
		let resp = edge
			.same(
				"valueRows interval point",
				"{ valueRows(orderBy: ID_ASC) { nodes { id cInterval { seconds minutes hours days months years } cPoint { x y } } } }",
			)
			.await;
		let nodes = &resp["data"]["valueRows"]["nodes"];
		assert_eq!(nodes[0]["cInterval"]["seconds"], json!(6.5));
		assert_eq!(nodes[1]["cInterval"]["seconds"], json!(-4.5));
		assert_eq!(nodes[2]["cInterval"], Value::Null);
	}
}

#[tokio::test]
async fn f23_f41_types_without_a_mapping_are_text() {
	if let Some(app) = app() {
		app.same(
			"typeCoverage text types",
			r#"{ typeCoverage(id: "type-test-1") { colBox colOid colCidr colMacaddr colInet } testBooks(orderBy: ID_ASC) { nodes { id _tsv } } }"#,
		)
		.await;
	}
	if let Some(edge) = edge() {
		edge.same(
			"valueRows network",
			"{ valueRows(orderBy: ID_ASC) { nodes { id cInet cCidr cMac cMac8 aCidr aInet } } }",
		)
		.await;
	}
}

#[tokio::test]
async fn f25_json_columns() {
	let Some(edge) = edge() else { return };
	// Key order of `json`, `1.0` as `1`. (`i-08` holds an integer beyond 2^53, which this service
	// does not round.)
	edge.same(
		"items json",
		r#"{ items(orderBy: ID_ASC, filter: {id: {notIn: ["i-08"]}}) { nodes { id meta metaJson } } }"#,
	)
	.await;
	let resp = edge
		.rust
		.query(r#"{ items(filter: {id: {equalTo: "i-08"}}) { nodes { metaJson } } }"#)
		.await;
	let text = serde_json::to_string(&resp["data"]["items"]["nodes"][0]["metaJson"]).unwrap();
	assert!(text.contains("\"n\":12345678901234567890"), "{text}");
}

#[tokio::test]
async fn ranges_are_bound_objects() {
	let Some(edge) = edge() else { return };
	let bounds = "start { value inclusive } end { value inclusive }";
	let resp = edge
		.same(
			"valueRows ranges",
			&format!(
				"{{ valueRows(orderBy: ID_ASC) {{ nodes {{ id rInt {{ {bounds} }} rBig {{ {bounds} }} rNum {{ {bounds} }} rTs {{ {bounds} }} rTstz {{ {bounds} }} rDate {{ {bounds} }} }} }} }}"
			),
		)
		.await;
	let first = &resp["data"]["valueRows"]["nodes"][0];
	assert_eq!(first["rInt"]["start"], json!({"value": 1, "inclusive": true}));
	assert_eq!(first["rBig"]["end"], Value::Null);
	// `empty` has no bounds.
	assert_eq!(resp["data"]["valueRows"]["nodes"][1]["rInt"], json!({"start": null, "end": null}));
}

// ── the type mapping ─────────────────────────────────────────────────────────

fn type_str(t: &Value) -> String {
	match t["kind"].as_str() {
		Some("NON_NULL") => format!("{}!", type_str(&t["ofType"])),
		Some("LIST") => format!("[{}]", type_str(&t["ofType"])),
		_ => t["name"].as_str().unwrap_or("?").to_string(),
	}
}

const TYPE_QUERY: &str = r#"query($n: String!) { __type(name: $n) { fields { name args { name } type { kind name ofType { kind name ofType { kind name ofType { kind name } } } } } } }"#;

/// `field name → type` of the fields of `type_name` that take no arguments.
async fn field_types(client: &TestClient, type_name: &str) -> BTreeMap<String, String> {
	let resp = client.query_vars(TYPE_QUERY, json!({"n": type_name})).await;
	resp["data"]["__type"]["fields"]
		.as_array()
		.unwrap_or_else(|| panic!("no type {type_name}: {resp}"))
		.iter()
		.filter(|f| f["args"].as_array().is_some_and(Vec::is_empty))
		.map(|f| (f["name"].as_str().unwrap().to_string(), type_str(&f["type"])))
		.collect()
}

async fn assert_same_field_types(pair: &Pair, type_name: &str) {
	let mut ts = field_types(&pair.ts, type_name).await;
	let mut rust = field_types(&pair.rust, type_name).await;
	// The TypeScript service gives `Item.data` a `distinct` argument, because the schema also has
	// a table called `data` (`PgDistinctPlugin` matches by name); it is no longer a field
	// without arguments there. Its type is covered by the value comparison.
	for fields in [&mut ts, &mut rust] {
		fields.remove("data");
	}
	assert_eq!(ts, rust, "fields of {type_name}");
}

#[tokio::test]
async fn column_types_match_typescript() {
	if let Some(app) = app() {
		for name in
			["TypeCoverage", "Interval", "Point", "_Metadata", "_Metadatas", "TableEstimate"]
		{
			assert_same_field_types(&app, name).await;
		}
	}
	if let Some(edge) = edge() {
		for name in ["Item", "ValueRow", "IntRange", "BigIntRange", "DatetimeRange", "DateRange"] {
			assert_same_field_types(&edge, name).await;
		}
		assert_same_field_types(&edge, "BigFloatRange").await;
	}
}

// ── `_metadata` and `_metadatas` ─────────────────────────────────────────────

const META_FIELDS: &str = "lastProcessedHeight lastProcessedTimestamp targetHeight chain specName genesisHash startHeight indexerHealthy indexerNodeVersion dynamicDatasources evmChainId deployments lastFinalizedVerifiedHeight unfinalizedBlocks lastCreatedPoiHeight latestSyncedPoiHeight dbSize rowCountEstimate { table estimate }";

/// `rowCountEstimate` lists every table of the schema in the reference service: the metadata
/// tables and the one tagged `@omit` (`edge.naming_hidden`) too. This service lists the tables the
/// schema exposes, so those entries are left out of the reference's answer.
fn only_exposed_tables(resp: &mut Value) {
	match resp {
		Value::Object(map) =>
			for (key, value) in map.iter_mut() {
				match (key.as_str(), value) {
					("rowCountEstimate", Value::Array(estimates)) => estimates.retain(|e| {
						let table = e["table"].as_str().unwrap_or_default();
						!table.starts_with("_metadata") && table != "naming_hidden"
					}),
					(_, value) => only_exposed_tables(value),
				}
			},
		Value::Array(items) => items.iter_mut().for_each(only_exposed_tables),
		_ => {},
	}
}

/// The same answer from both services, apart from the version of the query service.
async fn same_metadata(pair: &Pair, name: &str, gql: &str) -> Value {
	let (mut ts, mut rust) = (pair.ts.query(gql).await, pair.rust.query(gql).await);
	for resp in [&mut ts, &mut rust] {
		strip_field(resp, "queryNodeVersion");
	}
	only_exposed_tables(&mut ts);
	assert_same(name, &ts, &rust);
	rust
}

#[tokio::test]
async fn f31_f36_metadata_matches_typescript() {
	for pair in [app(), edge()].into_iter().flatten() {
		// Intended difference: without a `chainId` this service reads the first metadata table by
		// name, whichever way the absence is written. The TypeScript service reads the first one
		// PostgreSQL lists, in an order nothing promises, so with a table for each chain the two
		// can answer for different chains. The table that is read is the one of the chain it
		// names, and that chain's table reads the same in both.
		let query = format!("{{ _metadata {{ {META_FIELDS} }} }}");
		let default = pair.rust.query(&query).await;
		assert!(!has_graphql_errors(&default), "{default}");
		for (name, query) in [
			("empty chainId", format!(r#"{{ _metadata(chainId: "") {{ {META_FIELDS} }} }}"#)),
			("null chainId", format!("{{ _metadata(chainId: null) {{ {META_FIELDS} }} }}")),
		] {
			assert_eq!(pair.rust.query(&query).await, default, "{name}");
		}
		let (mut theirs, mut ours) = (pair.ts.query(&query).await, default.clone());
		for resp in [&mut theirs, &mut ours] {
			strip_field(resp, "queryNodeVersion");
		}
		only_exposed_tables(&mut theirs);
		if theirs["data"] != ours["data"] {
			let ids = pair.rust.query("{ _metadata { genesisHash evmChainId } }").await;
			let id = ["genesisHash", "evmChainId"]
				.iter()
				.find_map(|key| ids["data"]["_metadata"][key].as_str())
				.expect("the default table names its chain")
				.to_string();
			let named = format!(
				"{{ _metadata(chainId: {}) {{ {META_FIELDS} }} }}",
				serde_json::to_string(&id).unwrap()
			);
			let named = same_metadata(&pair, "the default table, by its chain", &named).await;
			assert_eq!(ours, named, "the default is the table of {id}");
		}
		same_metadata(
			&pair,
			"_metadatas",
			&format!("{{ _metadatas {{ totalCount nodes {{ {META_FIELDS} }} }} }}"),
		)
		.await;
		same_metadata(&pair, "_metadatas totalCount", "{ _metadatas { totalCount } }").await;

		// Every chain, by genesis hash (a Substrate chain) and by chain id (an EVM chain).
		let chains = pair
			.ts
			.query("{ _metadatas { nodes { genesisHash evmChainId } } }")
			.await["data"]["_metadatas"]["nodes"]
			.clone();
		for node in chains.as_array().unwrap() {
			for key in ["genesisHash", "evmChainId"] {
				if let Some(id) = node[key].as_str() {
					let q = format!(
						"{{ _metadata(chainId: {}) {{ {META_FIELDS} }} }}",
						serde_json::to_string(id).unwrap()
					);
					same_metadata(&pair, &format!("_metadata({id})"), &q).await;
				}
			}
		}
	}
}

#[tokio::test]
async fn f31_unknown_chain_id_is_an_error() {
	for pair in [app(), edge()].into_iter().flatten() {
		let resp = same_metadata(
			&pair,
			"_metadata unknown chain",
			r#"{ _metadata(chainId: "does-not-exist") { chain } }"#,
		)
		.await;
		assert_eq!(resp["data"]["_metadata"], Value::Null);
		assert!(has_graphql_errors(&resp));
	}
}

/// A chain is looked up by its id, never by the `chain` name its table holds. This service also
/// reads the tables Omniplex names after its own hash of that name; no SubQuery table has such a
/// name, so on these SubQuery layouts every name must get TypeScript's answer, which for a
/// Substrate chain's name is an error.
#[tokio::test]
async fn a_chain_name_is_not_a_chain_id_on_a_subquery_database() {
	for pair in [app(), edge()].into_iter().flatten() {
		let nodes = pair.ts.query("{ _metadatas { nodes { chain } } }").await["data"]["_metadatas"]
			["nodes"]
			.clone();
		let names: Vec<&str> = nodes
			.as_array()
			.unwrap()
			.iter()
			.filter_map(|node| node["chain"].as_str())
			.collect();
		assert!(!names.is_empty(), "the fixture names its chains");
		for name in names {
			let gql = format!(
				"{{ _metadata(chainId: {}) {{ chain lastProcessedHeight }} }}",
				serde_json::to_string(name).unwrap()
			);
			same_metadata(&pair, &format!("_metadata(chainId: {name:?})"), &gql).await;
		}
	}
}

#[tokio::test]
async fn f36_fields_that_only_this_service_had_are_gone() {
	let Some(app) = app() else { return };
	for gql in ["{ _metadata { historicalStateEnabled } }", "{ _metadatas { edges { cursor } } }"] {
		assert!(has_graphql_errors(&app.ts.query(gql).await), "TS accepts {gql}");
		assert!(has_graphql_errors(&app.rust.query(gql).await), "Rust accepts {gql}");
	}
}

/// TypeScript reads the selection straight off the field, so a field reached through a fragment is
/// missed there (`rowCountEstimate` is `null`). This service reads it wherever it is selected.
#[tokio::test]
async fn f36_row_count_estimate_through_a_fragment() {
	let Some(app) = app() else { return };
	let gql = "fragment M on _Metadata { rowCountEstimate { table } } { _metadata { ...M } }";
	let resp = app.rust.query(gql).await;
	assert!(
		resp["data"]["_metadata"]["rowCountEstimate"]
			.as_array()
			.is_some_and(|l| !l.is_empty()),
		"{resp}"
	);
}

// ── the historical argument name ─────────────────────────────────────────────

async fn root_field_args(client: &TestClient, field: &str) -> Vec<String> {
	let resp = client
		.query("{ __type(name: \"Query\") { fields { name args { name } } } }")
		.await;
	resp["data"]["__type"]["fields"]
		.as_array()
		.unwrap()
		.iter()
		.find(|f| f["name"] == field)
		.unwrap_or_else(|| panic!("no root field {field}"))["args"]
		.as_array()
		.unwrap()
		.iter()
		.map(|a| a["name"].as_str().unwrap().to_string())
		.collect()
}

#[tokio::test]
async fn historical_argument_follows_the_multi_chain_metadata() {
	// The `app` project keeps one metadata table per chain, with history by timestamp.
	if let Some(app) = app() {
		assert!(root_field_args(&app.ts, "testBooks").await.contains(&"timestamp".to_string()));
		assert!(root_field_args(&app.rust, "testBooks").await.contains(&"timestamp".to_string()));
	}
	// The `edge` project has one `_metadata` table, with history by block height.
	if let Some(edge) = edge() {
		assert!(root_field_args(&edge.ts, "items").await.contains(&"blockHeight".to_string()));
		assert!(root_field_args(&edge.rust, "items").await.contains(&"blockHeight".to_string()));
	}
}
