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

//! Naming parity: GraphQL names, how the database is read, single-record lookups and node ids.
//!
//! Every test sends the same request to the TypeScript reference and to this service and requires
//! the same answer. The `edge` tests need `tests/fixtures/edge.sql` and
//! `tests/fixtures/edge_naming.sql` (its `naming_*` tables); the `app` tests the main fixture.

#[allow(unused)]
mod common;
use std::collections::BTreeSet;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use common::*;
use serde_json::{Value, json};

fn app_clients() -> Option<(TestClient, TestClient)> {
	services_available().then(|| (TestClient::new(&ts_url()), TestClient::new(&rust_url())))
}

fn edge_clients() -> Option<(TestClient, TestClient)> {
	edge_services_available()
		.then(|| (TestClient::new(&edge_ts_url()), TestClient::new(&edge_rust_url())))
}

/// `nodeId` of a row: `base64(JSON.stringify([alias, ...key]))`.
fn node_id(parts: Value) -> String {
	STANDARD.encode(parts.to_string())
}

/// Send each query to both services and require identical answers.
async fn parity_all(ts: &TestClient, rust: &TestClient, queries: &[(&str, String)]) {
	for (name, query) in queries {
		assert_parity(ts, rust, name, query).await;
	}
}

const TYPE_QUERY: &str = r#"query($name: String!) { __type(name: $name) { kind name
  fields(includeDeprecated: true) { name isDeprecated deprecationReason args { name defaultValue type { kind name ofType { kind name ofType { kind name } } } } type { kind name ofType { kind name ofType { kind name } } } }
  enumValues { name } possibleTypes { name } interfaces { name } } }"#;

async fn type_info(client: &TestClient, name: &str) -> Value {
	client.query_vars(TYPE_QUERY, json!({ "name": name })).await["data"]["__type"].clone()
}

/// The names of a list of objects (`fields`, `enumValues`, `possibleTypes`), sorted.
fn names(type_info: &Value, key: &str) -> BTreeSet<String> {
	type_info[key]
		.as_array()
		.map(|items| items.iter().filter_map(|i| i["name"].as_str().map(str::to_string)).collect())
		.unwrap_or_default()
}

// ── 4.2 Pluralisation, F3 ────────────────────────────────────────────────────

/// Entity, single-record, connection and connection-type names of the irregular tables of `edge`.
#[tokio::test]
async fn irregular_table_names() {
	let Some((ts, rust)) = edge_clients() else { return };
	let tables = [
		("address", "addresses"),
		("person", "people"),
		("child", "children"),
		("datum", "data"),
		("series", "serieses"),
		("movie", "movies"),
		("index", "indices"),
		("quiz", "quizzes"),
		("sheep", "sheeps"),
		("poolDayDatum", "poolDayData"),
	];
	let mut queries = Vec::new();
	for (single, connection) in tables {
		queries.push((
			"names",
			format!(
				r#"{{ {single}(id: "none") {{ __typename id }} {connection} {{ __typename totalCount }} }}"#
			),
		));
	}
	queries.push((
		"acronyms",
		r#"{ lPTokens { __typename } nFTMetadata { __typename } xCMMessages { __typename } vaultAPYs { __typename } viri { __typename } statuses { __typename } equipments { __typename } }"#
			.to_string(),
	));
	parity_all(&ts, &rust, &queries).await;
}

/// Every root field of the schema, and the types that implement `Node`.
#[tokio::test]
async fn root_fields_and_node_implementers_are_the_same() {
	let Some((ts, rust)) = edge_clients() else { return };
	let (t, r) = (type_info(&ts, "Query").await, type_info(&rust, "Query").await);
	let (mut t_fields, mut r_fields) = (names(&t, "fields"), names(&r, "fields"));
	// Only this service has the helper field that keeps the `BigIntFilter` type in the schema.
	r_fields.remove("_bigIntFilters");
	t_fields.remove("_bigIntFilters");
	assert_eq!(t_fields, r_fields, "root fields differ");
	let (t, r) = (type_info(&ts, "Node").await, type_info(&rust, "Node").await);
	assert_eq!(names(&t, "possibleTypes"), names(&r, "possibleTypes"), "Node implementers differ");
}

/// The names of the types a table gets: entity, connection, edge, filter, order-by and distinct
/// enums.
#[tokio::test]
async fn type_names_of_irregular_tables() {
	let Some((ts, rust)) = edge_clients() else { return };
	for name in [
		"Address",
		"AddressesConnection",
		"AddressesEdge",
		"AddressesOrderBy",
		"AddressFilter",
		"addresses_distinct_enum",
		"Person",
		"PeopleConnection",
		"LpTokensConnection",
		"LPToken",
		"StatusesConnection",
		"EquipmentConnection",
		"ViriConnection",
	] {
		let (t, r) = (type_info(&ts, name).await, type_info(&rust, name).await);
		assert_eq!(t["name"], r["name"], "{name} exists on one side only");
		assert!(!t.is_null(), "{name} is missing on both sides: the test is wrong");
	}
}

// ── 4.3 Relation names, relations F14 F15 F21 ────────────────────────────────

#[tokio::test]
async fn relation_names_follow_the_simplify_inflector() {
	let Some((ts, rust)) = edge_clients() else { return };
	parity_all(
		&ts,
		&rust,
		&[
			// `owner_id → owners` is `ownerProfiles`, not `ownerProfilesByOwnerId`.
			(
				"default backward name",
				r#"{ owner(id: "o-1") { ownerProfiles { totalCount } items { totalCount } } }"#.to_string(),
			),
			// `author_id` has the opposite name `authored…`, `editor_id` `edited…`, a column without
			// suffix is `…By{Column}`, the comment's `@foreignFieldName` wins.
			(
				"opposite names",
				r#"{ namingCreator(id: "c-1") { authoredNamingPieces { totalCount } editedNamingPieces { totalCount } namingPiecesByCreator { totalCount } declaredBy { totalCount } } }"#
					.to_string(),
			),
			(
				"forward names",
				r#"{ namingPiece(id: "p-1") { id author { id } editor { id } namingCreatorByCreator { id } } }"#
					.to_string(),
			),
		],
	)
	.await;
}

/// A one-to-one relation is named after the table, and `@foreignSingleFieldName` renames it.
/// SubQuery and Omniplex write that tag as `@singleForeignFieldName`, which the reference service
/// does not know: there the field keeps the table's name. Here the tag names the field, so the
/// rows are compared under one alias.
#[tokio::test]
async fn one_to_one_relation_names() {
	let Some((ts, rust)) = app_clients() else { return };
	let query = |field: &str| {
		format!(
			"{{ testAuthors(first: 3, orderBy: ID_ASC) {{ nodes {{ id profile: {field} {{ id bio }} }} }} }}"
		)
	};
	assert_same(
		"a field named by singleForeignFieldName holds the same rows",
		&ts.query(&query("authoredTestAuthorProfile")).await,
		&rust.query(&query("profile")).await,
	);
	let Some((ts, rust)) = edge_clients() else { return };
	parity_all(
		&ts,
		&rust,
		&[
			// A unique index that is not a constraint makes a one-to-one relation too …
			(
				"unique index",
				r#"{ namingCreator(id: "c-1") { namingProfileByCreatorId { id bio } } }"#
					.to_string(),
			),
			// … and so does a constraint; `@foreignSingleFieldName` names the single field.
			(
				"unique constraint with tags",
				r#"{ namingCreator(id: "c-1") { badge { id } } }"#.to_string(),
			),
		],
	)
	.await;
}

// ── Relations on tables without `_id`, relations F20 ─────────────────────────

#[tokio::test]
async fn relations_of_tables_without_internal_id() {
	let Some((ts, rust)) = edge_clients() else { return };
	parity_all(
		&ts,
		&rust,
		&[
			(
				"forward",
				r#"{ namingPiece(id: "p-3") { author { id name } editor { id } namingCreatorByCreator { id } } }"#
					.to_string(),
			),
			(
				"forward null",
				r#"{ namingPiece(id: "p-2") { editor { id } namingCreatorByCreator { id } } }"#.to_string(),
			),
			(
				"one-to-one",
				r#"{ namingCreator(id: "c-2") { namingProfileByCreatorId { id } badge { id } } }"#.to_string(),
			),
		],
	)
	.await;
}

// ── 4.4 camelCase columns, F10 ───────────────────────────────────────────────

#[tokio::test]
async fn camel_case_columns_have_constant_case_enum_values() {
	let Some((ts, rust)) = edge_clients() else { return };
	// `PRIMARY_KEY_*` belongs to the pagination area.
	let columns = |t: &Value| -> BTreeSet<String> {
		names(t, "enumValues")
			.into_iter()
			.filter(|v| !v.starts_with("PRIMARY_KEY"))
			.collect()
	};
	for name in ["NamingChainStatesOrderBy", "naming_chainStates_distinct_enum"] {
		let (t, r) = (type_info(&ts, name).await, type_info(&rust, name).await);
		assert!(!t.is_null(), "{name} is missing on the reference: the test is wrong");
		assert_eq!(columns(&t), columns(&r), "{name}");
	}
	let t = type_info(&ts, "NamingChainStatesOrderBy").await;
	assert!(
		names(&t, "enumValues").contains("CHAIN_ID_ASC"),
		"the reference calls it CHAIN_ID_ASC"
	);
	// The distinct enum only upper-cases the name.
	let t = type_info(&ts, "naming_chainStates_distinct_enum").await;
	assert!(names(&t, "enumValues").contains("CHAINID"));
}

// ── 2.4, F9, F14, F22 Lookups ────────────────────────────────────────────────

#[tokio::test]
async fn lookups_are_named_after_the_key_columns() {
	let Some((ts, rust)) = edge_clients() else { return };
	parity_all(
		&ts,
		&rust,
		&[
			("primary key", r#"{ namingCreator(id: "c-1") { id name } }"#.to_string()),
			("missing row", r#"{ namingCreator(id: "none") { id } }"#.to_string()),
			("camelCase key", r#"{ namingChainState(chainId: "2") { chainId height nodeId } }"#.to_string()),
			(
				"composite key",
				r#"{ namingPosition(chainId: "1", ownerName: "bob") { chainId ownerName amount nodeId } }"#
					.to_string(),
			),
			("composite key, missing", r#"{ namingPosition(chainId: "9", ownerName: "bob") { chainId } }"#.to_string()),
			("unique constraint, two columns", r#"{ namingCodeByAAndB(a: "x", b: "q") { id } }"#.to_string()),
			("unique constraint, one column", r#"{ namingCodeByB(b: "r") { id } }"#.to_string()),
			("unique constraint of a one-to-one", r#"{ namingBadgeByCreatorId(creatorId: "c-1") { id } }"#.to_string()),
			("plain unique constraint", r#"{ plainParentByCode(code: 2) { id title } }"#.to_string()),
			("bigint key", r#"{ namingBigId(id: "9007199254740993") { id label nodeId } }"#.to_string()),
			("view with @primaryKey", r#"{ namingKeyedView(id: "c-1") { id name nodeId } }"#.to_string()),
		],
	)
	.await;
}

/// The arguments and their types are the key columns' own, and a table without a key has no lookup.
#[tokio::test]
async fn lookup_arguments_have_the_types_of_the_columns() {
	let Some((ts, rust)) = edge_clients() else { return };
	let query = type_info(&ts, "Query").await;
	let query_rust = type_info(&rust, "Query").await;
	for field in [
		"namingCreator",
		"namingChainState",
		"namingPosition",
		"namingBigId",
		"namingCodeByAAndB",
		"namingKeyedView",
		"namingCreatorByNodeId",
		"node",
	] {
		let find = |q: &Value| {
			q["fields"].as_array().unwrap().iter().find(|f| f["name"] == field).cloned()
		};
		let (t, r) = (find(&query), find(&query_rust));
		assert!(t.is_some(), "the reference has no {field}: the test is wrong");
		assert_eq!(t, r, "{field}");
	}
	for field in [
		"namingLog",
		"namingLogByNodeId",
		"namingPlainView",
		"namingCreatorStat",
		"namingHidden",
		"namingProfileByCreatorId",
	] {
		let find = |q: &Value| q["fields"].as_array().unwrap().iter().any(|f| f["name"] == field);
		assert!(!find(&query), "the reference has {field}: the test is wrong");
		assert!(!find(&query_rust), "{field} must not exist");
	}
}

// ── F11, F12, F13, F27, F28 Node ids ─────────────────────────────────────────

#[tokio::test]
async fn node_ids_are_built_from_the_alias_and_the_primary_key() {
	let Some((ts, rust)) = app_clients() else { return };
	// `type_coverage` has an `id` key and an `_id` column, and its alias is the plural.
	let id =
		parity_ok(&ts, &rust, "alias", r#"{ typeCoverage(id: "type-test-1") { nodeId } }"#).await;
	assert_eq!(
		id["data"]["typeCoverage"]["nodeId"],
		json!(node_id(json!(["type_coverages", "type-test-1"])))
	);
	let Some((ts, rust)) = edge_clients() else { return };
	parity_all(
		&ts,
		&rust,
		&[
			(
				"composite key",
				r#"{ namingPosition(chainId: "1", ownerName: "alice") { nodeId } }"#.to_string(),
			),
			(
				"bigint keys are numbers while they are safe",
				r#"{ a: namingBigId(id: "9007199254740991") { nodeId } b: namingBigId(id: "9007199254740993") { nodeId } c: namingBigId(id: "-5") { nodeId } d: namingBigId(id: "1") { nodeId } }"#
					.to_string(),
			),
		],
	)
	.await;
}

async fn parity_ok(ts: &TestClient, rust: &TestClient, name: &str, query: &str) -> Value {
	let resp = assert_parity(ts, rust, name, query).await;
	assert!(!has_graphql_errors(&resp), "{name}: {resp}");
	resp
}

#[tokio::test]
async fn node_ids_resolve_the_same_on_both_sides() {
	let Some((ts, rust)) = edge_clients() else { return };
	let ids = [
		node_id(json!(["naming_creators", "c-2"])),
		node_id(json!(["naming_positions", "1", "alice"])),
		node_id(json!(["naming_chainStates", "2"])),
		node_id(json!(["naming_big_ids", 9007199254740991i64])),
		node_id(json!(["naming_big_ids", "9007199254740993"])),
		node_id(json!(["naming_big_ids", "1"])),
		// A type name works where the alias does.
		node_id(json!(["NamingCreator", "c-3"])),
		node_id(json!(["naming_keyed_views", "c-1"])),
	];
	for id in &ids {
		assert_parity(
			&ts,
			&rust,
			"node",
			&format!(
				r#"{{ node(nodeId: "{id}") {{ __typename nodeId ... on NamingCreator {{ id name }} ... on NamingPosition {{ amount }} ... on NamingBigId {{ label }} }} }}"#
			),
		)
		.await;
	}
	for (field, id) in [
		("namingCreatorByNodeId", &ids[0]),
		("namingPositionByNodeId", &ids[1]),
		("namingChainStateByNodeId", &ids[2]),
		("namingBigIdByNodeId", &ids[3]),
		("namingBigIdByNodeId", &ids[4]),
		// another table's id finds nothing
		("namingCreatorByNodeId", &ids[1]),
		("namingCreatorByNodeId", &ids[6]),
	] {
		assert_parity(
			&ts,
			&rust,
			field,
			&format!(r#"{{ {field}(nodeId: "{id}") {{ __typename }} }}"#),
		)
		.await;
	}
}

#[tokio::test]
async fn bad_node_ids_are_null_not_errors() {
	let Some((ts, rust)) = edge_clients() else { return };
	let wrong_key_count = node_id(json!(["naming_positions", "1"]));
	let no_key_table = node_id(json!(["naming_logs", "x"]));
	let unknown = node_id(json!(["nope", "1"]));
	let not_an_array = node_id(json!({"a": 1}));
	for id in ["garbage!!", "", "zzz", &wrong_key_count, &no_key_table, &unknown, &not_an_array] {
		for query in [
			format!(r#"{{ node(nodeId: "{id}") {{ __typename }} }}"#),
			format!(r#"{{ namingCreatorByNodeId(nodeId: "{id}") {{ id }} }}"#),
			format!(r#"{{ namingPositionByNodeId(nodeId: "{id}") {{ chainId }} }}"#),
		] {
			let resp = assert_parity(&ts, &rust, "bad id", &query).await;
			assert!(!has_graphql_errors(&resp), "{query}: {resp}");
		}
	}
	// A number is a valid `ID`, and not a node id.
	assert_parity(&ts, &rust, "numeric id", "{ namingCreatorByNodeId(nodeId: 5) { id } }").await;
	// A node id that Node's lenient base64 decoder reads: no padding, other characters in between.
	let id = node_id(json!(["naming_creators", "c-1"]));
	let sloppy = format!("{}!\n", id.trim_end_matches('='));
	assert_parity(
		&ts,
		&rust,
		"sloppy base64",
		&format!(r#"{{ node(nodeId: "{sloppy}") {{ __typename }} }}"#),
	)
	.await;
}

#[tokio::test]
async fn the_root_query_is_a_node() {
	let Some((ts, rust)) = edge_clients() else { return };
	parity_all(
		&ts,
		&rust,
		&[
			("root nodeId", "{ nodeId query { nodeId } }".to_string()),
			(
				"node(query)",
				r#"{ node(nodeId: "query") { __typename nodeId ... on Query { namingCreators { totalCount } } } }"#
					.to_string(),
			),
		],
	)
	.await;
}

#[tokio::test]
async fn by_node_id_takes_the_distinct_argument() {
	let Some((ts, rust)) = edge_clients() else { return };
	let id = node_id(json!(["naming_creators", "c-1"]));
	assert_parity(
		&ts,
		&rust,
		"distinct",
		&format!(r#"{{ namingCreatorByNodeId(nodeId: "{id}", distinct: [ID]) {{ id }} }}"#),
	)
	.await;
}

// ── Argument and type of the single-record fields ────────────────────────────

#[tokio::test]
async fn lookup_arguments_are_strings_not_ids() {
	let Some((ts, rust)) = app_clients() else { return };
	parity_all(
		&ts,
		&rust,
		&[("inline", r#"{ testAuthor(id: "author-alice") { id name } }"#.to_string())],
	)
	.await;
	assert_parity_vars(
		&ts,
		&rust,
		"string variable",
		"query($id: String!) { testAuthor(id: $id) { id } }",
		json!({"id": "author-alice"}),
	)
	.await;
	let (t, r) = (
		ts.query(r#"{ testAuthor(id: 123) { id } }"#).await,
		rust.query(r#"{ testAuthor(id: 123) { id } }"#).await,
	);
	assert!(
		has_graphql_errors(&t) && has_graphql_errors(&r),
		"a number is not a String: ts={t} rust={r}"
	);
}

/// A single-record lookup of a historical table takes the history argument and reads `null` as
/// "no version".
#[tokio::test]
async fn historical_lookup_arguments() {
	let Some((ts, rust)) = app_clients() else { return };
	// The reference names the argument `timestamp` here, the rest of the area is tested by its
	// owner.
	let rust_arg =
		if type_info(&rust, "Query").await["fields"].as_array().unwrap().iter().any(|f| {
			f["name"] == "testBook" &&
				f["args"].as_array().unwrap().iter().any(|a| a["name"] == "timestamp")
		}) {
			"timestamp"
		} else {
			"blockHeight"
		};
	for (arg, value) in [
		("100", "\"100\""),
		("500", "\"500\""),
		("-1", "\"-1\""),
		("null", "null"),
		("abc", "\"abc\""),
		("fraction", "\"100.5\""),
	] {
		let query =
			|name: &str| format!(r#"{{ testBook(id: "book-1", {name}: {value}) {{ id title }} }}"#);
		let (t, r) = (ts.query(&query("timestamp")).await, rust.query(&query(rust_arg)).await);
		assert_same(&format!("history {arg}"), &t, &r);
	}
}

// ── F8, F37 Full-text search field name ──────────────────────────────────────

#[tokio::test]
async fn search_field_is_the_camel_cased_function_name() {
	let Some((ts, rust)) = app_clients() else { return };
	let (t, r) = (type_info(&ts, "Query").await, type_info(&rust, "Query").await);
	assert!(names(&t, "fields").contains("searchTestBooks"));
	assert!(names(&r, "fields").contains("searchTestBooks"), "searchTestBooks is missing");
	assert!(!names(&r, "fields").contains("search_test_books"));
	let Some((ts, rust)) = edge_clients() else { return };
	assert!(names(&type_info(&ts, "Query").await, "fields").contains("searchNamingBooks"));
	assert!(names(&type_info(&rust, "Query").await, "fields").contains("searchNamingBooks"));
}

// ── U6 Smart tags, views, table shapes ───────────────────────────────────────

#[tokio::test]
async fn column_tags_and_table_shapes() {
	let Some((ts, rust)) = edge_clients() else { return };
	// `@omit` hides `secret`, `@deprecated` marks `legacy`, `@notNull` makes `nick` non-null.
	let column_fields = |t: &Value| -> Vec<Value> {
		t["fields"]
			.as_array()
			.unwrap()
			.iter()
			.filter(|f| {
				["id", "name", "secret", "legacy", "nick"].contains(&f["name"].as_str().unwrap())
			})
			.cloned()
			.collect()
	};
	let (t, r) = (
		column_fields(&type_info(&ts, "NamingCreator").await),
		column_fields(&type_info(&rust, "NamingCreator").await),
	);
	assert!(
		t.iter().all(|f| f["name"] != "secret"),
		"the reference shows `secret`: the test is wrong"
	);
	assert_eq!(t, r);
	// A `@omit` table, a view and a materialized view.
	for name in ["NamingHidden", "NamingPlainView", "NamingKeyedView", "NamingCreatorStat"] {
		let (t, r) = (type_info(&ts, name).await, type_info(&rust, name).await);
		assert_eq!(t.is_null(), r.is_null(), "{name}");
		assert_eq!(names(&t, "interfaces"), names(&r, "interfaces"), "{name} interfaces");
		let columns = |t: &Value| -> BTreeSet<String> { names(t, "fields") };
		assert_eq!(columns(&t), columns(&r), "{name} fields");
	}
	// A table without a key has no `nodeId` and is not a `Node`.
	let t = type_info(&ts, "NamingLog").await;
	assert!(!names(&t, "fields").contains("nodeId"));
	assert_eq!(names(&t, "fields"), names(&type_info(&rust, "NamingLog").await, "fields"));
}

// ── 5.1 A read-only role keeps the relations ─────────────────────────────────

/// Set `RUST_READ_ONLY_URL` to an instance that connects with a role that can only `SELECT`: its
/// schema must be the one that the owner's instance builds (`information_schema` hides the
/// constraints of such a role).
#[tokio::test]
async fn read_only_role_builds_the_same_schema() {
	let Ok(url) = std::env::var("RUST_READ_ONLY_URL") else {
		eprintln!("SKIP: RUST_READ_ONLY_URL is not set");
		return;
	};
	if !services_available() {
		return;
	}
	let (owner, read_only) = (TestClient::new(&rust_url()), TestClient::new(&url));
	let introspection = r#"{ __schema { types { name kind fields(includeDeprecated: true) { name args { name type { kind name ofType { kind name ofType { kind name } } } } type { kind name ofType { kind name ofType { kind name } } } } enumValues { name } inputFields { name } } } }"#;
	let (a, b) = (owner.query(introspection).await, read_only.query(introspection).await);
	let sorted = |v: &Value| {
		let mut types = v["data"]["__schema"]["types"].as_array().unwrap().clone();
		types.sort_by_key(|t| t["name"].as_str().unwrap().to_string());
		types
	};
	assert_eq!(sorted(&a), sorted(&b));
	// The relations are there.
	let resp = read_only
		.query(r#"{ testAuthors(first: 1) { nodes { books { totalCount } } } }"#)
		.await;
	assert!(!has_graphql_errors(&resp), "{resp}");
}
