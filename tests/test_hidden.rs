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

//! What the schema hides: a column tagged `@omit`, and the internal `_id` and `_block_range`.
//!
//! The tables are `hidden_things` and `hidden_parts` of `tests/fixtures/edge_hidden.sql`. Their
//! columns `secret_*` are tagged `@omit`, and both tables are historical. The reference service
//! lists such a column in aggregate types, in `having`, in `distinct` and in the aggregate values
//! of `orderBy`, so that a client can read it: this service does not (`ACCEPTED` in
//! `tests/parity_schema.rs`). These tests do not compare with the reference. They look at the whole
//! introspected schema for a name of a hidden column, and send a request that names one in every
//! place a column goes.

#[allow(unused)]
mod common;
use common::*;
use serde_json::Value;

const INTROSPECTION: &str = r#"
query {
  __schema {
    types {
      name
      fields(includeDeprecated: true) { name args { name } }
      inputFields { name }
      enumValues(includeDeprecated: true) { name }
    }
  }
}"#;

/// Every name the schema offers a client: types, fields, arguments, input fields and enum values.
fn names(schema: &Value) -> Vec<String> {
	let mut out = Vec::new();
	let mut add = |value: &Value| {
		if let Some(name) = value["name"].as_str() {
			out.push(name.to_string());
		}
	};
	for ty in schema["data"]["__schema"]["types"].as_array().into_iter().flatten() {
		add(ty);
		for field in ty["fields"].as_array().into_iter().flatten() {
			add(field);
			field["args"].as_array().into_iter().flatten().for_each(&mut add);
		}
		ty["inputFields"].as_array().into_iter().flatten().for_each(&mut add);
		ty["enumValues"].as_array().into_iter().flatten().for_each(&mut add);
	}
	out
}

/// A name without case and underscores, so that `secretAmount`, `SECRET_AMOUNT`,
/// `PARTS_MAX_SECRET_AMOUNT_ASC` and `hidden_things_secret_amount` are all `…secretamount…`.
fn flattened(name: &str) -> String {
	name.chars().filter(|c| *c != '_').collect::<String>().to_lowercase()
}

/// The columns of `edge_hidden.sql` that are hidden, and `naming_creators.secret` of
/// `edge_naming.sql`: tagged `@omit`, or internal.
const HIDDEN: [&str; 7] = [
	"secretamount",
	"secretlevel",
	"secretseen",
	"secretnote",
	"secretweight",
	"secret",
	"blockrange",
];

#[tokio::test]
async fn a_hidden_column_is_in_no_type_field_argument_or_value_of_the_schema() {
	if !edge_services_available() {
		eprintln!("SKIP: edge services not available.");
		return;
	}
	let schema = TestClient::new(&edge_rust_url()).query(INTROSPECTION).await;
	let names = names(&schema);
	assert!(names.iter().any(|n| n == "HiddenThing"), "the fixture is not loaded");
	// The names a client can see of the columns that are not hidden are there.
	for shown in ["score", "SCORE_ASC", "weight", "HiddenPartMaxAggregates"] {
		assert!(names.iter().any(|n| n == shown), "{shown}");
	}

	let mut leaks = Vec::new();
	for name in &names {
		if name.starts_with("__") {
			continue;
		}
		let flat = flattened(name);
		for hidden in HIDDEN {
			if flat.contains(hidden) {
				leaks.push(format!("{name} (names {hidden})"));
			}
		}
		// `_id` and `_block_range` as they are in the database.
		if ["_id", "_blockRange", "_block_range"].contains(&name.as_str()) {
			leaks.push(format!("{name} (an internal column)"));
		}
		// `_id` inside a value is `…id…` once the underscores are gone, which is also what the key
		// `id` of a related table looks like: the check above cannot tell them apart. A hidden
		// column leaves a doubled underscore after the name of an aggregate
		// (`PARTS_DISTINCT_COUNT__ID_ASC`, where `id` is `…_COUNT_ID_ASC`), or a third one after
		// the `__` that leads a related column (`…_BY_PARENT_ID___ID_ASC`).
		let aggregates = ["COUNT", "SUM", "MIN", "MAX", "AVERAGE", "SAMPLE", "POPULATION"];
		if name.contains("___ID") ||
			aggregates.iter().any(|spec| name.contains(&format!("{spec}__ID"))) ||
			name.contains("BLOCK_RANGE")
		{
			leaks.push(format!("{name} (an internal column inside a name)"));
		}
	}
	assert!(leaks.is_empty(), "the schema names hidden columns: {leaks:#?}");
}

/// A request that names a hidden column is rejected, wherever it puts the name.
#[tokio::test]
async fn a_request_that_names_a_hidden_column_is_rejected() {
	if !edge_services_available() {
		eprintln!("SKIP: edge services not available.");
		return;
	}
	let client = TestClient::new(&edge_rust_url());

	// The control: what the table shows works, and answers with the data.
	let shown = client
		.query(
			r#"{ hiddenThings(orderBy: SCORE_ASC, distinct: [SCORE]) {
                   nodes { id label score parts { nodes { weight } } }
                   aggregates { max { score } distinctCount { label } } } }"#,
		)
		.await;
	assert!(!has_graphql_errors(&shown), "{shown}");
	assert_eq!(shown["data"]["hiddenThings"]["nodes"].as_array().map(Vec::len), Some(3), "{shown}");
	assert_eq!(shown["data"]["hiddenThings"]["aggregates"]["max"]["score"], 30);

	let requests = [
		// A field.
		"{ hiddenThings { nodes { secretAmount } } }",
		"{ hiddenThings { nodes { _id } } }",
		"{ hiddenThings { nodes { _blockRange } } }",
		"{ hiddenThings { nodes { parts { nodes { secretWeight } } } } }",
		// An ordering by the column, by an aggregate of it, and by a column of a related row.
		"{ hiddenThings(orderBy: SECRET_AMOUNT_ASC) { totalCount } }",
		"{ hiddenThings(orderBy: BLOCK_RANGE_ASC) { totalCount } }",
		"{ hiddenThings(orderBy: PARTS_MAX_SECRET_WEIGHT_ASC) { totalCount } }",
		"{ hiddenThings(orderBy: PARTS_SUM_BLOCK_RANGE_DESC) { totalCount } }",
		"{ hiddenParts(orderBy: HIDDEN_THING_BY_THING_ID__SECRET_LEVEL_ASC) { totalCount } }",
		"{ hiddenThings { nodes { parts(orderBy: SECRET_WEIGHT_DESC) { totalCount } } } }",
		// `distinct`.
		"{ hiddenThings(distinct: [SECRET_LEVEL]) { totalCount } }",
		"{ hiddenThings(distinct: [BLOCK_RANGE]) { totalCount } }",
		// A filter, on the table and across a relation, and the `aggregates` filter of one.
		r#"{ hiddenThings(filter: { secretNote: { equalTo: "x" } }) { totalCount } }"#,
		r#"{ hiddenParts(filter: { hiddenThing: { secretAmount: { greaterThan: "1" } } }) { totalCount } }"#,
		r#"{ hiddenThings(filter: { parts: { some: { secretWeight: { equalTo: 1 } } } }) { totalCount } }"#,
		"{ hiddenThings(filter: { parts: { aggregates: { max: { secretWeight: { greaterThan: 1 } } } } }) { totalCount } }",
		// The aggregate types, `groupBy` and `having`.
		"{ hiddenThings { aggregates { max { secretLevel } } } }",
		"{ hiddenThings { aggregates { sum { secretAmount } } } }",
		"{ hiddenThings { aggregates { distinctCount { secretNote } } } }",
		"{ hiddenThings { aggregates { distinctCount { _blockRange } } } }",
		"{ hiddenThings { aggregates { distinctCount { _id } } } }",
		"{ hiddenThings { groupedAggregates(groupBy: [SECRET_SEEN]) { keys } } }",
		"{ hiddenThings { groupedAggregates(groupBy: [LABEL], having: { sum: { secretAmount: { greaterThan: 1 } } }) { keys } } }",
		"{ hiddenThings { groupedAggregates(groupBy: [LABEL], having: { max: { secretSeen: { greaterThan: \"2024-01-01\" } } }) { keys } } }",
		// A lookup.
		r#"{ hiddenThing(secretAmount: "111.5") { id } }"#,
		r#"{ hiddenThing(_id: "x") { id } }"#,
	];
	for request in requests {
		let resp = client.query(request).await;
		assert!(has_graphql_errors(&resp), "a hidden column was accepted: {request}\n{resp}");
		assert!(
			resp.get("data").is_none_or(Value::is_null),
			"a hidden column answered: {request}\n{resp}"
		);
	}
}

/// The fields of `ty`, or its input fields, or its enum values, by name.
async fn members(client: &TestClient, ty: &str) -> Vec<String> {
	let resp = client
		.query(&format!(
			"{{ __type(name: \"{ty}\") {{ fields {{ name }} inputFields {{ name }} enumValues {{ name }} }} }}"
		))
		.await;
	let ty = &resp["data"]["__type"];
	["fields", "inputFields", "enumValues"]
		.iter()
		.flat_map(|key| ty[key].as_array().into_iter().flatten())
		.map(|member| member["name"].as_str().unwrap_or_default().to_string())
		.collect()
}

/// The arguments of the root field `field`.
async fn arguments(client: &TestClient, field: &str) -> Vec<String> {
	let resp = client
		.query("{ __type(name: \"Query\") { fields { name args { name } } } }")
		.await;
	let fields = resp["data"]["__type"]["fields"].as_array().cloned().unwrap_or_default();
	let found = fields.iter().find(|f| f["name"] == field);
	found.map_or_else(Vec::new, |f| {
		f["args"]
			.as_array()
			.into_iter()
			.flatten()
			.map(|a| a["name"].as_str().unwrap_or_default().to_string())
			.collect()
	})
}

/// `@omit filter` and `@omit order` take away the filter and the ordering and nothing else; `@omit
/// many` the connection of a relation, `@omit all` the root connection. What each form takes away
/// is compared with the reference service in `tests/parity_schema.rs`; this is the other half:
/// what stays works, and what goes is not in the schema.
#[tokio::test]
async fn the_forms_of_omit_take_away_their_own_thing() {
	if !edge_services_available() {
		eprintln!("SKIP: edge services not available.");
		return;
	}
	let client = TestClient::new(&edge_rust_url());
	let has = |list: &[String], name: &str| list.iter().any(|n| n == name);

	// A column: the others stay.
	let filter = members(&client, "OmitColumnFilter").await;
	assert!(has(&filter, "plain") && has(&filter, "noOrder"), "{filter:?}");
	assert!(!has(&filter, "noFilter") && !has(&filter, "noEither"), "{filter:?}");
	let order_by = members(&client, "OmitColumnsOrderBy").await;
	assert!(has(&order_by, "PLAIN_ASC") && has(&order_by, "NO_FILTER_ASC"), "{order_by:?}");
	assert!(!has(&order_by, "NO_ORDER_ASC") && !has(&order_by, "NO_EITHER_ASC"), "{order_by:?}");
	let resp = client
		.query(
			r#"{ omitColumns(filter: { plain: { equalTo: 1 }, noOrder: { equalTo: 3 } },
                             orderBy: [PLAIN_ASC, NO_FILTER_ASC]) { nodes { noEither } } }"#,
		)
		.await;
	assert!(!has_graphql_errors(&resp), "{resp}");
	assert_eq!(resp["data"]["omitColumns"]["nodes"][0]["noEither"], 4, "{resp}");

	// A table: no `filter`, no `orderBy` (nor `orderByNull` and `distinct`), no root connection.
	let args = arguments(&client, "omitNoFilters").await;
	assert!(!has(&args, "filter") && has(&args, "orderBy") && has(&args, "distinct"), "{args:?}");
	let args = arguments(&client, "omitNoOrders").await;
	assert!(has(&args, "filter"), "{args:?}");
	for gone in ["orderBy", "orderByNull", "distinct"] {
		assert!(!has(&args, gone), "{gone} of a table that omits order: {args:?}");
	}
	let roots = members(&client, "Query").await;
	assert!(!has(&roots, "omitNoAlls") && has(&roots, "omitNoAll"), "{roots:?}");
	assert!(has(&roots, "omitNoFilters") && has(&roots, "omitNoOrders"), "{roots:?}");
	let resp = client
		.query(r#"{ omitNoAll(id: "na-1") { n } omitNoOrders { totalCount } }"#)
		.await;
	assert!(!has_graphql_errors(&resp), "{resp}");
	assert_eq!(resp["data"]["omitNoAll"]["n"], 1, "{resp}");

	// The grouping of a table that omits order goes with it.
	let connection = members(&client, "OmitNoOrdersConnection").await;
	assert!(has(&connection, "aggregates") && !has(&connection, "groupedAggregates"));

	// A foreign key, and the table that holds it. `omit_kids` is the control; `omit_kids_many`
	// omits `many`, `omit_kids_filter` omits `filter`, and the two constraints of `omit_kids_key`
	// one each.
	let parent = members(&client, "OmitParent").await;
	let relations: Vec<&str> = parent
		.iter()
		.map(String::as_str)
		.filter(|n| !["nodeId", "id", "label"].contains(n) && !n.contains("ByOmitKidsKey"))
		.collect();
	assert_eq!(relations, ["childOmitKids", "childOmitKidsFilters", "omitKidsKeysByFilterId"]);
	let parent_filter = members(&client, "OmitParentFilter").await;
	let filters: Vec<&str> = parent_filter
		.iter()
		.map(String::as_str)
		.filter(|n| !["id", "label", "and", "or", "not"].contains(n))
		.collect();
	assert_eq!(
		filters,
		[
			"childOmitKids",
			"childOmitKidsExist",
			"omitKidsKeysByManyId",
			"omitKidsKeysByManyIdExist"
		]
	);
	let resp = client
		.query(
			r#"{ omitParents(filter: { childOmitKids: { some: { n: { equalTo: 1 } } } }) {
                   nodes { childOmitKids { totalCount } childOmitKidsFilters { totalCount }
                           omitKidsKeysByFilterId { totalCount } } } }"#,
		)
		.await;
	assert!(!has_graphql_errors(&resp), "{resp}");
}
