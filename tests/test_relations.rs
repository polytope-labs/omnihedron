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

#[allow(unused)]
mod common;
use common::*;
#[allow(unused_imports)]
use serde_json::{Value, json};

/// A forward relation must fetch columns whose GraphQL field name differs from the SQL
/// column name.  `birthYear`/`birth_year` is dropped from the SELECT if the resolver
/// compares selection-set names against raw column names, which resolves the field to
/// null — or errors outright when the column is non-null.
#[tokio::test]
async fn test_forward_relation_multiword_column() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	let query = r#"{ testBook(id: "book-2") { id creator { id name birthYear } } }"#;
	let ts = ts_client.query(query).await;
	let rust = rust_client.query(query).await;

	assert!(rust.get("errors").is_none(), "unexpected errors: {rust:#?}");
	let creator = rust.pointer("/data/testBook/creator").expect("creator missing");
	assert_eq!(creator["id"], "author-alice");
	assert_eq!(creator["birthYear"], 1902, "multi-word column dropped from SELECT: {creator:#?}");

	compare_responses("testBook forward relation multi-word column", &ts, &rust);
	println!("forward relation multi-word column: creator.birthYear ✓");
}

#[tokio::test]
async fn test_forward_relation() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	let query = r#"{ testBook(id: "book-2") { id title creator { id name } } }"#;
	let ts = ts_client.query(query).await;
	let rust = rust_client.query(query).await;

	let book = rust.pointer("/data/testBook").expect("testBook missing");
	assert_eq!(book["id"], "book-2");
	assert_eq!(book["creator"]["id"], "author-alice");

	compare_responses("testBook forward relation", &ts, &rust);
	println!("forward relation: testBook.author ✓");
}

#[tokio::test]
async fn test_backward_relation() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	let query =
		r#"{ testAuthor(id: "author-alice") { id name books { nodes { id title } totalCount } } }"#;

	let ts = ts_client.query(query).await;
	let rust = rust_client.query(query).await;

	let conn = rust.pointer("/data/testAuthor/books").expect("connection missing");
	let total = conn["totalCount"].as_i64().expect("totalCount");
	assert_eq!(total, 3, "Alice should have 3 books");

	compare_responses("backward relation", &ts, &rust);
	println!("backward relation: {total} books ✓");
}

#[tokio::test]
async fn test_backward_relation_filter() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	let query = r#"{ testAuthor(id: "author-alice") { books(filter: { title: { equalTo: "Book Two" } }) { nodes { id title } totalCount } } }"#;

	let ts = ts_client.query(query).await;
	let rust = rust_client.query(query).await;

	let conn = rust.pointer("/data/testAuthor/books").expect("connection missing");
	assert_eq!(conn["totalCount"], 1);

	compare_responses("backward relation filter", &ts, &rust);
	println!("backward relation filter: title=Book Two → 1 result ✓");
}

#[tokio::test]
async fn test_backward_relation_orderby() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	let query = r#"{ testAuthor(id: "author-alice") { books(orderBy: TITLE_DESC) { nodes { id title } } } }"#;

	let ts = ts_client.query(query).await;
	let rust = rust_client.query(query).await;

	compare_responses("backward relation orderBy", &ts, &rust);
	println!("backward relation orderBy: TITLE_DESC ✓");
}

#[tokio::test]
async fn test_backward_relation_pagination() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	let query = r#"{
        testAuthor(id: "author-alice") {
            books(first: 1) {
                nodes { id title }
                totalCount
                pageInfo { hasNextPage hasPreviousPage }
            }
        }
    }"#;
	let ts = ts_client.query(query).await;
	let rust = rust_client.query(query).await;

	let conn = rust.pointer("/data/testAuthor/books").expect("connection missing");
	assert_eq!(conn["totalCount"], 3, "totalCount should be 3");

	compare_responses("backward relation pagination", &ts, &rust);
	println!("backward relation pagination: first:1 of 2 ✓");
}

#[tokio::test]
async fn test_forward_relation_filter() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	let query = r#"{
        testBooks(filter: { creator: { name: { equalTo: "Alice" } } }) {
            nodes { id title }
            totalCount
        }
    }"#;
	let ts = ts_client.query(query).await;
	let rust = rust_client.query(query).await;

	let total = rust.pointer("/data/testBooks/totalCount").and_then(|v| v.as_i64()).unwrap_or(0);
	assert_eq!(total, 3, "Alice has 3 books");

	compare_responses("forward relation filter", &ts, &rust);
	println!("forward relation filter: author.name=Alice → {total} books ✓");
}

#[tokio::test]
async fn test_relation_exists_filter() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	// `…Exists` exists only for a nullable key: `test_collection_books.collection_id` is one,
	// `test_books.creator_id` is not, so PostGraphile has no `creatorExists`.
	let mut counts = vec![];
	for exists in [true, false] {
		let query = format!(
			"{{ testCollectionBooks(filter: {{ collectionExists: {exists} }}) {{ totalCount nodes {{ id }} }} }}"
		);
		let ts = ts_client.query(&query).await;
		let rust = rust_client.query(&query).await;
		compare_responses(&format!("collectionExists: {exists}"), &ts, &rust);
		counts.push(rust.pointer("/data/testCollectionBooks/totalCount").and_then(|v| v.as_i64()));
	}
	assert_eq!(counts, [Some(3), Some(1)], "three books have a collection, one does not");

	let required = r#"{ testBooks(filter: { creatorExists: true }) { totalCount } }"#;
	assert!(
		has_graphql_errors(&ts_client.query(required).await),
		"PostGraphile has no creatorExists"
	);
	assert!(has_graphql_errors(&rust_client.query(required).await), "creatorExists must not exist");

	println!("relationExists: true→{:?}, false→{:?} ✓", counts[0], counts[1]);
}

#[tokio::test]
async fn test_relation_some_filter() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	let query = r#"{
        testAuthors(filter: { books: { some: { title: { equalTo: "Book Two" } } } }) {
            nodes { id name }
            totalCount
        }
    }"#;
	let ts = ts_client.query(query).await;
	let rust = rust_client.query(query).await;

	let total = rust
		.pointer("/data/testAuthors/totalCount")
		.and_then(|v| v.as_i64())
		.unwrap_or(0);
	assert_eq!(total, 1, "only Alice has 'Book Two'");

	compare_responses("some filter", &ts, &rust);
	println!("some filter: 1 author ✓");
}

#[tokio::test]
async fn test_relation_none_filter() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	let query = r#"{
        testAuthors(filter: { books: { none: { title: { equalTo: "Book Two" } } } }) {
            nodes { id name }
            totalCount
        }
    }"#;
	let ts = ts_client.query(query).await;
	let rust = rust_client.query(query).await;

	let total = rust
		.pointer("/data/testAuthors/totalCount")
		.and_then(|v| v.as_i64())
		.unwrap_or(-1);
	assert_eq!(total, 9, "9 authors have no 'Book Two'");

	compare_responses("none filter", &ts, &rust);
	println!("none filter: 1 author (Bob) ✓");
}

#[tokio::test]
async fn test_relation_every_filter() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	let query = r#"{
        testAuthors(filter: { books: { every: { title: { startsWith: "Book" } } } }) {
            nodes { id name }
            totalCount
        }
    }"#;
	let ts = ts_client.query(query).await;
	let rust = rust_client.query(query).await;

	let total = rust
		.pointer("/data/testAuthors/totalCount")
		.and_then(|v| v.as_i64())
		.unwrap_or(0);
	assert_eq!(total, 10, "All authors' books start with 'Book'");

	compare_responses("every filter", &ts, &rust);
	println!("every filter: 2 authors ✓");
}

// ---------------------------------------------------------------------------
// Relation filters nested inside another relation filter, and relation filters
// on nested connection fields. A filter that is dropped or joined to the wrong
// table still returns a well-formed response, so each case pins the expected
// rows as well as comparing against the TypeScript service.
//
// Fixture: test_collection_books → test_collections → test_authors, where both
// TestCollection and TestAuthor have a backward relation named `books`.
// ---------------------------------------------------------------------------

/// Run `query` on both services, require an error-free Rust response that
/// matches TypeScript, and return the Rust `data`.
async fn query_both(name: &str, query: &str) -> Value {
	let ts = TestClient::new(&ts_url()).query(query).await;
	let rust = TestClient::new(&rust_url()).query(query).await;
	assert!(!has_graphql_errors(&rust), "{name}: unexpected errors: {rust:#?}");
	compare_responses(name, &ts, &rust);
	rust["data"].clone()
}

fn ids(nodes: &Value) -> Vec<&str> {
	let mut ids: Vec<&str> = nodes
		.as_array()
		.expect("nodes missing")
		.iter()
		.map(|n| n["id"].as_str().expect("id missing"))
		.collect();
	ids.sort();
	ids
}

#[tokio::test]
async fn test_forward_relation_filter_nested_in_forward() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}

	// `owner` is a relation of TestCollection, not of the root TestCollectionBook.
	let data = query_both(
		"forward → forward filter",
		r#"{
            testCollectionBooks(
                filter: { collection: { owner: { name: { equalTo: "Alice" } } } }
            ) { nodes { id } totalCount }
        }"#,
	)
	.await;
	assert_eq!(
		ids(&data["testCollectionBooks"]["nodes"]),
		["collection-book-1", "collection-book-2"]
	);

	// A scalar beside the nested relation must not hide the relation being dropped:
	// the label alone matches both of Alice's entries.
	let data = query_both(
		"forward → forward filter, no match",
		r#"{
            testCollectionBooks(filter: {
                collection: {
                    label: { startsWith: "Alice" }
                    owner: { name: { equalTo: "Nobody" } }
                }
            }) { totalCount }
        }"#,
	)
	.await;
	assert_eq!(data["testCollectionBooks"]["totalCount"], 0);
}

#[tokio::test]
async fn test_forward_relation_filter_nested_in_backward() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}

	let data = query_both(
		"backward → forward filter",
		r#"{
            testAuthors(
                filter: { books: { some: { creator: { name: { equalTo: "Bob" } } } } }
            ) { nodes { id } totalCount }
        }"#,
	)
	.await;
	assert_eq!(ids(&data["testAuthors"]["nodes"]), ["author-bob"]);

	let data = query_both(
		"backward → forward filter, no match",
		r#"{
            testAuthors(
                filter: { books: { some: { creator: { name: { equalTo: "Nobody" } } } } }
            ) { totalCount }
        }"#,
	)
	.await;
	assert_eq!(data["testAuthors"]["totalCount"], 0);
}

/// Inside `owner`, `books` is the author's books (test_books), although the root
/// TestCollection has a `books` relation of its own (test_collection_books).
/// "Book Three" was written by Bob but is shelved in Alice's collection, so the
/// two readings select different collections.
#[tokio::test]
async fn test_nested_relation_filter_name_shared_with_root() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}

	let data = query_both(
		"nested relation named like a root relation",
		r#"{
            testCollections(
                filter: { owner: { books: { some: { title: { equalTo: "Book Three" } } } } }
            ) { nodes { id } totalCount }
        }"#,
	)
	.await;
	assert_eq!(ids(&data["testCollections"]["nodes"]), ["collection-2"]);

	let data = query_both(
		"root relation of the same name",
		r#"{
            testCollections(
                filter: { books: { some: { title: { equalTo: "Book Three" } } } }
            ) { nodes { id } totalCount }
        }"#,
	)
	.await;
	assert_eq!(ids(&data["testCollections"]["nodes"]), ["collection-1"]);
}

#[tokio::test]
async fn test_relation_filters_on_nested_connection() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}

	let counts = |data: &Value| -> Vec<i64> {
		data["testCollections"]["nodes"]
			.as_array()
			.expect("nodes missing")
			.iter()
			.map(|n| n["books"]["totalCount"].as_i64().expect("totalCount missing"))
			.collect()
	};

	// Forward relation filter: collection-1 holds 2 entries, collection-2 holds 1.
	let data = query_both(
		"nested connection, forward relation filter",
		r#"{
            testCollections(orderBy: ID_ASC) {
                nodes {
                    id
                    books(filter: { collection: { label: { equalTo: "Alice Favourites" } } }) {
                        nodes { id }
                        totalCount
                    }
                }
            }
        }"#,
	)
	.await;
	assert_eq!(counts(&data), [2, 0, 0]);

	// `…Exists` filter: every entry reached through a collection has one.
	let data = query_both(
		"nested connection, exists filter",
		r#"{
            testCollections(orderBy: ID_ASC) {
                nodes { id books(filter: { collectionExists: false }) { totalCount } }
            }
        }"#,
	)
	.await;
	assert_eq!(counts(&data), [0, 0, 0]);

	// The same filter on the root connection finds the one unshelved entry.
	let data = query_both(
		"root connection, exists filter",
		r#"{ testCollectionBooks(filter: { collectionExists: false }) { nodes { id } totalCount } }"#,
	)
	.await;
	assert_eq!(ids(&data["testCollectionBooks"]["nodes"]), ["collection-book-4"]);
}

// ---------------------------------------------------------------------------
// Relations on tables without SubQuery's history columns.
//
// Omniplex writes the same app schema as SubQuery but keeps neither `_id` nor
// `_block_range`, and declares its relations as `@foreignKey` smart tags in
// table comments. A relation query that orders by `_id` is rejected by
// PostgreSQL against such a table, which resolves the relation field to null
// and reports "db error" — so these are Rust-only probes of the SQL the two
// relation resolvers build. The fixture's `test_orders` family carries no
// history columns; `test_authors`/`test_books` keep both.
// ---------------------------------------------------------------------------

/// Assert the response carries no GraphQL errors, printing them if it does.
fn assert_no_errors(label: &str, resp: &Value) {
	assert!(resp.get("errors").is_none(), "{label}: unexpected errors: {resp:#?}");
}

/// A forward relation (child → parent) on a table with no `_id` column. This
/// goes through the batched `RelationLoader`, which ordered every batch by
/// `t._id`.
#[tokio::test]
async fn test_forward_relation_without_history_columns() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust = TestClient::new(&rust_url())
		.query(
			r#"{
                testOrderEvents(orderBy: ID_ASC) {
                    nodes { id status order { id label placedAt } }
                }
            }"#,
		)
		.await;

	assert_no_errors("forward relation without history columns", &rust);
	let nodes = rust.pointer("/data/testOrderEvents/nodes").expect("nodes missing");
	let nodes = nodes.as_array().expect("nodes not an array");
	assert_eq!(nodes.len(), 4, "expected 4 events: {nodes:#?}");

	// Two parents batched into one dataloader query, each resolved to its own row.
	assert_eq!(nodes[0]["order"]["id"], "test-order-1");
	assert_eq!(nodes[0]["order"]["label"], "First order");
	assert_eq!(nodes[1]["order"]["id"], "test-order-1");
	assert_eq!(nodes[2]["order"]["id"], "test-order-2");
	// A multi-word column must survive the selective SELECT.
	assert_eq!(nodes[2]["order"]["placedAt"], 1700000002);
	// A null FK stays null rather than erroring.
	assert!(nodes[3]["order"].is_null(), "orphaned event: {:#?}", nodes[3]);

	println!("forward relation without history columns ✓");
}

/// A backward one-to-one relation on a table with no `_id` column
/// (`resolve_backward_single`, reached because the FK column is unique).
#[tokio::test]
async fn test_backward_single_relation_without_history_columns() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let client = TestClient::new(&rust_url());

	let rust = client
		.query(r#"{ testOrder(id: "test-order-1") { id receipt { id headline } } }"#)
		.await;
	assert_no_errors("backward single relation without history columns", &rust);
	let order = rust.pointer("/data/testOrder").expect("testOrder missing");
	assert_eq!(order["receipt"]["id"], "test-order-receipt-1");
	assert_eq!(order["receipt"]["headline"], "Receipt for the first order");

	// The forward leg of the same one-to-one pair, which the dataloader serves.
	let rust = client
		.query(r#"{ testOrderReceipt(id: "test-order-receipt-2") { id order { id label } } }"#)
		.await;
	assert_no_errors("forward leg of the one-to-one relation", &rust);
	let receipt = rust.pointer("/data/testOrderReceipt").expect("testOrderReceipt missing");
	assert_eq!(receipt["order"]["id"], "test-order-2");

	println!("backward single relation without history columns ✓");
}

/// The backward connection on the same tables: its ordering already fell back
/// to the primary key, so this guards against a regression.
#[tokio::test]
async fn test_backward_connection_without_history_columns() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust = TestClient::new(&rust_url())
		.query(
			r#"{
                testOrders(orderBy: ID_ASC) {
                    nodes { id events(orderBy: ID_ASC) { totalCount nodes { id status } } }
                }
            }"#,
		)
		.await;

	assert_no_errors("backward connection without history columns", &rust);
	let nodes = rust.pointer("/data/testOrders/nodes").expect("nodes missing");
	assert_eq!(nodes[0]["events"]["totalCount"], 2);
	assert_eq!(nodes[0]["events"]["nodes"][0]["id"], "test-order-event-1");
	assert_eq!(nodes[1]["events"]["totalCount"], 1);

	println!("backward connection without history columns ✓");
}

/// `nodeId` encodes `_id` on a history table and the entity's own key where
/// there is none, so `{entity}ByNodeId` and `node()` must look the row up by
/// the same column rather than assuming `_id`.
#[tokio::test]
async fn test_node_id_without_history_columns() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let client = TestClient::new(&rust_url());

	let rust = client.query(r#"{ testOrder(id: "test-order-1") { nodeId } }"#).await;
	assert_no_errors("nodeId on a table without history columns", &rust);
	let node_id = rust.pointer("/data/testOrder/nodeId").and_then(|v| v.as_str()).expect("nodeId");

	let rust = client
		.query(&format!(r#"{{ testOrderByNodeId(nodeId: "{node_id}") {{ id label }} }}"#))
		.await;
	assert_no_errors("testOrderByNodeId", &rust);
	assert_eq!(rust.pointer("/data/testOrderByNodeId/id").unwrap(), "test-order-1");

	let rust = client
		.query(&format!(r#"{{ node(nodeId: "{node_id}") {{ ... on TestOrder {{ id label }} }} }}"#))
		.await;
	assert_no_errors("node() on a table without history columns", &rust);
	assert_eq!(rust.pointer("/data/node/id").unwrap(), "test-order-1");

	println!("nodeId round-trip without history columns ✓");
}

// ---------------------------------------------------------------------------
// One-to-one detection from a bare `CREATE UNIQUE INDEX`.
//
// A unique index is not a constraint, so it is absent from
// information_schema.table_constraints. `@subql/x-graphile-build-pg` reads
// `pg_index` and marks the column unique anyway, so its backward relation is a
// single record; omnihedron used to see only constraints and exposed a
// connection. The fixture's `test_order_dispatches` carries that case, and
// `test_order_legs` carries the partial unique index that must NOT count —
// the fork drops partial indexes before deciding.
//
// The two services do not agree on the field's *name*: pg-simplify-inflector
// honours `@foreignSingleFieldName` / `@foreignFieldName` and ignores
// `@singleForeignFieldName`, which omnihedron does honour, so the TypeScript
// service falls back to inflection (`testOrderDispatchByOrderId`). These tests
// therefore locate the field by the type it returns on each service and alias
// it to a common key before comparing the rows.
// ---------------------------------------------------------------------------

/// The one field on `type_name` whose (unwrapped) type is one of `candidates`,
/// as `(field_name, type_name)`. Panics unless exactly one field matches.
async fn relation_field_by_type(
	client: &TestClient,
	type_name: &str,
	candidates: &[&str],
) -> (String, String) {
	let resp = client
		.query(&format!(
			r#"{{ __type(name: "{type_name}") {{
                fields {{ name type {{ kind name ofType {{ kind name }} }} }}
            }} }}"#
		))
		.await;
	let fields = resp
		.pointer("/data/__type/fields")
		.and_then(|f| f.as_array())
		.unwrap_or_else(|| panic!("no fields on {type_name}: {resp:#?}"))
		.clone();

	let matched: Vec<(String, String)> = fields
		.iter()
		.filter_map(|f| {
			let name = f["name"].as_str()?.to_string();
			// Unwrap NON_NULL: a connection field is non-null, a single record is not.
			let returned = f["type"]["name"]
				.as_str()
				.or_else(|| f["type"]["ofType"]["name"].as_str())?
				.to_string();
			candidates.contains(&returned.as_str()).then_some((name, returned))
		})
		.collect();

	assert_eq!(
		matched.len(),
		1,
		"{type_name} should expose exactly one of {candidates:?}, found {matched:?}"
	);
	matched.into_iter().next().unwrap()
}

/// A FK column made unique by a bare `CREATE UNIQUE INDEX` is a one-to-one
/// relation on both services: a single record, not a connection.
#[tokio::test]
async fn test_unique_index_makes_backward_relation_single() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	// Either the single record or the connection, whichever the service built.
	let candidates = ["TestOrderDispatch", "TestOrderDispatchesConnection"];

	let (rust_field, rust_type) =
		relation_field_by_type(&rust_client, "TestOrder", &candidates).await;
	assert_eq!(
		rust_type, "TestOrderDispatch",
		"a unique index on the FK column must give a single record, not a connection \
		 (field `{rust_field}`)"
	);
	// omnihedron honours `@singleForeignFieldName`, which only the single-record
	// path consults — so the fix is what makes the tag take effect at all.
	assert_eq!(rust_field, "dispatch");

	let (ts_field, ts_type) = relation_field_by_type(&ts_client, "TestOrder", &candidates).await;
	assert_eq!(
		ts_type, rust_type,
		"TestOrder exposes `{ts_field}: {ts_type}` on the TypeScript service but \
		 `{rust_field}: {rust_type}` on omnihedron"
	);

	// The rows themselves must match, so alias each service's field to one key.
	let query = |field: &str| {
		format!(
			r#"{{ testOrders(orderBy: ID_ASC) {{
                nodes {{ id dispatch: {field} {{ id carrier order {{ id label }} }} }}
            }} }}"#
		)
	};
	let rust = rust_client.query(&query(&rust_field)).await;
	let ts = ts_client.query(&query(&ts_field)).await;

	assert!(rust.get("errors").is_none(), "unexpected errors: {rust:#?}");
	let nodes = rust.pointer("/data/testOrders/nodes").expect("nodes missing");
	assert_eq!(nodes[0]["dispatch"]["id"], "test-order-dispatch-1");
	assert_eq!(nodes[0]["dispatch"]["carrier"], "Carrier One");
	assert_eq!(nodes[0]["dispatch"]["order"]["id"], "test-order-1");
	assert_eq!(nodes[1]["dispatch"]["id"], "test-order-dispatch-2");

	compare_responses("unique-index one-to-one relation", &ts, &rust);
	println!("unique index → single-record backward relation ✓");
}

/// A partial unique index promises uniqueness only inside its predicate, and the
/// fork drops partial indexes before marking columns unique, so the relation
/// stays a connection on both services.
#[tokio::test]
async fn test_partial_unique_index_stays_a_connection() {
	if !services_available() {
		eprintln!("SKIP: Services not available.");
		return;
	}
	let rust_client = TestClient::new(&rust_url());
	let ts_client = TestClient::new(&ts_url());

	let candidates = ["TestOrderLeg", "TestOrderLegsConnection"];

	let (rust_field, rust_type) =
		relation_field_by_type(&rust_client, "TestOrder", &candidates).await;
	assert_eq!(
		rust_type, "TestOrderLegsConnection",
		"a partial unique index must not collapse the relation to a single record \
		 (field `{rust_field}`)"
	);
	let (ts_field, ts_type) = relation_field_by_type(&ts_client, "TestOrder", &candidates).await;
	assert_eq!((&ts_field, &ts_type), (&rust_field, &rust_type));

	let query = format!(
		r#"{{ testOrders(orderBy: ID_ASC) {{
            nodes {{
                id
                {rust_field}(orderBy: ID_ASC) {{ totalCount nodes {{ id hop retired }} }}
            }}
        }} }}"#
	);
	let rust = rust_client.query(&query).await;
	let ts = ts_client.query(&query).await;

	assert!(rust.get("errors").is_none(), "unexpected errors: {rust:#?}");
	let nodes = rust.pointer("/data/testOrders/nodes").expect("nodes missing");
	// Both legs of order 1 come back — the predicate excludes the retired one from
	// the index, so it constrains nothing here.
	assert_eq!(nodes[0][&rust_field]["totalCount"], 2);
	assert_eq!(nodes[1][&rust_field]["totalCount"], 1);

	compare_responses("partial unique index stays a connection", &ts, &rust);
	println!("partial unique index → connection ✓");
}
