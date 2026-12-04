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

//! The bounds on what one request can cost (`docs/content/docs/configuration.mdx`, "Fixed
//! limits"). Each is tried with a request just under it, which works, and one just over it, which
//! is refused with the documented message. The unit tests next to each bound do the same without
//! a database; these show it over HTTP, in `--unsafe` mode, where production runs.
//!
//! Only the Rust service takes part, on the `app` schema.

#[allow(unused)]
mod common;
use common::*;
use serde_json::{Value, json};

struct Reply {
	status: u16,
	body: Value,
}

impl Reply {
	fn message(&self) -> &str {
		self.body["errors"][0]["message"].as_str().unwrap_or_default()
	}

	fn code(&self) -> &str {
		self.body["errors"][0]["extensions"]["code"].as_str().unwrap_or_default()
	}

	/// Every message of the request's errors.
	fn messages(&self) -> Vec<&str> {
		self.body["errors"]
			.as_array()
			.map(|e| e.iter().filter_map(|e| e["message"].as_str()).collect())
			.unwrap_or_default()
	}
}

/// `None` when the service is not running and nothing requires it.
async fn send(body: &Value) -> Option<Reply> {
	let url = rust_url();
	let client = reqwest::Client::builder()
		.timeout(std::time::Duration::from_secs(60))
		.build()
		.ok()?;
	if client.get(format!("{url}/health")).send().await.is_err() {
		assert!(!services_required(), "the Rust service is not running at {url}");
		eprintln!("SKIP: Rust service not available");
		return None;
	}
	let response = client
		.post(&url)
		.header("Content-Type", "application/json")
		.body(body.to_string())
		.send()
		.await
		.unwrap_or_else(|e| panic!("request to {url} failed: {e}"));
	let status = response.status().as_u16();
	let body = response.json::<Value>().await.unwrap_or(Value::Null);
	Some(Reply { status, body })
}

async fn query(q: &str) -> Option<Reply> {
	send(&json!({ "query": q })).await
}

async fn with_variables(q: &str, variables: Value) -> Option<Reply> {
	send(&json!({ "query": q, "variables": variables })).await
}

/// The service stays up, and answers, after a hostile request.
async fn alive() {
	let r = query("{ __typename }").await.unwrap();
	assert_eq!(r.status, 200);
}

/// 62 levels of `{and: [ … ]}` around a filter is the deepest the text may nest: 128 brackets.
#[tokio::test]
async fn the_nesting_of_the_query_text_is_bounded() {
	let nested = |levels: usize| {
		let mut filter = String::from("{id: {equalTo: \"author-bob\"}}");
		for _ in 0..levels {
			filter = format!("{{and: [{filter}]}}");
		}
		format!("{{ testAuthors(first: 1, filter: {filter}) {{ totalCount }} }}")
	};
	let Some(under) = query(&nested(62)).await else { return };
	assert_eq!((under.status, &under.body["data"]["testAuthors"]["totalCount"]), (200, &json!(1)));
	let over = query(&nested(63)).await.unwrap();
	assert_eq!((over.status, over.code()), (400, "GRAPHQL_PARSE_FAILED"));
	assert_eq!(over.message(), "Syntax Error: Query nesting exceeds the maximum depth of 128.");
	// What looks like nesting behind a string with no closing `"""` is nesting.
	let hidden = format!("{{ testAuthors(filter: {{id: {{in: [\"\"\"x\" {}", "[".repeat(5000));
	let r = query(&hidden).await.unwrap();
	assert_eq!((r.status, r.code()), (400, "GRAPHQL_PARSE_FAILED"));
	alive().await;
}

#[tokio::test]
async fn the_selections_of_a_document_are_bounded() {
	let spreads =
		|n: usize| format!("{{ {} }} fragment A on Query {{ __typename }}", "...A ".repeat(n));
	// A spread and the one field it leads to are two selections.
	let Some(under) = query(&spreads(10_000)).await else { return };
	assert_eq!((under.status, &under.body["data"]), (200, &json!({ "__typename": "Query" })));
	let over = query(&spreads(10_001)).await.unwrap();
	assert_eq!((over.status, over.code()), (400, "GRAPHQL_VALIDATION_FAILED"));
	assert_eq!(
		over.message(),
		"Query expands to more than 20000 selections once fragments are inlined."
	);
	// Fragments that spread each other and end in one that is not there.
	let mut doubling = String::from("{ ...F0 }");
	for i in 0..60 {
		doubling += &format!(" fragment F{i} on Query {{ ...F{} ...F{} }}", i + 1, i + 1);
	}
	doubling += " fragment F60 on Query { ...Nope }";
	let r = query(&doubling).await.unwrap();
	assert_eq!((r.status, r.code()), (400, "GRAPHQL_VALIDATION_FAILED"));
	alive().await;
}

/// 99 aliases that each refer to a list of 999 ids are 99,297 values; one more is over 100,000.
#[tokio::test]
async fn the_values_of_the_arguments_are_bounded_after_variables_are_substituted() {
	let aliases = |n: usize| {
		let fields: String = (0..n)
			.map(|i| {
				format!(
					"a{i}: testAuthors(first: 1, filter: {{id: {{in: $ids}}}}) {{ totalCount }} "
				)
			})
			.collect();
		format!("query($ids: [String!]) {{ {fields} }}")
	};
	let ids = json!({ "ids": vec!["author-bob"; 999] });
	let Some(under) = with_variables(&aliases(99), ids.clone()).await else { return };
	assert_eq!(under.status, 200, "{}", under.body);
	assert_eq!(under.body["data"]["a98"]["totalCount"], 1);
	let over = with_variables(&aliases(100), ids).await.unwrap();
	assert_eq!((over.status, over.code()), (400, "GRAPHQL_VALIDATION_FAILED"));
	assert_eq!(
		over.message(),
		"The arguments of the query expand to more than 100000 values once fragments are inlined and variables are substituted."
	);
	// The same variable many times under one `or` is as large as all of them together.
	let refs = format!("{{ or: [{}] }}", "{id: {in: $ids}}, ".repeat(200));
	let q = format!(
		"query($ids: [String!]) {{ testAuthors(first: 1, filter: {refs}) {{ totalCount }} }}"
	);
	let r = with_variables(&q, json!({ "ids": vec!["author-bob"; 999] })).await.unwrap();
	assert_eq!((r.status, r.code()), (400, "GRAPHQL_VALIDATION_FAILED"));
	alive().await;
}

#[tokio::test]
async fn the_errors_of_the_variables_are_bounded() {
	let q = "query($fs: [TestAuthorFilter!]) { testAuthors(first: 1, filter: { or: $fs }) { totalCount } }";
	let wrong = |n: usize| json!({ "fs": vec![json!({ "nope": 1 }); n] });
	let Some(under) = with_variables(q, wrong(50)).await else { return };
	assert_eq!((under.status, under.messages().len()), (400, 50));
	assert_eq!(under.code(), "BAD_USER_INPUT");
	let over = with_variables(q, wrong(51)).await.unwrap();
	let messages = over.messages();
	assert_eq!((over.status, messages.len()), (400, 51));
	assert_eq!(
		messages[50],
		"Too many errors processing variables, error limit reached. Execution aborted."
	);
	// An error quotes a part of what was sent, not a request's worth.
	let keys: serde_json::Map<String, Value> =
		(0..5000).map(|i| (format!("key{i}"), json!(1))).collect();
	let r = with_variables(q, json!({ "fs": [keys] })).await.unwrap();
	assert_eq!(r.status, 400);
	assert!(r.body.to_string().len() < 20_000, "{} bytes", r.body.to_string().len());
	alive().await;
}

/// The default of a variable is a literal, and `Int` has 32 bits.
#[tokio::test]
async fn the_default_of_an_int_variable_has_32_bits() {
	let q = |default: &str| {
		format!(
			"query($o: Int = {default}) {{ testAuthors(first: 1, offset: $o) {{ totalCount }} }}"
		)
	};
	let Some(under) = query(&q("2147483647")).await else { return };
	assert_eq!((under.status, &under.body["data"]["testAuthors"]["totalCount"]), (200, &json!(10)));
	let over = query(&q("9223372036854775807")).await.unwrap();
	assert_eq!((over.status, over.code()), (400, "GRAPHQL_VALIDATION_FAILED"));
	assert_eq!(
		over.message(),
		"Int cannot represent non 32-bit signed integer value: 9223372036854775807"
	);
	alive().await;
}

fn filtered(filter: &str) -> String {
	format!("{{ testAuthors(first: 1, filter: {filter}) {{ totalCount }} }}")
}

#[tokio::test]
async fn the_values_of_a_filter_are_bounded() {
	let list = |n: usize| format!("{{id: {{in: [{}]}}}}", "\"a\",".repeat(n));
	let Some(under) = query(&filtered(&list(10_000))).await else { return };
	assert_eq!((under.status, &under.body["data"]["testAuthors"]["totalCount"]), (200, &json!(0)));
	let over = query(&filtered(&list(10_001))).await.unwrap();
	assert_eq!(over.body["data"]["testAuthors"], Value::Null);
	assert_eq!(over.message(), "The filter binds more than 10000 values.");
	alive().await;
}

#[tokio::test]
async fn the_conditions_of_a_filter_are_bounded() {
	// `or` is one condition, and each `{and: []}` under it another.
	let or = |n: usize| format!("{{or: [{}]}}", "{and: []},".repeat(n));
	let Some(under) = query(&filtered(&or(4999))).await else { return };
	assert_eq!((under.status, &under.body["data"]["testAuthors"]["totalCount"]), (200, &json!(10)));
	let over = query(&filtered(&or(5000))).await.unwrap();
	assert_eq!(over.body["data"]["testAuthors"], Value::Null);
	assert_eq!(over.message(), "The filter has more than 5000 conditions.");
	alive().await;
}

#[tokio::test]
async fn the_related_rows_a_filter_refers_to_are_bounded() {
	let or = |n: usize| format!("{{or: [{}]}}", "{booksExist: true},".repeat(n));
	let Some(under) = query(&filtered(&or(100))).await else { return };
	assert_eq!(under.status, 200, "{}", under.body);
	assert!(under.body["data"]["testAuthors"]["totalCount"].is_number(), "{}", under.body);
	let over = query(&filtered(&or(101))).await.unwrap();
	assert_eq!(over.body["data"]["testAuthors"], Value::Null);
	assert_eq!(over.message(), "The filter refers to related rows in more than 100 places.");
	alive().await;
}

#[tokio::test]
async fn order_by_is_bounded_and_repeats_are_dropped() {
	let order = |n: usize| {
		format!(
			"{{ assetTeleporteds(first: 2, orderBy: [{}]) {{ nodes {{ id }} }} }}",
			vec!["ID_ASC"; n].join(", ")
		)
	};
	let Some(under) = query(&order(32)).await else { return };
	assert_eq!(under.status, 200, "{}", under.body);
	assert_eq!(under.body["data"]["assetTeleporteds"]["nodes"].as_array().map(Vec::len), Some(2));
	let over = query(&order(33)).await.unwrap();
	assert_eq!(over.body["data"]["assetTeleporteds"], Value::Null);
	assert_eq!(over.message(), "orderBy takes at most 32 values, and this one has 33.");
	// Repeats change nothing but the cost: the same page, and the same cursor, as one entry.
	let page = |order: &str| {
		format!(
			"{{ assetTeleporteds(first: 2, orderBy: {order}) {{ nodes {{ id }} pageInfo {{ endCursor }} }} }}"
		)
	};
	let one = query(&page("[ID_DESC]")).await.unwrap();
	let many = query(&page("[ID_DESC, ID_DESC, ID_DESC]")).await.unwrap();
	assert_eq!(one.body, many.body);
	alive().await;
}

#[tokio::test]
async fn group_by_is_bounded() {
	let group = |n: usize| {
		format!(
			"{{ assetTeleporteds {{ groupedAggregates(groupBy: [{}]) {{ keys }} }} }}",
			vec!["DEST"; n].join(", ")
		)
	};
	let Some(under) = query(&group(32)).await else { return };
	assert_eq!(under.status, 200, "{}", under.body);
	let first = &under.body["data"]["assetTeleporteds"]["groupedAggregates"][0]["keys"];
	// Every entry has its own key, as in PostGraphile.
	assert_eq!(first.as_array().map(Vec::len), Some(32), "{}", under.body);
	let over = query(&group(33)).await.unwrap();
	assert_eq!(over.message(), "groupBy takes at most 32 values, and this one has 33.");
	alive().await;
}

/// 500 characters of search, and groups nested 16 deep.
#[tokio::test]
async fn a_search_is_bounded() {
	let search = |text: &str| format!("{{ searchTestBooks(search: \"{text}\") {{ totalCount }} }}");
	let Some(under) = query(&search(&"a".repeat(500))).await else { return };
	assert_eq!(under.status, 200, "{}", under.body);
	assert_eq!(under.body["data"]["searchTestBooks"]["totalCount"], 0);
	let over = query(&search(&"a".repeat(501))).await.unwrap();
	assert_eq!(over.body["data"]["searchTestBooks"], Value::Null);
	assert_eq!(over.message(), "The search is longer than 500 characters.");
	let nested = |n: usize| format!("{}Book{}", "(".repeat(n), ")".repeat(n));
	let under = query(&search(&nested(16))).await.unwrap();
	assert!(under.body["data"]["searchTestBooks"]["totalCount"].as_i64().unwrap_or(0) > 0);
	let over = query(&search(&nested(17))).await.unwrap();
	assert_eq!(over.message(), "The search nests groups more than 16 deep.");
	alive().await;
}

/// 50 operations in a batch is the default limit.
#[tokio::test]
async fn a_batch_has_at_most_50_operations_unless_the_flag_says_otherwise() {
	let batch = |n: usize| json!(vec![json!({ "query": "{ __typename }" }); n]);
	let Some(under) = send(&batch(50)).await else { return };
	assert_eq!(under.status, 200);
	assert_eq!(under.body.as_array().map(Vec::len), Some(50));
	let over = send(&batch(51)).await.unwrap();
	assert_eq!(over.status, 500);
	assert_eq!(over.message(), "Batch query limit exceeded");
	assert_eq!(over.code(), "BAD_USER_INPUT");
	alive().await;
}

/// A compressed body is read up to the limit and a kilobyte over, not 8 MiB.
#[tokio::test]
async fn a_compressed_body_is_bounded_like_a_plain_one() {
	use std::io::Write;
	let url = rust_url();
	let client = reqwest::Client::new();
	if client.get(format!("{url}/health")).send().await.is_err() {
		assert!(!services_required(), "the Rust service is not running at {url}");
		return;
	}
	let post = |body: Vec<u8>| {
		let (client, url) = (client.clone(), url.clone());
		async move {
			let response = client
				.post(url)
				.header("content-type", "application/json")
				.header("content-encoding", "gzip")
				.body(body)
				.send()
				.await
				.unwrap();
			(response.status().as_u16(), response.text().await.unwrap())
		}
	};
	// Stored blocks, as data that does not compress: the body is the size of what it holds.
	let gzip = |len: usize| {
		let mut text = String::from(r#"{"query":"{ __typename } #"#);
		text.push_str(&"x".repeat(len - text.len() - 2));
		text.push_str("\"}");
		let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::none());
		e.write_all(text.as_bytes()).unwrap();
		e.finish().unwrap()
	};
	let (status, body) = post(gzip(100 * 1024)).await;
	assert_eq!((status, body.trim()), (200, r#"{"data":{"__typename":"Query"}}"#));
	let (status, body) = post(gzip(100 * 1024 + 2048)).await;
	assert_eq!(
		(status, body.as_str()),
		(413, r#"{"statusCode":413,"message":"request entity too large"}"#)
	);
	let (status, _) = post(vec![0; 4 * 1024 * 1024]).await;
	assert_eq!(status, 413);
	alive().await;
}
