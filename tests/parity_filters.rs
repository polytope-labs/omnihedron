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

//! The `filter` argument, compared with the TypeScript service case by case (strict: row order and
//! JSON types count). One test per finding of the filter audit.
//!
//! Needs the `app` pair and the `edge` pair. Every query that returns rows orders them: the
//! default order is another area's business.
//!
//! A request both services reject is only compared for that: the TypeScript service answers a
//! validation error with HTTP 400 and no `data`, and a resolver error with `data: {field: null}`,
//! while this service answers both with the same `errors` and whatever `data` its schema allows.
//!
//! Relation and aggregate filters name their relation fields after the foreign-key tags in
//! `tests/fixtures/test_db.sql` and `edge.sql`; the one-to-one relation (`badge`) and the
//! unique-index case (`NamingCreatorFilter`) come from `edge_naming.sql`.

#[allow(unused)]
mod common;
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

fn has_errors(resp: &Value) -> bool {
	resp.get("errors")
		.and_then(Value::as_array)
		.is_some_and(|errors| !errors.is_empty())
}

impl Pair {
	async fn same(&self, name: &str, gql: &str) -> Value {
		assert_parity(&self.ts, &self.rust, name, gql).await
	}

	async fn same_vars(&self, name: &str, gql: &str, vars: Value) -> Value {
		assert_parity_vars(&self.ts, &self.rust, name, gql, vars).await
	}

	/// Both services answer with an error.
	async fn rejected(&self, name: &str, gql: &str, vars: Option<Value>) {
		let (ts, rust) = match vars {
			Some(vars) =>
				(self.ts.query_vars(gql, vars.clone()).await, self.rust.query_vars(gql, vars).await),
			None => (self.ts.query(gql).await, self.rust.query(gql).await),
		};
		assert!(has_errors(&ts), "'{name}': the TypeScript service accepted it: {ts}");
		assert!(has_errors(&rust), "'{name}': this service accepted it: {rust}");
	}

	async fn all(&self, cases: &[(&str, String)]) {
		for (name, gql) in cases {
			self.same(name, gql).await;
		}
	}

	async fn all_rejected(&self, cases: &[(&str, String)]) {
		for (name, gql) in cases {
			self.rejected(name, gql, None).await;
		}
	}
}

/// Whether an aggregate `value` (a number, or the text of one; `null` for no value) satisfies
/// `op` with `operand`, as PostgreSQL compares numbers: a `NULL` is neither equal to, nor above or
/// below anything, and `NaN` is greater than every other number and equal to itself.
fn matches_aggregate(op: &str, value: &Value, operand: &Value) -> bool {
	fn number(value: &Value) -> Option<f64> {
		match value {
			Value::Number(n) => n.as_f64(),
			Value::String(text) => text.parse().ok(),
			_ => None,
		}
	}
	fn compare(a: f64, b: f64) -> std::cmp::Ordering {
		match (a.is_nan(), b.is_nan()) {
			(true, true) => std::cmp::Ordering::Equal,
			(true, false) => std::cmp::Ordering::Greater,
			(false, true) => std::cmp::Ordering::Less,
			_ => a.partial_cmp(&b).expect("numbers"),
		}
	}
	if op == "isNull" {
		return value.is_null() == (operand == &json!(true));
	}
	let Some(value) = number(value) else { return false };
	match op {
		"greaterThan" => number(operand).is_some_and(|o| compare(value, o).is_gt()),
		"lessThan" => number(operand).is_some_and(|o| compare(value, o).is_lt()),
		"equalTo" => number(operand).is_some_and(|o| compare(value, o).is_eq()),
		"in" => operand.as_array().is_some_and(|items| {
			items.iter().filter_map(number).any(|o| compare(value, o).is_eq())
		}),
		other => panic!("{other}"),
	}
}

/// `{ conn(filter: <filter>, orderBy: ID_ASC) { totalCount nodes { id } } }`
fn list(conn: &str, filter: &str) -> String {
	format!("{{ {conn}(filter: {filter}, orderBy: ID_ASC) {{ totalCount nodes {{ id }} }} }}")
}

fn at(conn: &str, filter: &str, height: &str, arg: &str) -> String {
	format!(
		r#"{{ {conn}(filter: {filter}, {arg}: "{height}", orderBy: ID_ASC) {{ totalCount nodes {{ id }} }} }}"#
	)
}

fn cases(conn: &str, filters: &[(&'static str, &str)]) -> Vec<(&'static str, String)> {
	filters.iter().map(|(name, filter)| (*name, list(conn, filter))).collect()
}

// ── F1: `%` and `_` are literal in includes / startsWith / endsWith ──────────

#[tokio::test]
async fn f1_wildcards_are_literal() {
	if let Some(app) = app() {
		let mut queries = vec![];
		for (op, value) in [
			("includes", "_"),
			("startsWith", "EVM_"),
			("includes", "%"),
			("notIncludes", "_"),
			("endsWith", "_"),
			("includesInsensitive", "SUBSTRATE-ZKV_"),
			("notStartsWithInsensitive", "evm_"),
			("like", "EVM-%"),
			("likeInsensitive", "evm_%"),
		] {
			queries.push(format!(
				r#"{{ requests(filter: {{chain: {{{op}: "{value}"}}}}) {{ totalCount }} }}"#
			));
		}
		for gql in &queries {
			app.same(gql, gql).await;
		}
		let resp = app
			.same(
				"literal underscore",
				r#"{ requests(filter: {chain: {includes: "_"}}) { totalCount } }"#,
			)
			.await;
		assert_eq!(resp["data"]["requests"]["totalCount"], 14);
		app.same(
			"id with underscores",
			r#"{ requestStatusMetadata(filter: {id: {includes: "HYPERBRIDGE_DELIVERE_"}}) { totalCount } }"#,
		)
		.await;
		// Intended difference: the backslash is escaped too. `escapeLikeWildcards` leaves it alone,
		// so a pattern that ends in one is a database error, and `\%` is a literal percent sign
		// and not a backslash and a wildcard. Here both are plain text: no chain ends in a
		// backslash, or holds one before a percent sign.
		let trailing = r#"{ requests(filter: {chain: {endsWith: "\\"}}) { totalCount } }"#;
		assert!(has_errors(&app.ts.query(trailing).await));
		let resp = app.rust.query(trailing).await;
		assert_eq!(resp["data"]["requests"]["totalCount"], 0, "{resp}");
		let before_percent = r#"{ requests(filter: {chain: {includes: "\\%"}}) { totalCount } }"#;
		let (ts, rust) = (app.ts.query(before_percent).await, app.rust.query(before_percent).await);
		assert_eq!(rust["data"]["requests"]["totalCount"], 0, "{rust}");
		assert_eq!(ts["data"]["requests"]["totalCount"], 0, "no chain has a percent sign: {ts}");
	}
	if let Some(edge) = edge() {
		let filters = [
			("includes _", r#"{name: {includes: "_"}}"#),
			("includes %", r#"{name: {includes: "%"}}"#),
			("startsWith a_", r#"{name: {startsWith: "a_"}}"#),
			("includesInsensitive A_B", r#"{name: {includesInsensitive: "A_B"}}"#),
			("like a_b", r#"{name: {like: "a_b"}}"#),
			("notIncludes %", r#"{name: {notIncludes: "%"}}"#),
			("quote", r#"{name: {includes: "'"}}"#),
		];
		edge.all(&cases("items", &filters)).await;
	}
}

// ── F2: in / notIn compare in the column's type ──────────────────────────────

#[tokio::test]
async fn f2_in_and_not_in_use_the_columns_type() {
	if let Some(app) = app() {
		for (col, value) in [
			("colTimestamptz", r#""2024-01-15T10:30:00+00:00""#),
			("colTimestamp", r#""2024-01-15T10:30:00""#),
			("colInet", r#""192.168.1.1""#),
			("colNumeric", r#""99999999999999.1234560""#),
			("colInt8", r#""+9223372036854775807""#),
			("colUuid", r#""A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11""#),
			("colDate", r#""Jan 15 2024""#),
			("colTime", r#""14:30""#),
			("colBpchar", r#""bpchar    ""#),
			("colInt4", "2147483647"),
			("colFloat8", "1.5"),
			("colInt2", "32767"),
		] {
			for op in ["in", "notIn"] {
				let filter = format!("{{{col}: {{{op}: [{value}]}}}}");
				app.same(&format!("{col} {op}"), &list("typeCoverages", &filter)).await;
			}
		}
		let resp = app
			.same(
				"createdAt in",
				r#"{ assetTeleporteds(filter: {createdAt: {in: ["2024-10-22T08:47:48"]}}) { totalCount } }"#,
			)
			.await;
		assert_eq!(resp["data"]["assetTeleporteds"]["totalCount"], 1);
		let resp = app
			.same(
				"createdAt notIn",
				r#"{ assetTeleporteds(filter: {createdAt: {notIn: ["2024-10-22T08:47:48"]}}) { totalCount } }"#,
			)
			.await;
		assert_eq!(resp["data"]["assetTeleporteds"]["totalCount"], 19);
		// A value the column cannot hold is a database error, not "no match".
		for (name, filter) in [
			("int8 abc in", r#"{colInt8: {in: ["abc"]}}"#),
			("int8 abc notIn", r#"{colInt8: {notIn: ["abc"]}}"#),
			("int2 out of range", "{colInt2: {in: [32767, 40000]}}"),
		] {
			app.rejected(name, &list("typeCoverages", filter), None).await;
		}
	}
	if let Some(edge) = edge() {
		// Numerics and floats written differently match.
		let filters = [
			("amount in", r#"{amount: {in: ["1.5", "1.50", "100", "100.0"]}}"#),
			("ratio in", "{ratio: {in: [5.0, 0.1]}}"),
			("big in", r#"{big: {in: ["042", "+7", "7"]}}"#),
			("ratio notIn", "{ratio: {notIn: [0, 1e-7]}}"),
		];
		edge.all(&cases("items", &filters)).await;
	}
}

// ── F3, U1, U2: relation filters read the requested height ───────────────────

#[tokio::test]
async fn f3_relation_filters_read_the_requested_height() {
	if let Some(app) = app() {
		// `book-1` is "Book One v1" for [100, 500) and "Book One v2" from 500.
		let books = [
			("some v1", r#"{books: {some: {title: {equalTo: "Book One v1"}}}}"#, "300"),
			("some v2", r#"{books: {some: {title: {equalTo: "Book One v2"}}}}"#, "300"),
			("none v1", r#"{books: {none: {title: {equalTo: "Book One v1"}}}}"#, "300"),
			("every not v1", r#"{books: {every: {title: {notEqualTo: "Book One v1"}}}}"#, "300"),
			("not yet created", r#"{books: {some: {id: {equalTo: "book-1"}}}}"#, "50"),
			("none before any", r#"{books: {none: {title: {includes: "One"}}}}"#, "50"),
			("exist before any", "{booksExist: true}", "50"),
			("exist later", "{booksExist: true}", "300"),
			("v1 at 499", r#"{books: {some: {title: {equalTo: "Book One v1"}}}}"#, "499"),
			("v2 at 500", r#"{books: {some: {title: {equalTo: "Book One v2"}}}}"#, "500"),
			(
				"latest",
				r#"{books: {some: {title: {equalTo: "Book One v1"}}}}"#,
				"9223372036854775807",
			),
		];
		for (name, filter, height) in books {
			app.same(name, &at("testAuthors", filter, height, "timestamp")).await;
		}
		let resp = app
			.same(
				"some v1 @300",
				&at(
					"testAuthors",
					r#"{books: {some: {title: {equalTo: "Book One v1"}}}}"#,
					"300",
					"timestamp",
				),
			)
			.await;
		assert_eq!(resp["data"]["testAuthors"]["nodes"], json!([{ "id": "author-alice" }]));
		// Two levels, and the same filter inside a nested connection.
		app.same(
			"creator.books @300",
			&at(
				"testBooks",
				r#"{creator: {books: {some: {title: {equalTo: "Book One v1"}}}}}"#,
				"300",
				"timestamp",
			),
		)
		.await;
		app.same(
			"nested connection @300",
			r#"{ testAuthors(filter: {name: {equalTo: "Alice"}}, timestamp: "300") { nodes { id books(filter: {creator: {books: {some: {title: {includes: "v1"}}}}}, orderBy: ID_ASC) { totalCount nodes { id } } } } }"#,
		)
		.await;
		app.same_vars(
			"height variable",
			r#"query($h: String, $f: TestAuthorFilter) { testAuthors(filter: $f, timestamp: $h, orderBy: ID_ASC) { totalCount nodes { id } } }"#,
			json!({ "h": "300", "f": { "books": { "some": { "title": { "equalTo": "Book One v1" } } } } }),
		)
		.await;
		// The historical value is cast by PostgreSQL: garbage is an error.
		app.rejected(
			"bad height",
			&at("testAuthors", r#"{books: {some: {title: {equalTo: "x"}}}}"#, "abc", "timestamp"),
			None,
		)
		.await;
	}
	let Some(edge) = edge() else { return };
	// `o-1` is "Old Name" for [1, 10) and "New Name" from 10; `i-multi` moves from `o-1` to `o-2`
	// at 10; `i-08` points at an owner that never existed and `i-11` at one that ended at 5.
	for height in ["1", "4", "5", "9", "10", "15", "19", "20", "25", "500", "9223372036854775807"] {
		for (name, conn, filter) in [
			("forward old name", "items", r#"{owner: {name: {equalTo: "Old Name"}}}"#),
			("forward new name", "items", r#"{owner: {name: {equalTo: "New Name"}}}"#),
			("some", "owners", r#"{items: {some: {name: {equalTo: "v1"}}}}"#),
			("every", "owners", "{items: {every: {score: {lessThan: 5}}}}"),
			("none", "owners", "{items: {none: {flag: {equalTo: true}}}}"),
			("itemsExist", "owners", "{itemsExist: true}"),
			("itemsExist false", "owners", "{itemsExist: false}"),
			(
				"two levels",
				"owners",
				r#"{items: {some: {owner: {items: {some: {name: {equalTo: "v2"}}}}}}}"#,
			),
			(
				"one-to-many profile",
				"owners",
				r#"{ownerProfiles: {some: {bio: {includes: "bio"}}}}"#,
			),
			("profile owner", "ownerProfiles", r#"{owner: {name: {startsWith: "Old"}}}"#),
			(
				"transfers",
				"owners",
				r#"{sentTransfers: {some: {value: {greaterThan: "15"}}}, receivedTransfers: {none: {value: {lessThan: "20"}}}}"#,
			),
			("transfer ends", "transfers", r#"{from: {name: {equalTo: "Bob"}}, toExists: true}"#),
		] {
			edge.same(&format!("{name} @{height}"), &at(conn, filter, height, "blockHeight"))
				.await;
		}
	}
	// Intended difference: the `aggregates` filter of a relation counts the child rows at the
	// height. The plugin counts every version of them, so the two services differ where a child
	// changed (`i-multi` moves from `o-1` to `o-2` at 10). The owners it keeps are those whose own
	// `items { aggregates }` at the height say so.
	for height in ["1", "9", "10", "15", "9223372036854775807"] {
		let by_filter = at(
			"owners",
			r#"{items: {aggregates: {distinctCount: {id: {greaterThan: "1"}}}}}"#,
			height,
			"blockHeight",
		);
		let by_count = format!(
			r#"{{ owners(blockHeight: "{height}", orderBy: ID_ASC) {{ nodes {{ id items {{ aggregates {{ distinctCount {{ id }} }} }} }} }} }}"#
		);
		let kept: Vec<String> = edge.rust.query(&by_filter).await["data"]["owners"]["nodes"]
			.as_array()
			.expect("owners")
			.iter()
			.map(|n| n["id"].as_str().unwrap().to_string())
			.collect();
		let counted: Vec<String> = edge.rust.query(&by_count).await["data"]["owners"]["nodes"]
			.as_array()
			.expect("owners")
			.iter()
			.filter(|n| {
				n["items"]["aggregates"]["distinctCount"]["id"]
					.as_str()
					.and_then(|count| count.parse::<u64>().ok())
					.is_some_and(|count| count > 1)
			})
			.map(|n| n["id"].as_str().unwrap().to_string())
			.collect();
		assert_eq!(kept, counted, "aggregates @{height}");
	}
	let by_filter = at(
		"owners",
		r#"{items: {aggregates: {distinctCount: {id: {greaterThan: "2"}}}}}"#,
		"10",
		"blockHeight",
	);
	let (ts, rust) = (edge.ts.query(&by_filter).await, edge.rust.query(&by_filter).await);
	assert_ne!(ts["data"], rust["data"], "the TypeScript service counts the current versions now");
	edge.same(
		"nested connection @5",
		r#"{ owners(filter: {name: {startsWith: "O"}}, blockHeight: "5", orderBy: ID_ASC) { nodes { id items(filter: {owner: {name: {equalTo: "Old Name"}}}, orderBy: ID_ASC) { totalCount nodes { id } } } } }"#,
	)
	.await;

	// Intended difference: `ownerExists` is about the owner at the height. PostGraphile asks
	// whether the row exists in any version, so for `i-11`, whose owner ended at 5, it is true at
	// 9 and at the latest height. The same rows have an owner by `owner: {…}`, which reads the
	// height in both services.
	let ids = |resp: &Value| -> Vec<String> {
		resp["data"]["items"]["nodes"]
			.as_array()
			.unwrap_or_else(|| panic!("no rows: {resp}"))
			.iter()
			.map(|n| n["id"].as_str().unwrap().to_string())
			.collect()
	};
	for height in ["1", "4", "5", "9", "10", "15", "500", "9223372036854775807"] {
		let items = |filter: &str| at("items", filter, height, "blockHeight");
		let with_owner = edge.same(height, &items("{owner: {id: {isNull: false}}}")).await;
		let with_owner = ids(&with_owner);
		let everything = ids(&edge.rust.query(&items("{id: {isNull: false}}")).await);
		let exists = ids(&edge.rust.query(&items("{ownerExists: true}")).await);
		let missing = ids(&edge.rust.query(&items("{ownerExists: false}")).await);
		assert_eq!(exists, with_owner, "ownerExists @{height}");
		let without: Vec<String> =
			everything.into_iter().filter(|id| !with_owner.contains(id)).collect();
		assert_eq!(missing, without, "ownerExists false @{height}");
	}
	let at_nine = at("items", "{ownerExists: true}", "9", "blockHeight");
	assert!(
		ids(&edge.ts.query(&at_nine).await).contains(&"i-11".to_string()),
		"TS looks at old versions"
	);
	assert!(!ids(&edge.rust.query(&at_nine).await).contains(&"i-11".to_string()));
}

// ── F4: a single value where a list is expected ──────────────────────────────

#[tokio::test]
async fn f4_a_single_value_is_a_list_of_one() {
	let Some(app) = app() else { return };
	let filters = [
		("in", r#"{name: {in: "Bob"}}"#),
		("notIn", r#"{name: {notIn: "Bob"}}"#),
		("inInsensitive", r#"{name: {inInsensitive: "BOB"}}"#),
		("notInInsensitive", r#"{name: {notInInsensitive: "BOB"}}"#),
		("in int", "{birthYear: {in: 1903}}"),
		("in id", r#"{id: {in: "author-alice"}}"#),
		("and object", r#"{and: {name: {equalTo: "Bob"}}}"#),
		("or object", r#"{or: {name: {equalTo: "Bob"}}}"#),
	];
	app.all(&cases("testAuthors", &filters)).await;
	let resp = app.same("in", &list("testAuthors", r#"{name: {in: "Bob"}}"#)).await;
	assert_eq!(resp["data"]["testAuthors"]["totalCount"], 1);
	app.all(&cases(
		"typeCoverages",
		&[
			("enum", "{colEnum: {in: active}}"),
			("bigint", r#"{colInt8: {in: "9223372036854775807"}}"#),
		],
	))
	.await;
	app.same_vars(
		"variable",
		"query($f: TestAuthorFilter) { testAuthors(filter: $f, orderBy: ID_ASC) { totalCount nodes { id } } }",
		json!({ "f": { "name": { "in": "Bob" } } }),
	)
	.await;
	app.same_vars(
		"list variable",
		"query($v: [String!]) { testAuthors(filter: {name: {in: $v}}, orderBy: ID_ASC) { totalCount nodes { id } } }",
		json!({ "v": "Bob" }),
	)
	.await;
	if let Some(edge) = edge() {
		edge.all(&cases(
			"owners",
			&[("in", r#"{name: {in: "Bob"}}"#), ("notIn", r#"{name: {notIn: "Bob"}}"#)],
		))
		.await;
	}
}

// ── F5: null and `{}` are errors; an omitted variable is no filter ───────────

#[tokio::test]
async fn f5_null_and_empty_objects_are_errors() {
	let Some(app) = app() else { return };
	for (name, filter) in [
		("filter null", "null"),
		("filter {}", "{}"),
		("column null", "{name: null}"),
		("column {}", "{name: {}}"),
		("equalTo null", "{name: {equalTo: null}}"),
		("in null", "{name: {in: null}}"),
		("isNull null", "{name: {isNull: null}}"),
		("and null", "{and: null}"),
		("or null", "{or: null}"),
		("not null", "{not: null}"),
		("not {}", "{not: {}}"),
		("and [{}]", "{and: [{}]}"),
		("or [{}]", "{or: [{}]}"),
		("relation null", "{books: null}"),
		("relation {}", "{books: {}}"),
		("some {}", "{books: {some: {}}}"),
		("some null", "{books: {some: null}}"),
		("exists null", "{booksExist: null}"),
	] {
		app.rejected(name, &list("testAuthors", filter), None).await;
	}
	app.all_rejected(&[
		("forward null", list("testBooks", "{creator: null}")),
		("forward {}", list("testBooks", "{creator: {}}")),
		("array null", list("typeCoverages", "{colInt4Arr: {contains: null}}")),
		("json {}", list("typeCoverages", "{colJsonb: {equalTo: {}}}")),
		("isNull null on text", list("typeCoverages", "{colText: {isNull: null}}")),
		(
			"aggregates",
			r#"{ testAuthors(filter: {name: {equalTo: null}}) { aggregates { distinctCount { id } } } }"#.to_string(),
		),
		(
			"nested connection null",
			r#"{ testAuthors(first: 1) { nodes { id books(filter: null) { totalCount } } } }"#.to_string(),
		),
		(
			"nested connection {}",
			r#"{ testAuthors(first: 1) { nodes { id books(filter: {}) { totalCount } } } }"#.to_string(),
		),
	])
	.await;
	// An empty list places no condition, `or` as well as `and`: every row matches.
	app.all(&cases(
		"testAuthors",
		&[
			("and []", "{and: []}"),
			("or []", "{or: []}"),
			("not or []", "{not: {or: []}}"),
			("or [x, or []]", r#"{or: [{name: {equalTo: "Bob"}}, {or: []}]}"#),
			("some and []", "{books: {some: {and: []}}}"),
		],
	))
	.await;
}

#[tokio::test]
async fn f5_a_variable_that_is_not_provided() {
	let Some(app) = app() else { return };
	let by_filter = "query($f: TestAuthorFilter) { testAuthors(filter: $f, orderBy: ID_ASC) { totalCount nodes { id } } }";
	// Omitted: no filter at all. `null` and `{}` are rejected.
	let resp = app.same_vars("omitted", by_filter, json!({})).await;
	assert_eq!(resp["data"]["testAuthors"]["totalCount"], 10);
	app.same_vars("set", by_filter, json!({ "f": { "name": { "equalTo": "Bob" } } }))
		.await;
	app.rejected("null", by_filter, Some(json!({ "f": null }))).await;
	app.rejected("empty", by_filter, Some(json!({ "f": {} }))).await;

	let by_name = "query($v: String) { testAuthors(filter: {name: {equalTo: $v}}, orderBy: ID_ASC) { totalCount nodes { id } } }";
	app.same_vars("name set", by_name, json!({ "v": "Bob" })).await;
	app.rejected("name omitted", by_name, Some(json!({}))).await;
	app.rejected("name null", by_name, Some(json!({ "v": null }))).await;
	let with_default = r#"query($v: String = "Eve") { testAuthors(filter: {name: {equalTo: $v}}, orderBy: ID_ASC) { totalCount nodes { id } } }"#;
	app.same_vars("default", with_default, json!({})).await;
	app.rejected("default null", with_default, Some(json!({ "v": null }))).await;
	// The unset operator drops out; the other one still filters.
	app.same_vars(
		"one of two omitted",
		r#"query($v: String) { testAuthors(filter: {name: {equalTo: $v, startsWith: "B"}}, orderBy: ID_ASC) { totalCount nodes { id } } }"#,
		json!({}),
	)
	.await;
}

// ── F6: an always-true branch is not an absent one ───────────────────────────

#[tokio::test]
async fn f6_always_true_branches() {
	let Some(app) = app() else { return };
	let filters = [
		("not notIn []", "{not: {name: {notIn: []}}}"),
		("or notIn []", r#"{or: [{name: {notIn: []}}, {name: {equalTo: "Bob"}}]}"#),
		("every in []", "{books: {every: {id: {in: []}}}}"),
		("some notIn []", "{books: {some: {id: {notIn: []}}}}"),
		("none notIn []", "{books: {none: {id: {notIn: []}}}}"),
		("some in []", "{books: {some: {id: {in: []}}}}"),
		("none in []", "{books: {none: {id: {in: []}}}}"),
		("not in []", "{not: {name: {in: []}}}"),
		("not notInInsensitive []", "{not: {name: {notInInsensitive: []}}}"),
		(
			"or notInInsensitive []",
			r#"{or: [{name: {notInInsensitive: []}}, {name: {equalTo: "Bob"}}]}"#,
		),
		("in []", "{name: {in: []}}"),
		("notIn []", "{name: {notIn: []}}"),
	];
	app.all(&cases("testAuthors", &filters)).await;
	let resp = app
		.same("not notIn []", &list("testAuthors", "{not: {name: {notIn: []}}}"))
		.await;
	assert_eq!(resp["data"]["testAuthors"]["totalCount"], 0);
	let resp = app
		.same("every in []", &list("testAuthors", "{books: {every: {id: {in: []}}}}"))
		.await;
	assert_eq!(resp["data"]["testAuthors"]["totalCount"], 8);
}

// ── F7: intervals ────────────────────────────────────────────────────────────

#[tokio::test]
async fn f7_interval_filters() {
	let Some(app) = app() else { return };
	for op in [
		"equalTo",
		"notEqualTo",
		"distinctFrom",
		"notDistinctFrom",
		"lessThan",
		"greaterThanOrEqualTo",
	] {
		for interval in [
			"{years: 1, months: 2, days: 3, hours: 4, minutes: 5, seconds: 6}",
			"{years: 1, months: 2, days: 3, hours: 4, minutes: 5, seconds: 6.0}",
			"{seconds: 1.5}",
			"{hours: 0}",
		] {
			app.same(
				&format!("{op} {interval}"),
				&list("typeCoverages", &format!("{{colInterval: {{{op}: {interval}}}}}")),
			)
			.await;
		}
	}
	let resp = app
		.same(
			"equalTo",
			&list(
				"typeCoverages",
				"{colInterval: {equalTo: {years: 1, months: 2, days: 3, hours: 4, minutes: 5, seconds: 6}}}",
			),
		)
		.await;
	assert_eq!(resp["data"]["typeCoverages"]["totalCount"], 1);
	app.same(
		"in",
		&list(
			"typeCoverages",
			"{colInterval: {in: [{years: 1, months: 2, days: 3, hours: 4, minutes: 5, seconds: 6}]}}",
		),
	)
	.await;
	app.same_vars(
		"variable",
		"query($f: TypeCoverageFilter) { typeCoverages(filter: $f, orderBy: ID_ASC) { totalCount nodes { id } } }",
		json!({ "f": { "colInterval": { "equalTo": { "years": 1, "months": 2, "days": 3, "hours": 4, "minutes": 5, "seconds": 6.0 } } } }),
	)
	.await;
	app.rejected("empty", &list("typeCoverages", "{colInterval: {equalTo: {}}}"), None)
		.await;
	if let Some(edge) = edge() {
		for op in ["equalTo", "notEqualTo", "lessThan", "greaterThanOrEqualTo", "distinctFrom"] {
			for interval in ["{hours: 1}", "{years: 1}", "{seconds: 0.5}"] {
				edge.same(
					&format!("{op} {interval}"),
					&list("valueRows", &format!("{{cInterval: {{{op}: {interval}}}}}")),
				)
				.await;
			}
		}
		edge.same("in", &list("valueRows", "{cInterval: {in: [{hours: 1}, {minutes: 90}]}}"))
			.await;
	}
}

// ── F8: JSON operands ────────────────────────────────────────────────────────

#[tokio::test]
async fn f8_json_operands() {
	let Some(app) = app() else { return };
	for operand in [
		r#""str""#,
		"true",
		"false",
		r#""{\"nested\": {\"num\": 42}}""#,
		"{nested: {num: 42}}",
		"[1, 2]",
		"42",
		"-1.5",
		"[]",
		r#""42""#,
	] {
		for op in [
			"equalTo",
			"notEqualTo",
			"distinctFrom",
			"notDistinctFrom",
			"lessThan",
			"greaterThan",
			"contains",
			"containedBy",
		] {
			app.same(
				&format!("{op} {operand}"),
				&list("typeCoverages", &format!("{{colJsonb: {{{op}: {operand}}}}}")),
			)
			.await;
		}
	}
	// A string holding JSON text is a JSON string, not the object.
	let resp = app
		.same(
			"json text",
			&list("typeCoverages", r#"{colJsonb: {equalTo: "{\"nested\": {\"num\": 42}}"}}"#),
		)
		.await;
	assert_eq!(resp["data"]["typeCoverages"]["totalCount"], 0);
	for filter in [
		r#"{colJsonb: {in: [{nested: {num: 42}}, "str"]}}"#,
		r#"{colJsonb: {notIn: [{nested: {num: 42}}, "str"]}}"#,
		r#"{colJsonb: {containsKey: "nested"}}"#,
		r#"{colJsonb: {containsKey: "zzz"}}"#,
		r#"{colJsonb: {containsAllKeys: ["nested"]}}"#,
		r#"{colJsonb: {containsAnyKeys: ["zzz", "nested"]}}"#,
		r#"{colJsonb: {containsAnyKeys: "nested"}}"#,
	] {
		app.same(filter, &list("typeCoverages", filter)).await;
	}
	app.same(
		"getRequests.keys",
		r#"{ getRequests(filter: {keys: {equalTo: "str"}}) { totalCount } }"#,
	)
	.await;
	let Some(edge) = edge() else { return };
	edge_json_operands(&edge).await;
}

async fn edge_json_operands(edge: &Pair) {
	for filter in [
		r#"{meta: {equalTo: "just a string"}}"#,
		"{meta: {equalTo: 42}}",
		r#"{meta: {equalTo: "42"}}"#,
		"{meta: {equalTo: true}}",
		"{meta: {contains: {a: 1}}}",
		"{meta: {containedBy: {a: 1, b: {c: [1, 2, 3]}, z: 1}}}",
		r#"{meta: {containsKey: "K"}}"#,
		r#"{meta: {containsAllKeys: ["k", "K"]}}"#,
		r#"{meta: {in: [{v: 1}, "42", true]}}"#,
		r#"{meta: {notIn: [{v: 1}, "42"]}}"#,
	] {
		edge.same(filter, &list("items", filter)).await;
	}
	edge.same_vars(
		"json variable string",
		"query($f: ItemFilter) { items(filter: $f, orderBy: ID_ASC) { totalCount nodes { id } } }",
		json!({ "f": { "meta": { "equalTo": "just a string" } } }),
	)
	.await;
	edge.same_vars(
		"json variable bool",
		"query($f: ItemFilter) { items(filter: $f, orderBy: ID_ASC) { totalCount nodes { id } } }",
		json!({ "f": { "meta": { "equalTo": true } } }),
	)
	.await;
}

// ── F9, relations F17: which relation fields a filter has ────────────────────

#[tokio::test]
async fn f9_relation_filter_fields() {
	let Some(app) = app() else { return };
	let filters = [
		("booksExist true", "testAuthors", "{booksExist: true}"),
		("booksExist false", "testAuthors", "{booksExist: false}"),
		("collections exist", "testAuthors", "{testCollectionsByOwnerIdExist: true}"),
		("collection booksExist", "testCollections", "{booksExist: false}"),
		("collectionExists", "testCollectionBooks", "{collectionExists: false}"),
		("forward", "testBooks", r#"{creator: {name: {equalTo: "Alice"}}}"#),
		("some", "testAuthors", r#"{books: {some: {title: {includes: "One"}}}}"#),
		("none", "testAuthors", r#"{books: {none: {title: {includes: "One"}}}}"#),
		("every", "testAuthors", r#"{books: {every: {title: {includes: "One"}}}}"#),
		(
			"all three",
			"testAuthors",
			r#"{books: {some: {title: {includes: "One"}}, none: {title: {includes: "Three"}}, every: {id: {notEqualTo: "x"}}}}"#,
		),
		(
			"two levels",
			"testAuthors",
			r#"{books: {some: {creator: {books: {some: {title: {includes: "Two"}}}}}}}"#,
		),
		(
			"four levels",
			"testAuthors",
			r#"{books: {some: {creator: {books: {some: {creator: {name: {startsWith: "A"}}}}}}}}"#,
		),
		(
			"with or",
			"testAuthors",
			r#"{or: [{books: {some: {title: {includes: "One"}}}}, {name: {equalTo: "Bob"}}]}"#,
		),
		("with not", "testAuthors", r#"{not: {books: {some: {title: {includes: "One"}}}}}"#),
	];
	for (name, conn, filter) in filters {
		app.same(name, &list(conn, filter)).await;
	}
	// A one-to-one relation of a historical table. `@singleForeignFieldName` names it here and
	// not in the TypeScript service (see `f9_f11_f18_filter_types_match`), so each service is
	// asked under its own name.
	for (name, theirs, ours) in [
		(
			"one-to-one",
			r#"{authoredTestAuthorProfile: {bio: {includes: "mystery"}}}"#,
			r#"{profile: {bio: {includes: "mystery"}}}"#,
		),
		("one-to-one Exists", "{authoredTestAuthorProfileExists: true}", "{profileExists: true}"),
		(
			"one-to-one Exists false",
			"{authoredTestAuthorProfileExists: false}",
			"{profileExists: false}",
		),
	] {
		let ours = app.rust.query(&list("testAuthors", ours)).await;
		assert_same(name, &app.ts.query(&list("testAuthors", theirs)).await, &ours);
		assert!(!has_graphql_errors(&ours), "{name}: {ours}");
	}
	// The same on a table without history, named by the tag both services read.
	if let Some(edge) = edge() {
		for (name, filter) in [
			("one-to-one", r#"{badge: {id: {startsWith: "b"}}}"#),
			("one-to-one Exists", "{badgeExists: true}"),
			("one-to-one Exists false", "{badgeExists: false}"),
		] {
			edge.same(name, &list("namingCreators", filter)).await;
		}
	}
	let resp = app.same("booksExist true", &list("testAuthors", "{booksExist: true}")).await;
	assert_eq!(resp["data"]["testAuthors"]["totalCount"], 2);
	app.same_vars(
		"booksExist variable",
		"query($f: TestAuthorFilter) { testAuthors(filter: $f, orderBy: ID_ASC) { totalCount nodes { id } } }",
		json!({ "f": { "booksExist": true } }),
	)
	.await;
	// A required key has no `…Exists`, and a unique key is not a to-many relation.
	app.all_rejected(&[
		("creatorExists on a required key", list("testBooks", "{creatorExists: true}")),
		("ownerExists on a required key", list("testCollections", "{ownerExists: true}")),
		(
			"to-many filter on a unique key",
			list(
				"testAuthors",
				r#"{testAuthorProfilesByAuthorId: {some: {bio: {includes: "mystery"}}}}"#,
			),
		),
	])
	.await;
}

/// The filter types of the two services agree field by field: the relation fields, the operators
/// of every type and the aggregate filters.
#[tokio::test]
async fn f9_f11_f18_filter_types_match() {
	const QUERY: &str = r#"{ __schema { types { name kind inputFields { name type { kind name ofType { kind name ofType { kind name ofType { kind name } } } } } } } }"#;

	fn type_ref(t: &Value) -> String {
		match t["kind"].as_str() {
			Some("NON_NULL") => format!("{}!", type_ref(&t["ofType"])),
			Some("LIST") => format!("[{}]", type_ref(&t["ofType"])),
			_ => t["name"].as_str().unwrap_or("?").to_string(),
		}
	}

	fn filters(
		resp: &Value,
	) -> std::collections::BTreeMap<String, std::collections::BTreeSet<String>> {
		resp["data"]["__schema"]["types"]
			.as_array()
			.expect("types")
			.iter()
			.filter(|t| {
				t["kind"] == "INPUT_OBJECT" &&
					t["name"].as_str().is_some_and(|n| {
						n.ends_with("Filter") ||
							n.ends_with("RangeInput") ||
							n.ends_with("RangeBoundInput") ||
							n == "IntervalInput"
					})
			})
			.map(|t| {
				let fields = t["inputFields"]
					.as_array()
					.map(|fields| {
						fields
							.iter()
							.map(|f| {
								format!(
									"{}: {}",
									f["name"].as_str().unwrap_or("?"),
									type_ref(&f["type"])
								)
							})
							.collect()
					})
					.unwrap_or_default();
				(t["name"].as_str().unwrap_or("?").to_string(), fields)
			})
			.collect()
	}

	// One-to-one relations that `@singleForeignFieldName` names here. The TypeScript service does
	// not know that spelling of the tag and names them after the table: (filter, its name, ours).
	const TAG_NAMED: &[(&str, &str, &str)] = &[
		("TestAuthorFilter", "authoredTestAuthorProfile", "profile"),
		("TestOrderFilter", "testOrderReceiptByOrderId", "receipt"),
	];
	let renamed = |filter: &str, field: &String| -> String {
		for (in_filter, theirs, ours) in TAG_NAMED {
			let rest = field.strip_prefix(theirs).filter(|_| filter == *in_filter);
			if let Some(rest) = rest.filter(|r| r.starts_with(':') || r.starts_with("Exists:")) {
				return format!("{ours}{rest}");
			}
		}
		field.clone()
	};

	for pair in [app(), edge()].into_iter().flatten() {
		let (mut ts, rust) =
			(filters(&pair.ts.query(QUERY).await), filters(&pair.rust.query(QUERY).await));
		for (name, fields) in &mut ts {
			*fields = fields.iter().map(|field| renamed(name, field)).collect();
		}
		for (name, ts_fields) in &ts {
			// The `having` filters belong to grouped aggregates, not to `filter`.
			if name.starts_with("Having") {
				continue;
			}
			// The reference offers the columns the schema hides in the `aggregates` filter of a
			// relation (`ACCEPTED` in `parity_schema.rs`).
			let ts_fields: std::collections::BTreeSet<String> = ts_fields
				.iter()
				.filter(|field| {
					!["_id:", "_blockRange:", "secret"]
						.iter()
						.any(|hidden| field.starts_with(hidden))
				})
				.cloned()
				.collect();
			let ts_fields = &ts_fields;
			let Some(rust_fields) = rust.get(name) else {
				panic!("filter type {name} is missing");
			};
			assert_eq!(
				ts_fields.difference(rust_fields).collect::<Vec<_>>(),
				Vec::<&String>::new(),
				"{name}: fields only the TypeScript service has"
			);
			assert_eq!(
				rust_fields.difference(ts_fields).collect::<Vec<_>>(),
				Vec::<&String>::new(),
				"{name}: fields only this service has"
			);
		}
		for name in rust.keys() {
			assert!(ts.contains_key(name), "filter type {name} exists only here");
		}
	}
}

// ── F10: the search connection takes a filter ────────────────────────────────

/// The `filter` argument of a search connection is registered with the search field, which the
/// connection area owns: this test starts to compare once the argument exists. The filter itself
/// is the entity's `{Entity}Filter`, compiled against the table the search function returns with
/// `sql::filter::build_filter_sql`, like any other connection's.
#[tokio::test]
async fn f10_search_takes_a_filter() {
	let Some(app) = app() else { return };
	let schema = app
		.rust
		.query(r#"{ __type(name: "Query") { fields { name args { name } } } }"#)
		.await;
	let has_filter = schema["data"]["__type"]["fields"]
		.as_array()
		.and_then(|fields| fields.iter().find(|f| f["name"] == "searchTestBooks"))
		.is_some_and(|field| {
			field["args"]
				.as_array()
				.is_some_and(|args| args.iter().any(|a| a["name"] == "filter"))
		});
	if !has_filter {
		eprintln!("SKIP: the search field has no `filter` argument yet (connection area).");
		return;
	}
	for gql in [
		r#"{ searchTestBooks(search: "book", filter: {title: {includes: "Two"}}) { totalCount nodes { id } } }"#,
		r#"{ searchTestBooks(search: "book", filter: {creator: {name: {equalTo: "Alice"}}}) { totalCount nodes { id } } }"#,
		r#"{ searchTestBooks(search: "book", filter: {title: {in: ["Book Two"]}}) { totalCount nodes { id } } }"#,
	] {
		app.same(gql, gql).await;
	}
}

// ── F11: operators every type has ────────────────────────────────────────────

#[tokio::test]
async fn f11_operators_the_types_were_missing() {
	let Some(edge) = edge() else { return };
	let mut gqls = vec![];
	for op in ["in", "notIn"] {
		gqls.push(("flag", list("items", &format!("{{flag: {{{op}: [true]}}}}"))));
	}
	for op in [
		"lessThan",
		"lessThanOrEqualTo",
		"greaterThan",
		"greaterThanOrEqualTo",
		"distinctFrom",
		"notDistinctFrom",
	] {
		gqls.push(("flag", list("items", &format!("{{flag: {{{op}: false}}}}"))));
		gqls.push(("status", list("items", &format!("{{status: {{{op}: ACTIVE}}}}"))));
		gqls.push(("kind", list("items", &format!("{{kind: {{{op}: Small}}}}"))));
	}
	gqls.push(("enum in single", list("items", "{status: {in: ACTIVE}}")));
	gqls.push(("enum notIn", list("items", "{status: {notIn: [ACTIVE, INACTIVE]}}")));
	for op in [
		"contains",
		"containsOrEqualTo",
		"containedBy",
		"containedByOrEqualTo",
		"containsOrContainedBy",
	] {
		for address in ["192.168.1.5", "192.168.0.0/16", "192.168.1.5/24", "::1", "0.0.0.0/0"] {
			gqls.push(("inet", list("valueRows", &format!(r#"{{cInet: {{{op}: "{address}"}}}}"#))));
		}
	}
	for (name, gql) in &gqls {
		edge.same(&format!("{name}: {gql}"), gql).await;
	}
	let Some(app) = app() else { return };
	for op in ["lessThan", "greaterThanOrEqualTo", "distinctFrom"] {
		app.same(op, &list("typeCoverages", &format!("{{colEnum: {{{op}: active}}}}")))
			.await;
		app.same(op, &list("typeCoverages", &format!("{{colBool: {{{op}: true}}}}")))
			.await;
	}
	for op in ["contains", "containedBy", "containsOrEqualTo"] {
		app.same(
			op,
			&list("typeCoverages", &format!(r#"{{colInet: {{{op}: "192.168.0.0/16"}}}}"#)),
		)
		.await;
	}
}

// ── F12: a column whose name is not the snake case of its field ──────────────

#[tokio::test]
async fn f12_columns_with_other_names() {
	let Some(app) = app() else { return };
	for gql in [
		r#"{ _globals(filter: {chainId: {equalTo: "1"}}) { totalCount } }"#,
		"{ _globals(filter: {createdAt: {isNull: false}}) { totalCount } }",
		"{ _globals(filter: {rewindTimestamp: {isNull: true}}) { totalCount } }",
		r#"{ _globals(filter: {chainId: {in: ["1", "2"]}}) { totalCount } }"#,
		r#"{ _globals(filter: {or: [{chainId: {equalTo: "1"}}, {updatedAt: {isNull: true}}]}) { totalCount } }"#,
	] {
		app.same(gql, gql).await;
	}
	if let Some(edge) = edge() {
		// Reserved words, and irregular tables with columns such as `u_r_l`.
		edge.all(&cases(
			"reservedWords",
			&[
				("from", r#"{from: {equalTo: "x"}}"#),
				("order", "{order: {greaterThan: 0}}"),
				("end", "{end: {isNull: false}}"),
				("group in", r#"{group: {in: ["a", "b"]}}"#),
				("or", r#"{or: [{select: {isNull: true}}, {table: {includes: "t"}}]}"#),
			],
		))
		.await;
		edge.all(&cases(
			"people",
			&[("url", r#"{uRL: {includes: "%"}}"#), ("camel", "{camelCase: {isNull: false}}")],
		))
		.await;
	}
}

// ── F13: a value PostgreSQL rejects is an error on the field ─────────────────

#[tokio::test]
async fn f13_rejected_values_are_errors() {
	let Some(app) = app() else { return };
	for (name, filter) in [
		("bigint", r#"{colInt8: {equalTo: "abc"}}"#),
		("uuid", r#"{colUuid: {in: ["nope"]}}"#),
		("date", r#"{colDate: {equalTo: "not a date"}}"#),
		("smallint range", "{colInt2: {equalTo: 40000}}"),
		("inet", r#"{colInet: {equalTo: "999.1.1.1"}}"#),
	] {
		app.rejected(name, &list("typeCoverages", filter), None).await;
	}
	// A failing field does not take the other fields down with it.
	let gql = r#"{ ok: testAuthors(filter: {name: {equalTo: "Alice"}}) { totalCount } bad: typeCoverages(filter: {colInt8: {equalTo: "abc"}}) { totalCount } }"#;
	let (ts, rust) = (app.ts.query(gql).await, app.rust.query(gql).await);
	assert!(has_errors(&ts) && has_errors(&rust));
	assert_eq!(ts["data"]["ok"], rust["data"]["ok"]);
}

// ── F14: a value of the wrong kind is rejected ───────────────────────────────

#[tokio::test]
async fn f14_a_value_of_the_wrong_kind_is_rejected() {
	let Some(app) = app() else { return };
	for (name, filter) in [
		("column string", r#"{name: "Bob"}"#),
		("filter string", r#""x""#),
		("filter list", r#"[{name: {equalTo: "Bob"}}]"#),
		("column list", r#"{name: [{equalTo: "Bob"}]}"#),
		("and string", r#"{and: "x"}"#),
		("not list", r#"{not: [{name: {equalTo: "Bob"}}]}"#),
		("some string", r#"{books: {some: "x"}}"#),
		("relation string", r#"{creator: "x"}"#),
	] {
		app.rejected(name, &list("testAuthors", filter), None).await;
	}
}

// ── F15: relation aggregates, and the scalars the filters use ────────────────

#[tokio::test]
async fn f15_relation_aggregates() {
	let Some(app) = app() else { return };
	for (name, filter) in [
		("distinctCount", r#"{books: {aggregates: {distinctCount: {title: {greaterThan: "1"}}}}}"#),
		(
			"filter and distinctCount",
			r#"{books: {aggregates: {filter: {title: {includes: "Three"}}, distinctCount: {id: {equalTo: "1"}}}}}"#,
		),
		("no children", r#"{books: {aggregates: {distinctCount: {id: {equalTo: "0"}}}}}"#),
		("isNull", "{books: {aggregates: {distinctCount: {id: {isNull: false}}}}}"),
		("in", r#"{books: {aggregates: {distinctCount: {id: {in: ["1", "2"]}}}}}"#),
		(
			"with some",
			r#"{books: {aggregates: {distinctCount: {id: {greaterThan: "1"}}}, some: {title: {includes: "One"}}}}"#,
		),
	] {
		app.same(name, &list("testAuthors", filter)).await;
	}
	// The reference offers the hidden `_id` here, and compares it. This service does not.
	let hidden =
		list("testAuthors", r#"{books: {aggregates: {distinctCount: {_id: {greaterThan: "1"}}}}}"#);
	assert!(!has_errors(&app.ts.query(&hidden).await), "the reference answers it");
	assert!(has_errors(&app.rust.query(&hidden).await), "a hidden column was accepted");
	// Intended difference: the child rows are those at the height, as for every other relation
	// filter. The plugin matches them by key alone and counts every version: Alice's books have 4
	// titles over all versions (`book-1` is "Book One v1" and then "Book One v2") and 3 now.
	async fn alice(client: &TestClient, titles: &str, height: Option<&str>) -> usize {
		let filter = format!(
			r#"{{books: {{aggregates: {{distinctCount: {{title: {{equalTo: "{titles}"}}}}}}}}}}"#
		);
		let query = match height {
			Some(height) => at("testAuthors", &filter, height, "timestamp"),
			None => list("testAuthors", &filter),
		};
		let resp = client.query(&query).await;
		resp["data"]["testAuthors"]["nodes"].as_array().expect("nodes").len()
	}
	assert_eq!(alice(&app.ts, "4", None).await, 1, "TS counts every version");
	assert_eq!(alice(&app.ts, "3", None).await, 0);
	assert_eq!(alice(&app.rust, "4", None).await, 0);
	assert_eq!(alice(&app.rust, "3", None).await, 1);
	// Before the first book of Alice there is nothing of hers to count.
	assert_eq!(alice(&app.ts, "4", Some("50")).await, 1);
	assert_eq!(alice(&app.rust, "4", Some("50")).await, 0);

	for (name, filter) in [
		("only a filter", r#"{books: {aggregates: {filter: {title: {includes: "Three"}}}}}"#),
		("empty", "{books: {aggregates: {}}}"),
	] {
		app.rejected(name, &list("testAuthors", filter), None).await;
	}

	let Some(edge) = edge() else { return };
	// A child table without history reads the same rows in both services, and `distinctCount` was
	// not changed: they must agree on every operator, with the reference itself.
	for (name, filter) in [
		(
			"children distinct note",
			r#"{children: {aggregates: {distinctCount: {note: {equalTo: "2"}}}}}"#,
		),
		(
			"children distinct id",
			r#"{children: {aggregates: {distinctCount: {id: {greaterThan: "1"}}}}}"#,
		),
		(
			"children distinct none",
			r#"{children: {aggregates: {distinctCount: {id: {equalTo: "0"}}}}}"#,
		),
		(
			"children distinct in",
			r#"{children: {aggregates: {distinctCount: {id: {in: ["1", "2"]}}}}}"#,
		),
		(
			"children filtered",
			r#"{children: {aggregates: {filter: {note: {includes: "a"}}, distinctCount: {id: {equalTo: "1"}}}}}"#,
		),
	] {
		edge.same(name, &list("plainParents", filter)).await;
	}
	// Every aggregate, typed as PostGraphile types it: sums and counts are strings, minimums keep
	// the column's type. The services differ twice here, by intent. `items` is a table with
	// history, and the plugin counts every version of a child where this service counts those at
	// the height. And `sum`, `min`, `max` and `average` are compared as text in the plugin, and
	// here as the numbers they are. So the owners that are kept are compared with what `items {
	// aggregates }` says of each owner, which reads the same child rows, and the services must
	// still agree on what they reject.
	for (spec, col, one, zero, hundred, two) in [
		("sum", "score", r#""1""#, r#""0""#, r#""100""#, r#""2""#),
		("min", "score", "1", "0", "100", "2"),
		("max", "big", r#""1""#, r#""0""#, r#""100""#, r#""2""#),
		("average", "ratio", "1", "0", "100", "2"),
		("stddevSample", "amount", r#""1""#, r#""0""#, r#""100""#, r#""2""#),
		("stddevPopulation", "ratio4", "1", "0", "100", "2"),
		("varianceSample", "score", r#""1""#, r#""0""#, r#""100""#, r#""2""#),
		("variancePopulation", "ratio", "1", "0", "100", "2"),
		("distinctCount", "name", r#""1""#, r#""0""#, r#""100""#, r#""2""#),
		("sum", "amount", r#""1""#, r#""0""#, r#""100""#, r#""2""#),
	] {
		let owners = edge
			.rust
			.query(&format!(
				"{{ owners(orderBy: ID_ASC) {{ nodes {{ id items {{ aggregates {{ {spec} {{ {col} }} }} }} }} }} }}"
			))
			.await;
		// A `NaN` or an infinity is an error in a `Float` field, in both services, and is no value
		// to compare here: the owners that have one are left out of both sides.
		let unreadable: Vec<usize> = owners["errors"]
			.as_array()
			.map(|errors| {
				errors
					.iter()
					.filter_map(|e| e["path"][2].as_u64())
					.map(|i| i as usize)
					.collect()
			})
			.unwrap_or_default();
		let values: Vec<(String, Value)> = owners["data"]["owners"]["nodes"]
			.as_array()
			.unwrap_or_else(|| panic!("{spec}.{col}: {owners}"))
			.iter()
			.enumerate()
			.filter(|(index, _)| !unreadable.contains(index))
			.map(|(_, owner)| {
				let id = owner["id"].as_str().unwrap().to_string();
				(id, owner["items"]["aggregates"][spec][col].clone())
			})
			.collect();
		for (op, operand) in [
			("greaterThan", one.to_string()),
			("equalTo", zero.to_string()),
			("lessThan", hundred.to_string()),
			("isNull", "true".to_string()),
			("in", format!("[{one}, {two}]")),
		] {
			let filter =
				format!("{{items: {{aggregates: {{{spec}: {{{col}: {{{op}: {operand}}}}}}}}}}}");
			let query = list("owners", &filter);
			let (ts, rust) = (edge.ts.query(&query).await, edge.rust.query(&query).await);
			let name = format!("{spec}.{col} {op}");
			if has_errors(&ts) {
				assert_same(&name, &ts, &rust);
				continue;
			}
			let operand: Value = serde_json::from_str(&operand).unwrap();
			let expected: Vec<&str> = values
				.iter()
				.filter(|(_, value)| matches_aggregate(op, value, &operand))
				.map(|(id, _)| id.as_str())
				.collect();
			let kept: Vec<&str> = rust["data"]["owners"]["nodes"]
				.as_array()
				.unwrap_or_else(|| panic!("{name}: {rust}"))
				.iter()
				.map(|n| n["id"].as_str().unwrap())
				.filter(|id| values.iter().any(|(known, _)| known == id))
				.collect();
			assert_eq!(kept, expected, "{name}: {operand}");
		}
	}
	// Two aggregates of one relation are both required.
	async fn owners(rust: &TestClient, filter: &str) -> Vec<String> {
		let resp = rust.query(&list("owners", filter)).await;
		resp["data"]["owners"]["nodes"]
			.as_array()
			.unwrap_or_else(|| panic!("{filter}: {resp}"))
			.iter()
			.map(|n| n["id"].as_str().unwrap().to_string())
			.collect()
	}
	let sum =
		owners(&edge.rust, r#"{items: {aggregates: {sum: {score: {greaterThan: "0"}}}}}"#).await;
	let distinct =
		owners(&edge.rust, r#"{items: {aggregates: {distinctCount: {id: {greaterThan: "1"}}}}}"#)
			.await;
	let both = owners(
		&edge.rust,
		r#"{items: {aggregates: {sum: {score: {greaterThan: "0"}}, distinctCount: {id: {greaterThan: "1"}}}}}"#,
	)
	.await;
	assert!(!sum.is_empty() && !distinct.is_empty());
	assert_eq!(both, sum.iter().filter(|id| distinct.contains(id)).cloned().collect::<Vec<_>>());
	edge.all(&cases(
		"owners",
		&[
			(
				"filter",
				r#"{items: {aggregates: {filter: {flag: {equalTo: true}}, distinctCount: {id: {greaterThan: "0"}}}}}"#,
			),
			(
				"filter on a relation",
				r#"{items: {aggregates: {filter: {owner: {name: {startsWith: "N"}}}, distinctCount: {id: {greaterThan: "0"}}}}}"#,
			),
			("events", r#"{events: {aggregates: {distinctCount: {id: {greaterThan: "200"}}}}}"#),
			("sum of events", r#"{events: {aggregates: {sum: {val: {greaterThan: "3"}}}}}"#),
		],
	))
	.await;
	// The reference offers the hidden `_block_range` here, and compares it. This service does not.
	let hidden = list(
		"owners",
		r#"{items: {aggregates: {distinctCount: {_blockRange: {greaterThan: "0"}}}}}"#,
	);
	assert!(!has_errors(&edge.ts.query(&hidden).await), "the reference answers it");
	assert!(has_errors(&edge.rust.query(&hidden).await), "a hidden column was accepted");
	edge.all(&cases(
		"plainParents",
		&[
			(
				"not historical",
				r#"{children: {aggregates: {distinctCount: {id: {equalTo: "2"}}}}}"#,
			),
			("zero", r#"{children: {aggregates: {distinctCount: {id: {equalTo: "0"}}}}}"#),
		],
	))
	.await;
	edge.rejected(
		"empty",
		&list("owners", "{items: {aggregates: {filter: {flag: {equalTo: true}}}}}"),
		None,
	)
	.await;
}

#[tokio::test]
async fn f15_a_uuid_is_validated() {
	let Some(app) = app() else { return };
	// PostgreSQL would take the braces, PostGraphile does not.
	for value in [
		"{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
		"nope",
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
		"urn:uuid:a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
	] {
		let filter = format!(r#"{{colUuid: {{equalTo: "{value}"}}}}"#);
		app.rejected(value, &list("typeCoverages", &filter), None).await;
	}
	for value in ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "A0EEBC999C0B4EF8BB6D6BB9BD380A11"] {
		let filter = format!(r#"{{colUuid: {{equalTo: "{value}"}}}}"#);
		app.same(value, &list("typeCoverages", &filter)).await;
	}
}

// ── F18: columns PostGraphile has no filter for ──────────────────────────────

#[tokio::test]
async fn f18_columns_without_a_filter() {
	let Some(app) = app() else { return };
	for col in [
		"colJson",
		"colBytea",
		"colCidr",
		"colMacaddr",
		"colPoint",
		"colBox",
		"colByteaArr",
		"colMacaddrArr",
	] {
		app.rejected(col, &list("typeCoverages", &format!(r#"{{{col}: {{equalTo: "1"}}}}"#)), None)
			.await;
	}
	app.rejected("_tsv", &list("testBooks", r#"{_tsv: {equalTo: "x"}}"#), None)
		.await;
	// An `oid` is a `BigFloat`: it has no string operators, and the number ones work.
	app.rejected("oid like", &list("typeCoverages", r#"{colOid: {includes: "1"}}"#), None)
		.await;
	app.all(&cases(
		"typeCoverages",
		&[
			("oid equalTo", r#"{colOid: {equalTo: "1"}}"#),
			("oid lessThan", r#"{colOid: {lessThan: "100000"}}"#),
		],
	))
	.await;
	if let Some(edge) = edge() {
		for col in ["metaJson", "data"] {
			edge.rejected(col, &list("items", &format!(r#"{{{col}: {{equalTo: "x"}}}}"#)), None)
				.await;
		}
		for col in ["cCidr", "cMac", "cPoint", "cBytea", "cTsv", "cBox"] {
			edge.rejected(
				col,
				&list("valueRows", &format!(r#"{{{col}: {{equalTo: "x"}}}}"#)),
				None,
			)
			.await;
		}
	}
}

// ── U2, U3: dangling keys, whole-number floats ───────────────────────────────

#[tokio::test]
async fn u2_a_dangling_key_does_not_exist() {
	let Some(edge) = edge() else { return };
	// `i-08` points at an owner that never existed; the key is set, the owner is not there. `i-11`
	// points at an owner that ended at 5: PostGraphile finds the old version, so it does not look
	// like a dangling key there; here only the owner at the height counts, and at the latest height
	// there is none (see F3).
	let ids = |resp: &Value| -> Vec<String> {
		resp["data"]["items"]["nodes"]
			.as_array()
			.expect("nodes")
			.iter()
			.filter_map(|n| n["id"].as_str().map(str::to_string))
			.collect()
	};
	let query = list("items", "{ownerExists: false}");
	let (ts, rust) = (ids(&edge.ts.query(&query).await), ids(&edge.rust.query(&query).await));
	assert_eq!(ts, ["i-07", "i-08"]);
	assert_eq!(rust, ["i-07", "i-08", "i-11"]);
	let query = list("items", "{ownerExists: true}");
	let (ts, rust) = (ids(&edge.ts.query(&query).await), ids(&edge.rust.query(&query).await));
	assert_eq!(ts.len(), rust.len() + 1, "{ts:?} {rust:?}");
	assert!(ts.contains(&"i-11".to_string()) && !rust.contains(&"i-11".to_string()));
	edge.same("owner matches", &list("items", "{owner: {id: {isNull: false}}}"))
		.await;
	edge.all(&cases(
		"plainChildren",
		&[
			("parentExists false", "{parentExists: false}"),
			("parentExists true", "{parentExists: true}"),
		],
	))
	.await;
}

#[tokio::test]
async fn u3_floats_written_as_whole_numbers() {
	let Some(edge) = edge() else { return };
	for col in ["ratio", "ratio4"] {
		for value in ["5", "5.0", "0", "1e-7", "0.1", "-0.0", "100"] {
			for op in ["in", "notIn"] {
				edge.same(
					&format!("{col} {op} {value}"),
					&list("items", &format!("{{{col}: {{{op}: [{value}]}}}}")),
				)
				.await;
			}
			edge.same(
				&format!("{col} {value}"),
				&list("items", &format!("{{{col}: {{equalTo: {value}}}}}")),
			)
			.await;
		}
	}
}

// ── Ranges, points and arrays of enums (U4) ──────────────────────────────────

#[tokio::test]
async fn ranges_points_and_arrays_of_enums() {
	let Some(edge) = edge() else { return };
	let ranges = [
		(
			"rInt",
			vec![
				"{start: {value: 1, inclusive: true}, end: {value: 10, inclusive: false}}",
				"{start: {value: 5, inclusive: true}, end: {value: 6, inclusive: true}}",
				"{start: {value: 10, inclusive: true}}",
				"{end: {value: 3, inclusive: false}}",
				"{start: null, end: null}",
				"{start: {value: 1, inclusive: false}, end: {value: 10, inclusive: true}}",
			],
			"5",
		),
		(
			"rBig",
			vec![
				r#"{start: {value: "1", inclusive: true}}"#,
				r#"{start: {value: "-5", inclusive: true}, end: {value: "7", inclusive: false}}"#,
			],
			r#""3""#,
		),
		(
			"rNum",
			vec![
				r#"{start: {value: "1.5", inclusive: true}, end: {value: "2.5", inclusive: true}}"#,
			],
			r#""2""#,
		),
		(
			"rTs",
			vec![
				r#"{start: {value: "2024-01-15T10:00:00", inclusive: true}, end: {value: "2024-01-15T11:00:00", inclusive: false}}"#,
				r#"{end: {value: "2024-01-01T00:00:00", inclusive: false}}"#,
			],
			r#""2024-01-15T10:30:00""#,
		),
		(
			"rDate",
			vec![
				r#"{start: {value: "2024-01-01", inclusive: true}, end: {value: "2024-02-01", inclusive: false}}"#,
			],
			r#""2024-01-10""#,
		),
	];
	for (col, values, member) in ranges {
		for op in [
			"equalTo",
			"notEqualTo",
			"distinctFrom",
			"notDistinctFrom",
			"lessThan",
			"greaterThanOrEqualTo",
			"contains",
			"containedBy",
			"overlaps",
			"strictlyLeftOf",
			"strictlyRightOf",
			"notExtendsRightOf",
			"notExtendsLeftOf",
			"adjacentTo",
		] {
			for value in &values {
				edge.same(
					&format!("{col} {op} {value}"),
					&list("valueRows", &format!("{{{col}: {{{op}: {value}}}}}")),
				)
				.await;
			}
		}
		edge.same(
			&format!("{col} containsElement"),
			&list("valueRows", &format!("{{{col}: {{containsElement: {member}}}}}")),
		)
		.await;
		edge.same(
			&format!("{col} in"),
			&list("valueRows", &format!("{{{col}: {{in: [{}]}}}}", values.join(", "))),
		)
		.await;
		edge.same(
			&format!("{col} isNull"),
			&list("valueRows", &format!("{{{col}: {{isNull: true}}}}")),
		)
		.await;
	}
	// Arrays of ranges, enums, intervals and money; arrays of points exist but PostgreSQL cannot
	// compare points, which is an error on both sides.
	edge.all(&cases(
		"valueRows",
		&[
			(
				"aRange contains",
				"{aRange: {contains: [{start: {value: 1, inclusive: true}, end: {value: 5, inclusive: false}}]}}",
			),
			("aRange anyEqualTo", "{aRange: {anyEqualTo: {start: {value: 7, inclusive: true}}}}"),
			("aRange equalTo", "{aRange: {equalTo: []}}"),
			("aState contains", "{aState: {contains: [open]}}"),
			("aState anyEqualTo", "{aState: {anyEqualTo: half_open}}"),
			("aState equalTo", "{aState: {equalTo: [open, half_open]}}"),
			("aState overlaps single", "{aState: {overlaps: open}}"),
			("aInterval anyEqualTo", "{aInterval: {anyEqualTo: {hours: 1}}}"),
			("aInterval contains", "{aInterval: {contains: [{hours: 1}]}}"),
			("aMoney anyEqualTo", "{aMoney: {anyEqualTo: 1.5}}"),
			("aOid anyEqualTo", r#"{aOid: {anyEqualTo: "12345"}}"#),
			("aPoint isNull", "{aPoint: {isNull: true}}"),
			("cMoney", "{cMoney: {in: [12.34, 0.01]}}"),
			("cOid", r#"{cOid: {in: ["0", "12345"]}}"#),
			("state", "{state: {in: [open, CLOSED]}}"),
			("state lessThan", "{state: {lessThan: open}}"),
		],
	))
	.await;
	edge.all_rejected(&cases(
		"valueRows",
		&[
			("aPoint equalTo", "{aPoint: {equalTo: [{x: 1, y: 2}]}}"),
			("aPoint anyEqualTo", "{aPoint: {anyEqualTo: {x: 1, y: 2}}}"),
		],
	))
	.await;
}

// ── U4: `citext` columns ─────────────────────────────────────────────────────

/// `filter_notes` comes from `tests/fixtures/edge_filters.sql`; without it there is nothing to
/// compare.
#[tokio::test]
async fn u4_citext_columns() {
	let Some(edge) = edge() else { return };
	let has_table = edge.ts.query(r#"{ __type(name: "Query") { fields { name } } }"#).await["data"]
		["__type"]["fields"]
		.as_array()
		.is_some_and(|fields| fields.iter().any(|f| f["name"] == "filterNotes"));
	if !has_table {
		eprintln!("SKIP: tests/fixtures/edge_filters.sql is not loaded.");
		return;
	}
	let mut filters = vec![];
	for op in [
		"equalTo",
		"notEqualTo",
		"distinctFrom",
		"lessThan",
		"greaterThanOrEqualTo",
		"includes",
		"notIncludes",
		"startsWith",
		"endsWith",
		"like",
		"includesInsensitive",
		"likeInsensitive",
		"equalToInsensitive",
		"notEqualToInsensitive",
		"lessThanInsensitive",
		"greaterThanInsensitive",
	] {
		for value in ["hello", "HELLO", "50%_off", "%", "_", "wor"] {
			filters.push(format!(r#"{{label: {{{op}: "{value}"}}}}"#));
		}
	}
	for op in ["in", "notIn", "inInsensitive", "notInInsensitive"] {
		for value in [r#"["hello"]"#, r#"["HELLO", "World"]"#, "[]", r#""hello""#] {
			filters.push(format!("{{label: {{{op}: {value}}}}}"));
		}
	}
	for op in ["equalTo", "notEqualTo", "contains", "containedBy", "overlaps", "distinctFrom"] {
		for value in [r#"["alpha"]"#, r#"["ALPHA", "beta"]"#, "[]", r#"["a_b"]"#, r#""alpha""#] {
			filters.push(format!("{{tags: {{{op}: {value}}}}}"));
		}
	}
	for op in ["anyEqualTo", "anyNotEqualTo", "anyLessThan"] {
		for value in [r#""alpha""#, r#""ALPHA""#, r#""a_b""#] {
			filters.push(format!("{{tags: {{{op}: {value}}}}}"));
		}
	}
	for filter in &filters {
		edge.same(filter, &list("filterNotes", filter)).await;
	}
	// A case-sensitive operator sees the case, an insensitive one does not.
	let exact = edge
		.same("equalTo", &list("filterNotes", r#"{label: {equalTo: "hello"}}"#))
		.await;
	assert_eq!(exact["data"]["filterNotes"]["totalCount"], 1);
	let insensitive = edge
		.same(
			"equalToInsensitive",
			&list("filterNotes", r#"{label: {equalToInsensitive: "hello"}}"#),
		)
		.await;
	assert_eq!(insensitive["data"]["filterNotes"]["totalCount"], 3);
}

// ── A unique index is not a unique constraint ────────────────────────────────

#[tokio::test]
async fn a_unique_index_is_a_to_many_filter() {
	let Some(edge) = edge() else { return };
	// `naming_profiles.creator_id` has a unique index and no constraint: the relation *field* is a
	// single record, but the filter plugin looks at constraints only, so its filter is to-many.
	edge.all(&cases(
		"namingCreators",
		&[
			("to-many", r#"{namingProfilesByCreatorId: {some: {id: {isNull: false}}}}"#),
			("exist", "{namingProfilesByCreatorIdExist: true}"),
			("none", r#"{namingProfilesByCreatorId: {none: {id: {isNull: false}}}}"#),
			(
				"aggregates",
				r#"{namingProfilesByCreatorId: {aggregates: {distinctCount: {id: {greaterThan: "0"}}}}}"#,
			),
		],
	))
	.await;
	// A unique constraint gives the single form.
	edge.all(&cases(
		"namingCreators",
		&[("badge exists", "{badgeExists: true}"), ("badge", "{badge: {id: {isNull: false}}}")],
	))
	.await;
	edge.all_rejected(&cases(
		"namingCreators",
		&[("single form on an index", "{namingProfilesByCreatorIdExists: true}")],
	))
	.await;
}

// ── Nested connections take the same filters ─────────────────────────────────

#[tokio::test]
async fn nested_connection_filters() {
	let Some(app) = app() else { return };
	for (name, filter) in [
		("column", r#"{title: {includes: "One"}}"#),
		("in", r#"{id: {in: "book-1"}}"#),
		("or", r#"{or: [{title: {includes: "One"}}, {title: {includes: "Two"}}]}"#),
		("relation", r#"{creator: {name: {equalTo: "Alice"}}}"#),
		("not", r#"{not: {title: {includes: "One"}}}"#),
		("wildcard", r#"{title: {includes: "_"}}"#),
		("every []", "{creator: {books: {every: {id: {in: []}}}}}"),
	] {
		app.same(
			name,
			&format!(
				"{{ testAuthors(first: 3, orderBy: ID_ASC) {{ nodes {{ id books(filter: {filter}, orderBy: ID_ASC) {{ totalCount nodes {{ id }} }} }} }} }}"
			),
		)
		.await;
	}
}
