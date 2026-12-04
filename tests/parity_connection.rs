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

//! Connections — ordering, cursors, limits, `distinct`, page info, nested, many-to-many and
//! search connections, historical values and how a failing field is reported — compared with the
//! TypeScript service case by case. Comparisons are strict: row order, cursors (byte for byte) and
//! JSON types count.
//!
//! One test per finding of the audit (`pagination` F1–F29 and U1–U3, `relations`, `aggregates`,
//! `types`, `http` findings that concern connections). `edge.events` has 250 rows with ties and
//! NULLs and `o-2` has 230 of them; `tests/fixtures/edge_connection.sql` adds the tables for
//! ordering by child versions and for a many-to-many relation with columns on its edge.
//!
//! Limits in safe mode are compared by `test_limits.rs` (`--ignored`, against an instance without
//! `--unsafe`) and by the unit tests of `sql::pagination`.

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
	fn app() -> Option<Self> {
		services_available()
			.then(|| Pair { ts: TestClient::new(&ts_url()), rs: TestClient::new(&rust_url()) })
	}

	fn edge() -> Option<Self> {
		edge_services_available().then(|| Pair {
			ts: TestClient::new(&edge_ts_url()),
			rs: TestClient::new(&edge_rust_url()),
		})
	}

	/// The `edge` pair when it also holds `tests/fixtures/edge_connection.sql`.
	async fn edge_with_connection_fixture() -> Option<Self> {
		let pair = Self::edge()?;
		let probe = pair.ts.query("{ connParents { totalCount } }").await;
		if has_graphql_errors(&probe) {
			assert!(
				!services_required(),
				"edge_connection.sql is not loaded into schema `edge`: {probe}"
			);
			eprintln!("SKIP: edge_connection.sql is not loaded");
			return None;
		}
		Some(pair)
	}

	async fn same(&self, name: &str, gql: &str) -> Value {
		assert_parity(&self.ts, &self.rs, name, gql).await
	}

	/// [`Self::same`] for a query that must succeed: one both services reject proves nothing.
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

	/// The rows and the page flags of every page of a walk of the connection `field`, found
	/// below `path` (e.g. `owner(id: "o-2")`), following the cursors of `client`.
	async fn walk(
		client: &TestClient,
		field: &str,
		path: &[&str],
		order: &str,
		size: usize,
		backwards: bool,
	) -> (Vec<Vec<String>>, Vec<(bool, bool)>) {
		let (mut rows, mut flags, mut cursor) = (vec![], vec![], None::<String>);
		for _ in 0..80 {
			let mut args = vec![];
			if !order.is_empty() {
				args.push(format!("orderBy: {order}"));
			}
			args.push(match (&cursor, backwards) {
				(None, false) => format!("first: {size}"),
				(None, true) => format!("last: {size}"),
				(Some(c), false) => format!("first: {size}, after: \"{c}\""),
				(Some(c), true) => format!("last: {size}, before: \"{c}\""),
			});
			let page = format!(
				"{field}({}) {{ nodes {{ id }} pageInfo {{ hasNextPage hasPreviousPage startCursor endCursor }} }}",
				args.join(", ")
			);
			let query = nest(&page, path);
			let resp = client.query(&query).await;
			let mut node = &resp["data"];
			for key in path.iter().map(|p| p.split('(').next().unwrap()).chain([field]) {
				node = &node[key];
			}
			let connection = node;
			assert!(connection.is_object(), "no page for {query}: {resp}");
			rows.push(
				connection["nodes"]
					.as_array()
					.unwrap()
					.iter()
					.map(|n| n["id"].as_str().unwrap().to_string())
					.collect(),
			);
			let info = &connection["pageInfo"];
			flags.push((
				info["hasNextPage"].as_bool().unwrap(),
				info["hasPreviousPage"].as_bool().unwrap(),
			));
			let (next, more) = if backwards {
				(&info["startCursor"], info["hasPreviousPage"].as_bool().unwrap())
			} else {
				(&info["endCursor"], info["hasNextPage"].as_bool().unwrap())
			};
			match next.as_str() {
				Some(c) if more && !connection["nodes"].as_array().unwrap().is_empty() =>
					cursor = Some(c.to_string()),
				_ => break,
			}
		}
		(rows, flags)
	}

	/// Walk a connection of the Rust service only: the rows in the order of the connection, from
	/// pages of `size`, forwards or backwards. For an ordering over a column with NULLs, where the
	/// TypeScript service compares a cursor with `NULL`, which is never true, and loses every row
	/// after the first NULL: its walk is not one. [`Self::same_walk`] cannot compare them.
	async fn rust_walk(
		&self,
		field: &str,
		path: &[&str],
		order: &str,
		size: usize,
		backwards: bool,
	) -> Vec<String> {
		let (mut pages, _) = Self::walk(&self.rs, field, path, order, size, backwards).await;
		if backwards {
			pages.reverse();
		}
		pages.concat()
	}

	/// Every walk of the Rust service over `order` (pages of 7 and 40, both ways) visits the same
	/// `total` rows, each once, in one order.
	async fn complete_walks(&self, field: &str, path: &[&str], order: &str, total: usize) {
		let mut first: Option<Vec<String>> = None;
		for size in [7, 40] {
			for backwards in [false, true] {
				let walked = self.rust_walk(field, path, order, size, backwards).await;
				let distinct: std::collections::HashSet<&String> = walked.iter().collect();
				assert_eq!(distinct.len(), walked.len(), "'{order}' repeats a row");
				assert_eq!(walked.len(), total, "'{order}' ({size}, backwards: {backwards})");
				assert_eq!(
					walked,
					*first.get_or_insert_with(|| walked.clone()),
					"'{order}' ({size}, backwards: {backwards}) walks another order"
				);
			}
		}
	}

	/// Walk a connection on both services and require the same pages and the same flags.
	async fn same_walk(
		&self,
		name: &str,
		field: &str,
		path: &[&str],
		order: &str,
		size: usize,
		backwards: bool,
	) -> usize {
		let ts = Self::walk(&self.ts, field, path, order, size, backwards).await;
		let rs = Self::walk(&self.rs, field, path, order, size, backwards).await;
		assert_eq!(ts, rs, "'{name}' ({order}, pages of {size}, backwards: {backwards})");
		ts.0.iter().map(Vec::len).sum()
	}
}

/// Wrap `inner` in the fields of `path`: `["owner(id: \"o-2\")"]` gives `{ owner(id: "o-2") { … }
/// }`.
fn nest(inner: &str, path: &[&str]) -> String {
	let mut query = inner.to_string();
	for step in path.iter().rev() {
		query = format!("{step} {{ {query} }}");
	}
	format!("{{ {query} }}")
}

// ── Default order, cursors and page info ─────────────────────────────────────────────────

/// F1 (pagination), F13 (relations), U3: without `orderBy` the rows come in primary key order
/// (`_id` on a historical table), also below a parent.
#[tokio::test]
async fn f01_default_order_is_the_primary_key() {
	let Some(app) = Pair::app() else { return };
	for order in ["", "orderBy: NATURAL, ", "orderBy: null, ", "orderBy: [], "] {
		app.ok("first", &format!("{{ transfers({order}first: 3) {{ nodes {{ id }} }} }}"))
			.await;
		app.ok("last", &format!("{{ transfers({order}last: 2) {{ nodes {{ id }} }} }}"))
			.await;
	}
	let Some(edge) = Pair::edge() else { return };
	edge.ok(
		"nested default order (U3)",
		r#"{ owner(id: "o-2") { events(first: 12) { nodes { id } } } }"#,
	)
	.await;
}

/// F2, F3, F15 and the walks of the audit: every ordering, ascending, descending and mixed,
/// forwards and backwards, gives the same rows and the same page flags. `edge.events` has ties and
/// NULLs in its sort columns.
///
/// An ordering over a column with NULLs is not compared with the TypeScript service: a NULL in a
/// cursor is compared with `=` and `<`, which are never true, so its walk stops at the first NULL
/// and leaves out the rest. Here a walk over such a column, in either direction and whatever
/// `orderByNull` says, visits every row exactly once, in the order of the connection.
#[tokio::test]
async fn f02_page_walks_over_every_kind_of_ordering() {
	let Some(edge) = Pair::edge() else { return };
	let orders = [
		"",
		"[ID_ASC]",
		"[ID_DESC]",
		"[SEQ_DESC]",
		"[VAL_DESC]",
		"[TS_ASC]",
		"[PRIMARY_KEY_DESC]",
		"[OWNER_BY_OWNER_ID__NAME_DESC, SEQ_ASC]",
	];
	for order in orders {
		for size in [7, 40] {
			for backwards in [false, true] {
				let rows = edge.same_walk("events", "events", &[], order, size, backwards).await;
				assert_eq!(rows, 250, "'{order}' must visit every row once");
			}
		}
	}
	// The same below a parent.
	for order in ["", "[SEQ_DESC]", "[VAL_DESC]", "[PRIMARY_KEY_DESC]"] {
		for backwards in [false, true] {
			let rows = edge
				.same_walk(
					"nested events",
					"events",
					&[r#"owner(id: "o-2")"#],
					order,
					40,
					backwards,
				)
				.await;
			assert_eq!(rows, 230, "'{order}'");
		}
	}

	// Columns with NULLs (`grp`, `label`, the owner's `rank`).
	let with_nulls = [
		"[GRP_ASC]",
		"[GRP_DESC]",
		"[LABEL_ASC]",
		"[LABEL_DESC]",
		"[GRP_ASC, SEQ_DESC]",
		"[GRP_DESC, LABEL_ASC]",
		"[LABEL_DESC, VAL_ASC, SEQ_ASC]",
		"[OWNER_BY_OWNER_ID__RANK_DESC]",
	];
	for order in with_nulls {
		for nulls in ["", ", orderByNull: NULLS_FIRST", ", orderByNull: NULLS_LAST"] {
			edge.complete_walks("events", &[], &format!("{order}{nulls}"), 250).await;
		}
	}
	for order in ["[GRP_DESC, LABEL_ASC]", "[LABEL_DESC, GRP_ASC]"] {
		for nulls in ["", ", orderByNull: NULLS_FIRST", ", orderByNull: NULLS_LAST"] {
			let order = format!("{order}{nulls}");
			edge.complete_walks("events", &[r#"owner(id: "o-2")"#], &order, 230).await;
		}
	}
}

/// F3 (aggregates and related columns in the cursor), F22: walks ordered by a child count and by
/// a parent's column; the TS names of the values.
#[tokio::test]
async fn f03_related_and_aggregate_orderings_page() {
	let Some(app) = Pair::app() else { return };
	app.same_walk(
		"books by author name",
		"testBooks",
		&[],
		"[TEST_AUTHOR_BY_CREATOR_ID__NAME_DESC]",
		1,
		false,
	)
	.await;
	app.same_walk(
		"books by author name back",
		"testBooks",
		&[],
		"[TEST_AUTHOR_BY_CREATOR_ID__NAME_DESC]",
		1,
		true,
	)
	.await;
	app.same_walk("authors by book count", "testAuthors", &[], "[BOOKS_COUNT_ASC]", 3, false)
		.await;
	app.same_walk("authors by book count back", "testAuthors", &[], "[BOOKS_COUNT_ASC]", 3, true)
		.await;
	app.ok_all(&[
		(
			"F22 BOOKS_COUNT",
			"{ testAuthors(orderBy: BOOKS_COUNT_DESC, first: 3) { nodes { id } } }",
		),
		(
			"F22 related count",
			"{ testAuthors(orderBy: TEST_BOOKS_BY_CREATOR_ID__COUNT_DESC, first: 3) { nodes { id } } }",
		),
		(
			"F22 distinct count",
			"{ testAuthors(orderBy: BOOKS_DISTINCT_COUNT_TITLE_DESC, first: 3) { nodes { id } } }",
		),
		("F22 min", "{ testAuthors(orderBy: BOOKS_MIN_TITLE_ASC) { nodes { id } } }"),
		(
			"F22 one-to-one column",
			"{ testAuthors(orderBy: TEST_AUTHOR_PROFILE_BY_AUTHOR_ID__BIO_ASC) { nodes { id } } }",
		),
	])
	.await;
}

/// F4, F21: `after` and `before` together; a cursor made under another ordering matches nothing.
#[tokio::test]
async fn f04_after_and_before_together() {
	let Some(app) = Pair::app() else { return };
	let edges = app.ts.query("{ testAuthors(orderBy: ID_ASC) { edges { cursor } } }").await;
	let cursor = |i: usize| edges["data"]["testAuthors"]["edges"][i]["cursor"].as_str().unwrap();
	app.ok(
		"window",
		&format!(
			"{{ testAuthors(orderBy: ID_ASC, after: \"{}\", before: \"{}\") {{ nodes {{ id }} totalCount {PAGE_INFO} }} }}",
			cursor(1),
			cursor(4)
		),
	)
	.await;
	// F21: the cursor of `ID_ASC` under `ID_DESC`, and under the default order.
	app.same_all(&[
		(
			"F21 other ordering",
			&format!(
				"{{ testAuthors(orderBy: ID_DESC, first: 2, after: \"{}\") {{ nodes {{ id }} }} }}",
				cursor(2)
			),
		),
		(
			"F21 default ordering",
			&format!("{{ testAuthors(first: 2, after: \"{}\") {{ nodes {{ id }} }} }}", cursor(2)),
		),
	])
	.await;
}

const PAGE_INFO: &str = "pageInfo { hasNextPage hasPreviousPage startCursor endCursor }";

/// F5: a cursor from either service is accepted by the other, and they are the same bytes: the
/// first page, cursors included, is identical, and so is the page after either side's cursor.
#[tokio::test]
async fn f05_cursors_are_interchangeable() {
	let Some(edge) = Pair::edge() else { return };
	let cases = [
		("events", ""),
		("events", "[SEQ_DESC]"),
		("events", "[GRP_ASC, LABEL_DESC]"),
		("events", "[OWNER_BY_OWNER_ID__NAME_DESC]"),
		("owners", "[EVENTS_COUNT_DESC, ID_ASC]"),
		("owners", "[EVENTS_MAX_SEQ_ASC]"),
	];
	for (root, order) in cases {
		let args = if order.is_empty() { String::new() } else { format!("orderBy: {order}, ") };
		let query =
			format!("{{ {root}({args}first: 2) {{ nodes {{ id }} pageInfo {{ endCursor }} }} }}");
		let (ts, rs) = (edge.ts.query(&query).await, edge.rs.query(&query).await);
		assert_eq!(ts, rs, "page 1 of '{order}'");
		let cursor = |resp: &Value| {
			resp["data"][root]["pageInfo"]["endCursor"].as_str().unwrap().to_string()
		};
		let next = |c: &str| {
			format!("{{ {root}({args}first: 2, after: \"{c}\") {{ nodes {{ id }} {PAGE_INFO} }} }}")
		};
		// Each service reads the cursor the other one wrote (the same text).
		let (a, b) =
			(edge.rs.query(&next(&cursor(&ts))).await, edge.ts.query(&next(&cursor(&rs))).await);
		// `grp` has NULLs, and so has the greatest `seq` of an owner that has no events.
		if order.contains("GRP") || order.contains("MAX_SEQ") {
			// Where a NULL is in the cursor, or the rows after it, the two disagree: this service
			// continues where the cursor stands, the TypeScript service leaves rows out (see F2).
			// Both read the other's cursor.
			assert!(!has_graphql_errors(&a) && !has_graphql_errors(&b), "page 2 of '{order}'");
		} else {
			assert_eq!(a, b, "page 2 of '{order}'");
		}
	}
}

/// F6, F12, F15: page info does not depend on what else is selected.
#[tokio::test]
async fn f06_page_info_does_not_depend_on_the_selection() {
	let Some(app) = Pair::app() else { return };
	app.ok_all(&[
		(
			"pageInfo only",
			"{ testAuthors(first: 2, orderBy: ID_ASC) { pageInfo { hasNextPage hasPreviousPage startCursor endCursor } } }",
		),
		(
			"pageInfo and totalCount",
			"{ testAuthors(first: 2, orderBy: ID_ASC) { totalCount pageInfo { hasNextPage startCursor endCursor } } }",
		),
		(
			"through a fragment",
			"fragment P on TestAuthorsConnection { pageInfo { hasNextPage startCursor endCursor } } { testAuthors(first: 2, orderBy: ID_ASC) { ...P } }",
		),
		(
			"F12 distinct",
			"{ transfers(distinct: [CHAIN], first: 2, orderBy: ID_ASC) { pageInfo { hasNextPage } nodes { id } } }",
		),
		(
			"F12 distinct with totalCount",
			"{ transfers(distinct: [CHAIN], first: 2, orderBy: ID_ASC) { totalCount pageInfo { hasNextPage } nodes { id } } }",
		),
		(
			"F12 distinct last",
			"{ transfers(distinct: [CHAIN], last: 2, orderBy: ID_ASC) { pageInfo { hasPreviousPage } nodes { id } } }",
		),
	])
	.await;
}

/// F15: `before`, and `last` with a cursor, report what PostGraphile reports.
#[tokio::test]
async fn f15_flags_with_before_and_last() {
	let Some(app) = Pair::app() else { return };
	let edges = app.ts.query("{ testAuthors(orderBy: ID_ASC) { edges { cursor } } }").await;
	let cursor = |i: usize| edges["data"]["testAuthors"]["edges"][i]["cursor"].as_str().unwrap();
	let at = |args: String| {
		format!("{{ testAuthors(orderBy: ID_ASC, {args}) {{ nodes {{ id }} {PAGE_INFO} }} }}")
	};
	app.ok_all(&[
		("before without last", &at(format!("before: \"{}\"", cursor(4)))),
		("last before the first", &at(format!("last: 5, before: \"{}\"", cursor(0)))),
		("last after", &at(format!("last: 20, after: \"{}\"", cursor(4)))),
		("first after", &at(format!("first: 2, after: \"{}\"", cursor(4)))),
		("offset", &at("first: 2, offset: 3".into())),
	])
	.await;
}

// ── Arguments ─────────────────────────────────────────────────────────────────────────────

/// F16, F17, F18, F19, F20: limits and cursors that are not what they seem.
#[tokio::test]
async fn f16_f17_f18_f19_f20_odd_arguments() {
	let Some(app) = Pair::app() else { return };
	app.same_all(&[
		(
			"F16 nested first: 0",
			r#"{ testAuthors(filter: {id: {equalTo: "author-alice"}}) { nodes { books(first: 0) { totalCount nodes { id } pageInfo { hasNextPage } } } } }"#,
		),
		(
			"F16 nested first: 0 with last",
			r#"{ testAuthors(filter: {id: {equalTo: "author-alice"}}) { nodes { books(first: 0, last: 1) { nodes { id } } } } }"#,
		),
		("F17 first -1", "{ testAuthors(first: -1, orderBy: ID_ASC) { totalCount nodes { id } } }"),
		("F17 first -1, only the count", "{ testAuthors(first: -1) { totalCount } }"),
		("F17 offset -1", "{ testAuthors(offset: -1, first: 1, orderBy: ID_ASC) { nodes { id } } }"),
		// PostGraphile rejects a negative offset before it runs anything, whatever is selected.
		("F17 offset -1, only the count", "{ testAuthors(offset: -1) { totalCount } }"),
		(
			"F17 offset -1, only the aggregates",
			"{ testAuthors(offset: -1) { aggregates { distinctCount { id } } } }",
		),
		(
			"F17 nested offset -1, only the count",
			"{ testAuthors(first: 1) { nodes { id books(offset: -1) { totalCount } } } }",
		),
		("F17 search offset -1", r#"{ searchTestBooks(search: "book", offset: -1) { totalCount } }"#),
		("F17 nested first -1", "{ testAuthors(first: 1) { nodes { id books(first: -1) { nodes { id } } } } }"),
		("F18 last with offset 0", "{ testAuthors(last: 2, offset: 0, orderBy: ID_ASC) { nodes { id } } }"),
		(
			"F19 last with orderByNull, over rows without NULLs",
			"{ testCollectionBooks(filter: {collectionId: {isNull: false}}, orderBy: COLLECTION_ID_ASC, orderByNull: NULLS_LAST, last: 2) { nodes { id collectionId } } }",
		),
		("F20 empty cursor", r#"{ testAuthors(orderBy: ID_ASC, first: 2, after: "") { nodes { id } } }"#),
		("F20 a number", "{ testAuthors(orderBy: ID_ASC, first: 2, after: 5) { nodes { id } } }"),
		(
			"F20 a number as a variable",
			"query($c: Cursor) { testAuthors(orderBy: ID_ASC, first: 2, after: $c) { nodes { id } } }",
		),
	])
	.await;
}

/// F19, intended difference: `last` with `orderByNull` over a column that holds NULLs. PostGraphile
/// reads `last` as the first rows of the reverse order, and keeps `NULLS LAST` as written when it
/// reverses, so the NULLs are still last and `last: 2` returns the two rows before them. Here the
/// reverse of an order places the NULLs at the other end too, and `last: 2` returns the last two
/// rows of the order, the rows a walk backwards starts from.
#[tokio::test]
async fn f19_last_with_order_by_null_returns_the_last_rows() {
	let Some(app) = Pair::app() else { return };
	let rows = |resp: &Value| -> Vec<String> {
		resp["data"]["testCollectionBooks"]["nodes"]
			.as_array()
			.unwrap_or_else(|| panic!("no rows: {resp}"))
			.iter()
			.map(|n| n["id"].as_str().unwrap().to_string())
			.collect()
	};
	let query = |nulls: &str, last: &str| {
		format!(
			"{{ testCollectionBooks(orderBy: COLLECTION_ID_ASC{nulls}{last}) {{ nodes {{ id collectionId }} }} }}"
		)
	};
	for nulls in ["", ", orderByNull: NULLS_FIRST", ", orderByNull: NULLS_LAST"] {
		let all = rows(&app.rs.query(&query(nulls, "")).await);
		assert!(all.len() > 2, "{nulls}");
		let last = rows(&app.rs.query(&query(nulls, ", last: 2")).await);
		assert_eq!(last, all[all.len() - 2..], "last: 2{nulls}");
	}
	// The TypeScript service answers with the two rows before the NULLs.
	let nulls = ", orderByNull: NULLS_LAST";
	let (all, theirs) = (
		rows(&app.ts.query(&query(nulls, "")).await),
		rows(&app.ts.query(&query(nulls, ", last: 2")).await),
	);
	assert_ne!(theirs, all[all.len() - 2..], "the TypeScript service returns the last rows now");
}

/// F20 with a variable: the validator of the scalar rejects what is not text.
#[tokio::test]
async fn f20_a_variable_that_is_not_a_cursor() {
	let Some(app) = Pair::app() else { return };
	let query =
		"query($c: Cursor) { testAuthors(orderBy: ID_ASC, first: 2, after: $c) { nodes { id } } }";
	let (ts, rs) = (
		app.ts.query_vars(query, json!({"c": "garbage"})).await,
		app.rs.query_vars(query, json!({"c": "garbage"})).await,
	);
	assert_same("F20 garbage", &ts, &rs);
	assert_eq!(rs["data"]["testAuthors"], Value::Null);
}

/// F23: a cursor that holds NULL, an array or an interval pages on.
#[tokio::test]
async fn f23_cursors_with_unusual_values() {
	let Some(app) = Pair::app() else { return };
	for column in [
		"COL_INT4",
		"COL_BOOL",
		"COL_FLOAT8",
		"COL_NUMERIC",
		"COL_TIMESTAMP",
		"COL_DATE",
		"COL_UUID",
		"COL_JSONB",
		"COL_INET",
		"COL_BYTEA",
		"COL_INTERVAL",
		"COL_TEXT_ARRAY",
		"COL_INT4_ARRAY",
	] {
		for direction in ["ASC", "DESC"] {
			let order = format!("{column}_{direction}");
			let first = format!(
				"{{ typeCoverages(orderBy: {order}, first: 1) {{ nodes {{ id }} pageInfo {{ endCursor }} }} }}"
			);
			let (ts, rs) = (app.ts.query(&first).await, app.rs.query(&first).await);
			if has_graphql_errors(&ts) {
				// A type PostgreSQL cannot sort is an error on both.
				assert_same(&order, &ts, &rs);
				continue;
			}
			if order == "COL_NUMERIC_ASC" {
				// Intended difference: the row holds 99999999999999.123456. The cursor of the
				// TypeScript service holds the double nearest to it, 99999999999999.12, which is
				// less than the value, so the page after it repeats the row. This service keeps
				// the digits, and the page after its cursor goes on.
				assert_eq!(
					ts["data"]["typeCoverages"]["nodes"],
					rs["data"]["typeCoverages"]["nodes"]
				);
				let cursor = rs["data"]["typeCoverages"]["pageInfo"]["endCursor"].as_str().unwrap();
				assert!(
					decode(cursor).to_string().contains("\"99999999999999.123456\""),
					"{cursor}"
				);
				let first_id = &rs["data"]["typeCoverages"]["nodes"][0]["id"];
				let after = |cursor: &str| {
					format!(
						"{{ typeCoverages(orderBy: {order}, first: 1, after: \"{cursor}\") {{ nodes {{ id }} }} }}"
					)
				};
				let theirs_cursor = ts["data"]["typeCoverages"]["pageInfo"]["endCursor"].as_str();
				let theirs = app.ts.query(&after(theirs_cursor.unwrap())).await;
				let ours = app.rs.query(&after(cursor)).await;
				assert_eq!(
					theirs["data"]["typeCoverages"]["nodes"][0]["id"], *first_id,
					"TS repeats it"
				);
				assert_ne!(ours["data"]["typeCoverages"]["nodes"][0]["id"], *first_id);
				continue;
			}
			assert_same(&order, &ts, &rs);
			let cursor = ts["data"]["typeCoverages"]["pageInfo"]["endCursor"].as_str().unwrap();
			let second = format!(
				"{{ typeCoverages(orderBy: {order}, first: 1, after: \"{cursor}\") {{ nodes {{ id }} {PAGE_INFO} }} }}"
			);
			let (theirs, ours) = (app.ts.query(&second).await, app.rs.query(&second).await);
			// A row whose value is NULL is after every other in an ascending order. PostGraphile
			// compares it with `>`, which a NULL never satisfies, so where the page after the
			// cursor is such a row it answers with none and this service with that row.
			let theirs_is_empty = theirs["data"]["typeCoverages"]["nodes"] == json!([]);
			if theirs_is_empty && ours["data"]["typeCoverages"]["nodes"] != json!([]) {
				assert!(!has_graphql_errors(&ours), "{order} page 2: {ours}");
			} else {
				assert_same(&format!("{order} page 2"), &theirs, &ours);
			}
		}
	}
}

/// F27: above 2^53 PostGraphile's cursors hold a rounded number and a walk repeats rows. These
/// cursors hold the exact digits, so a walk is correct (a deliberate difference; ordinary values
/// are written exactly as PostGraphile writes them, see F5).
#[tokio::test]
async fn f27_large_numbers_page_exactly() {
	let Some(edge) = Pair::edge() else { return };
	let query = "{ items(orderBy: [BIG_DESC, ID_ASC], first: 2) { nodes { id big } pageInfo { endCursor } } }";
	let page_one = edge.rs.query(query).await;
	let cursor = page_one["data"]["items"]["pageInfo"]["endCursor"].as_str().unwrap();
	let decoded = String::from_utf8({
		use base64::Engine as _;
		base64::engine::general_purpose::STANDARD.decode(cursor).unwrap()
	})
	.unwrap();
	assert!(
		decoded.contains("\"9223372036854775807\"") || decoded.contains("big_desc"),
		"{decoded}"
	);
	let page_two = edge
		.rs
		.query(&format!("{{ items(orderBy: [BIG_DESC, ID_ASC], first: 2, after: \"{cursor}\") {{ nodes {{ id big }} }} }}"))
		.await;
	let ids = |r: &Value, path: &str| -> Vec<String> {
		r["data"]["items"][path]
			.as_array()
			.unwrap()
			.iter()
			.map(|n| n["id"].as_str().unwrap().to_string())
			.collect()
	};
	let (one, two) = (ids(&page_one, "nodes"), ids(&page_two, "nodes"));
	assert!(one.iter().all(|id| !two.contains(id)), "{one:?} {two:?}");
}

// ── distinct ──────────────────────────────────────────────────────────────────────────────

/// F8–F11, F13, F29, F32: `distinct`.
#[tokio::test]
async fn f08_to_f13_distinct() {
	let Some(app) = Pair::app() else { return };
	app.ok_all(&[
		("F8 NULL group", "{ testCollectionBooks(distinct: [COLLECTION_ID]) { nodes { id collectionId } } }"),
		("F9 desc", "{ transfers(distinct: [AMOUNT], orderBy: AMOUNT_DESC, first: 3) { nodes { id amount } } }"),
		("F9 desc on a relation key", "{ testBooks(distinct: [CREATOR_ID], orderBy: CREATOR_ID_DESC) { nodes { id } } }"),
		("F10 last", "{ transfers(distinct: [CHAIN], orderBy: AMOUNT_DESC, last: 1) { nodes { id chain amount } } }"),
		("F10 no order", "{ transfers(distinct: [CHAIN]) { nodes { id chain } } }"),
		(
			"F13 nested",
			r#"{ testAuthors(filter: {id: {equalTo: "author-alice"}}) { nodes { books(distinct: [TITLE]) { totalCount nodes { id } } } } }"#,
		),
		("F29 twice", "{ testCollectionBooks(distinct: [COLLECTION_ID, COLLECTION_ID]) { nodes { id } } }"),
	])
	.await;
	// F11: a cursor under `distinct` leads to the next group.
	assert_eq!(distinct_walk(&app.ts).await, distinct_walk(&app.rs).await, "F11");
}

/// The ids of a walk over `transfers(distinct: [CHAIN])`, one row per page.
async fn distinct_walk(client: &TestClient) -> Vec<Value> {
	let mut ids = vec![];
	let mut cursor: Option<String> = None;
	for _ in 0..10 {
		let after = cursor.as_ref().map(|c| format!(", after: \"{c}\"")).unwrap_or_default();
		let r = client
			.query(&format!("{{ transfers(distinct: [CHAIN], orderBy: ID_ASC, first: 1{after}) {{ nodes {{ id }} pageInfo {{ hasNextPage endCursor }} }} }}"))
			.await;
		let c = &r["data"]["transfers"];
		ids.extend(c["nodes"].as_array().unwrap().iter().map(|n| n["id"].clone()));
		match (c["pageInfo"]["hasNextPage"].as_bool().unwrap(), c["pageInfo"]["endCursor"].as_str())
		{
			(true, Some(e)) => cursor = Some(e.to_string()),
			_ => break,
		}
	}
	ids
}

/// F32 (types): the `distinct` enum has no `_`-prefixed column, and a repeated value is fine.
#[tokio::test]
async fn f32_distinct_enum_leaves_out_underscore_columns() {
	let Some(app) = Pair::app() else { return };
	app.same_all(&[
		("_TSV is not a value", "{ testBooks(distinct: [_TSV]) { totalCount } }"),
		("a value that is", "{ testBooks(distinct: [TITLE]) { totalCount } }"),
	])
	.await;
}

// ── Nested connections ────────────────────────────────────────────────────────────────────

/// F7 (pagination), F5 (relations): the total of a nested connection does not shrink when a
/// cursor is given; F3, F4, F6 (relations): `before`, windows and page flags.
#[tokio::test]
async fn f07_nested_totals_and_windows() {
	let Some(edge) = Pair::edge() else { return };
	let edges = edge
		.ts
		.query(
			r#"{ owner(id: "o-2") { events(orderBy: SEQ_ASC, first: 8) { edges { cursor } } } }"#,
		)
		.await;
	let cursor = |i: usize| {
		edges["data"]["owner"]["events"]["edges"][i]["cursor"]
			.as_str()
			.unwrap()
			.to_string()
	};
	let nested = |args: String| {
		format!(
			r#"{{ owner(id: "o-2") {{ events(orderBy: SEQ_ASC, {args}) {{ totalCount nodes {{ id }} {PAGE_INFO} }} }} }}"#
		)
	};
	edge.ok_all(&[
		("after", &nested(format!("first: 2, after: \"{}\"", cursor(1)))),
		(
			"after and before",
			&nested(format!("after: \"{}\", before: \"{}\"", cursor(1), cursor(6))),
		),
		("before and last", &nested(format!("last: 2, before: \"{}\"", cursor(1)))),
		("before the first", &nested(format!("before: \"{}\"", cursor(0)))),
		("offset", &nested("first: 3, offset: 5".into())),
	])
	.await;
}

/// F8–F9 (relations), F14 (pagination): a nested connection orders by related columns and by
/// aggregates of its own children, like a root one.
#[tokio::test]
async fn f14_nested_connections_order_like_root_ones() {
	let Some(app) = Pair::app() else { return };
	app.ok_all(&[
		(
			"related column",
			r#"{ testAuthors(filter: {id: {equalTo: "author-alice"}}) { nodes { books(orderBy: TEST_AUTHOR_BY_CREATOR_ID__NAME_DESC) { nodes { id } } } } }"#,
		),
		(
			"aggregate",
			r#"{ testAuthors(first: 1) { nodes { id testCollectionsByOwnerId(orderBy: BOOKS_COUNT_DESC) { nodes { id } } } } }"#,
		),
	])
	.await;
}

/// F9, F28, F29 (relations): the historical argument on nested connections, and invalid or `null`
/// values reaching PostgreSQL as they are.
#[tokio::test]
async fn f09_f28_f29_historical_values() {
	let Some(app) = Pair::app() else { return };
	app.same_all(&[
		(
			"nested value",
			r#"{ testAuthor(id: "author-alice") { books(timestamp: "300") { totalCount } } }"#,
		),
		(
			"inherited",
			r#"{ testAuthors(timestamp: "300") { nodes { id books { nodes { id title } } } } }"#,
		),
		("invalid", r#"{ testBooks(timestamp: "abc") { totalCount } }"#),
		("empty", r#"{ testBooks(timestamp: "") { totalCount } }"#),
		("fraction", r#"{ testBooks(timestamp: "300.5") { totalCount } }"#),
		("padded", r#"{ testBook(id: "book-1", timestamp: " 300 ") { title } }"#),
		("null", r#"{ testBooks(timestamp: null) { totalCount } }"#),
		("null single", r#"{ testBook(id: "book-1", timestamp: null) { title } }"#),
		(
			"nested invalid",
			r#"{ testAuthors(first: 1) { nodes { id books(timestamp: "x") { totalCount } } } }"#,
		),
	])
	.await;
	// The service keeps accepting `blockHeight` beside `timestamp`.
	let resp = app.rs.query(r#"{ testBooks(blockHeight: "300") { totalCount } }"#).await;
	assert!(!has_graphql_errors(&resp), "{resp}");
}

/// F27 (relations): relation filters read the related rows at the requested height.
#[tokio::test]
async fn f27_relation_filters_at_a_height() {
	let Some(app) = Pair::app() else { return };
	app.ok_all(&[
		(
			"some",
			r#"{ testAuthors(timestamp: "300", filter: {books: {some: {title: {equalTo: "Book One v1"}}}}) { nodes { id } } }"#,
		),
		(
			"none",
			r#"{ testAuthors(timestamp: "50", filter: {books: {none: {title: {includes: "One"}}}}) { totalCount } }"#,
		),
	])
	.await;
}

/// F30 (relations), F22 (aggregates): ordering a parent by its children counts the versions that
/// are visible at the requested height; `…__COUNT` (pg-order-by-related) counts every version.
#[tokio::test]
async fn f30_ordering_by_children_counts_visible_versions() {
	let Some(edge) = Pair::edge_with_connection_fixture().await else { return };
	let resp = edge
		.ok("visible versions", "{ connParents(orderBy: KIDS_COUNT_DESC) { nodes { id } } }")
		.await;
	assert_eq!(resp["data"]["connParents"]["nodes"][0]["id"], "cp-b");
	let resp = edge
		.ok(
			"every version",
			"{ connParents(orderBy: CONN_KIDS_BY_PARENT_ID__COUNT_DESC) { nodes { id } } }",
		)
		.await;
	assert_eq!(resp["data"]["connParents"]["nodes"][0]["id"], "cp-a");
	edge.ok_all(&[
		("at a height", r#"{ connParents(blockHeight: "2", orderBy: KIDS_COUNT_DESC) { nodes { id } } }"#),
		("max", "{ connParents(orderBy: KIDS_MAX_N_DESC) { nodes { id } } }"),
		("sum, paged", "{ connParents(orderBy: KIDS_SUM_N_ASC, first: 2) { nodes { id } pageInfo { endCursor hasNextPage } } }"),
	])
	.await;
}

/// F10, F25 (pagination), F10 (relations), F7 (http): an error below a root field fails the root
/// field, once, with its `path`; an error in a root field leaves its siblings.
#[tokio::test]
async fn f25_errors_fail_the_root_field() {
	let Some(app) = Pair::app() else { return };
	app.same_all(&[
		(
			"root field with a sibling",
			"{ a: testAuthors(first: 1, last: 1) { totalCount } b: testBooks { totalCount } }",
		),
		(
			"nested",
			"{ testAuthors(first: 1, orderBy: ID_ASC) { nodes { id books(first: 1, last: 1) { totalCount } } } }",
		),
		(
			"nested cursor",
			r#"{ testAuthors(first: 2) { totalCount nodes { id books(after: "garbage") { totalCount } } } }"#,
		),
		(
			"bad cursor with a sibling",
			r#"{ a: testAuthors(after: "garbage") { nodes { id } } b: testBooks(first: 1) { totalCount } }"#,
		),
		("a cursor that is not an array", r#"{ testAuthors(first: 2, after: "e30=") { nodes { id } } }"#),
	])
	.await;
}

// ── Tables without id, tables with odd columns ───────────────────────────────────────────

/// F24 (pagination), F9 (types), F22 (relations): listing a table that has no `id` column.
#[tokio::test]
async fn f24_tables_without_id() {
	let Some(app) = Pair::app() else { return };
	app.ok_all(&[
		("_globals", "{ _globals(first: 1) { totalCount nodes { chainId } } }"),
		("_globals ordered", "{ _globals(orderBy: CHAIN_ID_ASC) { nodes { chainId } } }"),
		("_globals distinct", "{ _globals(distinct: [CHAINID]) { nodes { chainId } } }"),
		("dailyTreasuryRewards", "{ dailyTreasuryRewards { totalCount nodes { date } } }"),
		(
			"dailyTreasuryRewards paged",
			"{ dailyTreasuryRewards(first: 1) { nodes { date } pageInfo { hasNextPage endCursor } } }",
		),
	])
	.await;
	let Some(edge) = Pair::edge() else { return };
	edge.ok_all(&[
		("camelCase column", "{ boxes(orderBy: CAMEL_CASE_ASC) { nodes { id } } }"),
		(
			"reserved words",
			"{ reservedWords(orderBy: FROM_DESC, distinct: [FROM]) { nodes { id from } } }",
		),
	])
	.await;
}

// ── Unsafe-mode limits ────────────────────────────────────────────────────────────────────

/// U1, REPORT 3.8, and an intended difference. In unsafe mode a root connection has no default page
/// size, as in the TypeScript service, and an explicit `first` is clamped to the query limit
/// everywhere. A connection under a parent row has `--query-limit` as its default page size: the
/// TypeScript service has none, so a list under a parent was every child, one per parent. `o-2` has
/// 230 events.
#[tokio::test]
async fn u01_nested_lists_in_unsafe_mode() {
	let Some(edge) = Pair::edge() else { return };
	async fn events(client: &TestClient, args: &str) -> Value {
		let query = format!(
			r#"{{ owner(id: "o-2") {{ events{args} {{ totalCount nodes {{ id }} pageInfo {{ hasNextPage endCursor }} }} }} }}"#
		);
		client.query(&query).await["data"]["owner"]["events"].clone()
	}
	let length = |connection: &Value| connection["nodes"].as_array().unwrap().len();

	// No `first`: every child in the TypeScript service, a page of `--query-limit` here, with the
	// total and a next page to say so.
	let (theirs, ours) = (events(&edge.ts, "").await, events(&edge.rs, "").await);
	assert_eq!(length(&theirs), 230);
	assert_eq!(length(&ours), 100, "{ours}");
	assert_eq!(ours["totalCount"], 230);
	assert_eq!(ours["pageInfo"]["hasNextPage"], true);
	assert_eq!(theirs["pageInfo"]["hasNextPage"], false);
	// A client pages on, and reads every child once.
	let mut seen: Vec<String> = Vec::new();
	let mut page = ours;
	loop {
		seen.extend(
			page["nodes"]
				.as_array()
				.unwrap()
				.iter()
				.map(|n| n["id"].as_str().unwrap().to_string()),
		);
		if page["pageInfo"]["hasNextPage"] != true {
			break;
		}
		let cursor = page["pageInfo"]["endCursor"].as_str().unwrap();
		page = events(&edge.rs, &format!(r#"(after: "{cursor}")"#)).await;
	}
	let mut all: Vec<String> = theirs["nodes"]
		.as_array()
		.unwrap()
		.iter()
		.map(|n| n["id"].as_str().unwrap().to_string())
		.collect();
	seen.sort();
	all.sort();
	assert_eq!(seen, all);

	// An explicit `first` is clamped to the limit, as before.
	let (theirs, ours) =
		(events(&edge.ts, "(first: 150)").await, events(&edge.rs, "(first: 150)").await);
	assert_eq!((length(&theirs), length(&ours)), (100, 100));
	assert_eq!(theirs, ours);
	// `last` too, and `first: 0` is no `first`.
	assert_eq!(length(&events(&edge.rs, "(last: 150)").await), 100);
	assert_eq!(length(&events(&edge.rs, "(first: 0)").await), 100);

	// A connection that is a field of the query has no default page size, in both services.
	edge.ok("root, no first", "{ events { totalCount nodes { id } pageInfo { hasNextPage } } }")
		.await;
	let root = edge.rs.query("{ events { nodes { id } } }").await;
	assert_eq!(root["data"]["events"]["nodes"].as_array().unwrap().len(), 250);
	// A many-to-many connection is under a parent row.
	let query = r#"{ owners(first: 1, orderBy: ID_ASC) { nodes { id ownersByTransferFromIdAndToId { nodes { id } pageInfo { hasNextPage } } } } }"#;
	let nested = edge.rs.query(query).await;
	assert!(
		nested["data"]["owners"]["nodes"][0]["ownersByTransferFromIdAndToId"]["nodes"]
			.as_array()
			.unwrap()
			.len() <=
			100,
		"{nested}"
	);
}

// ── Many-to-many ──────────────────────────────────────────────────────────────────────────

/// U2, F19 (relations): a many-to-many relation, its types, arguments, edges and aggregates; an
/// edge reads the junction rows between its two nodes.
#[tokio::test]
async fn f19_many_to_many() {
	let Some(edge) = Pair::edge() else { return };
	edge.ok_all(&[
		(
			"connection and edges",
			"{ owners(first: 3, orderBy: ID_ASC) { nodes { id ownersByTransferFromIdAndToId { totalCount nodes { id } edges { cursor node { id } receivedTransfers { totalCount nodes { id } } } pageInfo { hasNextPage } } } } }",
		),
		(
			"the other direction",
			"{ owners(first: 3, orderBy: ID_ASC) { nodes { id ownersByTransferToIdAndFromId(first: 1) { totalCount edges { node { id } sentTransfers { nodes { id } } } } } } }",
		),
		(
			"arguments",
			r#"{ owners(first: 2, orderBy: ID_ASC) { nodes { id ownersByTransferFromIdAndToId(orderBy: ID_DESC, first: 2, filter: {id: {notEqualTo: "x"}}) { nodes { id } } } } }"#,
		),
		(
			"aggregates (F25 of aggregates)",
			"{ owners(first: 2, orderBy: ID_ASC) { nodes { id ownersByTransferFromIdAndToId { aggregates { distinctCount { id } } } } } }",
		),
	])
	.await;
	let Some(edge) = Pair::edge_with_connection_fixture().await else { return };
	edge.ok_all(&[
		(
			"a column of the junction on the edge",
			"{ owners(first: 3, orderBy: ID_ASC) { nodes { id connTagsByConnOwnerTagOwnerIdAndTagId { totalCount edges { node { id } weight } } } } }",
		),
		(
			"ordered and paged",
			r#"{ owner(id: "o-2") { connTagsByConnOwnerTagOwnerIdAndTagId(orderBy: LABEL_DESC, first: 2) { nodes { id label } edges { cursor weight } pageInfo { hasNextPage endCursor } } } }"#,
		),
		(
			"from the other side",
			"{ connTags(first: 4, orderBy: ID_ASC) { nodes { id ownersByConnOwnerTagTagIdAndOwnerId { totalCount edges { weight node { id } } } } } }",
		),
	])
	.await;
}

/// F14 (relations), F25 (aggregates): the deprecated connection next to a one-to-one field.
#[tokio::test]
async fn f14_one_to_one_has_a_deprecated_connection() {
	// A historical table. `@singleForeignFieldName` names the single field here and not in the
	// TypeScript service, so each is asked under its own name; the connection has one name.
	if let Some(app) = Pair::app() {
		let query = |single: &str| {
			format!(
				"{{ testAuthors(first: 1, orderBy: ID_ASC) {{ nodes {{ id profile: {single} {{ id }} authoredTestAuthorProfiles {{ totalCount }} }} }} }}"
			)
		};
		let ours = app.rs.query(&query("profile")).await;
		assert_same("profile", &app.ts.query(&query("authoredTestAuthorProfile")).await, &ours);
		assert!(!has_graphql_errors(&ours), "{ours}");
	}
	// A table without history, named by the tag both services read.
	if let Some(edge) = Pair::edge() {
		edge.ok(
			"badge",
			"{ namingCreators(orderBy: ID_ASC) { nodes { id badge { id } badges { totalCount } } } }",
		)
		.await;
	}
}

// ── Aggregates on every kind of connection ───────────────────────────────────────────────

/// F2 (aggregates): `aggregates` and `groupedAggregates` cover the whole filtered set whatever
/// cursor was given; F1, F16, F25: nested, search and many-to-many connections carry them too.
#[tokio::test]
async fn f02_f01_aggregates_ignore_cursors_and_exist_everywhere() {
	let Some(app) = Pair::app() else { return };
	let edges = app
		.ts
		.query("{ assetTeleporteds(orderBy: ID_ASC, first: 6) { edges { cursor } } }")
		.await;
	let cursor = edges["data"]["assetTeleporteds"]["edges"][4]["cursor"].as_str().unwrap();
	app.ok_all(&[
		(
			"after",
			&format!("{{ assetTeleporteds(orderBy: ID_ASC, after: \"{cursor}\") {{ totalCount aggregates {{ distinctCount {{ id }} sum {{ blockNumber }} }} groupedAggregates(groupBy: [CHAIN]) {{ keys distinctCount {{ id }} }} }} }}"),
		),
		(
			"before",
			&format!("{{ assetTeleporteds(orderBy: ID_ASC, before: \"{cursor}\") {{ totalCount aggregates {{ distinctCount {{ id }} }} }} }}"),
		),
		(
			"nested",
			r#"{ testAuthor(id: "author-alice") { books { totalCount aggregates { distinctCount { id } } groupedAggregates(groupBy: CREATOR_ID) { keys } } } }"#,
		),
		(
			"search",
			r#"{ searchTestBooks(search: "book") { totalCount aggregates { distinctCount { id } } groupedAggregates(groupBy: [CREATOR_ID]) { keys } } }"#,
		),
	])
	.await;
}

// ── Search ────────────────────────────────────────────────────────────────────────────────

/// F28 (pagination), F37–F40 (relations), REPORT 3.11: a search connection takes every argument of
/// a table's own, reads one version of each row, and parses `search` like `pg-tsquery`.
#[tokio::test]
async fn f38_f39_f40_search() {
	let Some(app) = Pair::app() else { return };
	let search = |text: &str, rest: &str| {
		format!(
			r#"{{ searchTestBooks(search: "{text}"{rest}) {{ totalCount nodes {{ id title }} }} }}"#
		)
	};
	for text in [
		"Book",
		"one",
		"v1",
		"two | three",
		"book !three",
		"thr:*",
		"boo*",
		"two,three",
		"(two | three) & book",
		"",
		"!",
		"o'brien",
		"two or three",
		"book -three",
	] {
		app.ok(&format!("search {text:?}"), &search(text, "")).await;
	}
	app.ok_all(&[
		("filter", &search("book", r#", filter: {creatorId: {equalTo: "author-bob"}}"#)),
		("orderBy", &search("book", ", orderBy: TITLE_DESC")),
		("historical", &search("one", r#", timestamp: "300""#)),
		("first and offset", &search("book", ", first: 2, offset: 1")),
		("without search", "{ searchTestBooks { totalCount } }"),
		(
			"page info and cursors",
			r#"{ searchTestBooks(search: "book", first: 2) { nodes { id } edges { cursor } pageInfo { hasNextPage hasPreviousPage startCursor endCursor } } }"#,
		),
		(
			"unique order, paged",
			r#"{ searchTestBooks(search: "book", first: 2, orderBy: PRIMARY_KEY_ASC) { nodes { id } pageInfo { hasNextPage endCursor } } }"#,
		),
	])
	.await;
	// `after` takes the row number of a `natural` cursor.
	let page = app
		.ts
		.query(r#"{ searchTestBooks(search: "book", first: 2) { pageInfo { endCursor } } }"#)
		.await;
	let cursor = page["data"]["searchTestBooks"]["pageInfo"]["endCursor"].as_str().unwrap();
	app.ok(
		"after a natural cursor",
		&format!(r#"{{ searchTestBooks(search: "book", first: 2, after: "{cursor}") {{ nodes {{ id }} pageInfo {{ hasNextPage hasPreviousPage }} }} }}"#),
	)
	.await;
}

/// The JSON inside a cursor.
fn decode(cursor: &str) -> Value {
	use base64::Engine as _;
	let bytes = base64::engine::general_purpose::STANDARD.decode(cursor).unwrap();
	serde_json::from_slice(&bytes).unwrap()
}

/// A table or view with no key is paged by row number: the cursor of a row is its place in the
/// whole set, whatever `first`, `offset` and `after` skipped. The ordering is not by any column it
/// has, `id` included: nothing makes one unique.
#[tokio::test]
async fn a_set_without_a_key_numbers_its_rows_from_the_first() {
	let Some(edge) = Pair::edge() else { return };
	let connection = "namingPlainViews";
	let edges = |args: &str| {
		format!(
			"{{ {connection}{args} {{ totalCount edges {{ cursor node {{ name }} }} pageInfo {{ hasNextPage hasPreviousPage startCursor endCursor }} }} }}"
		)
	};
	edge.ok_all(&[
		("everything", &edges("")),
		("first", &edges("(first: 1)")),
		("offset", &edges("(first: 2, offset: 1)")),
		("offset alone", &edges("(offset: 2)")),
	])
	.await;
	// Every page of a walk, by the cursor of the page before.
	let mut after = String::new();
	for page in 0..3 {
		let args = format!("(first: 1{after})");
		let answer = edge.ok(&format!("page {page}"), &edges(&args)).await;
		let cursor = answer["data"][connection]["pageInfo"]["endCursor"].as_str().unwrap();
		after = format!(r#", after: "{cursor}""#);
		assert_eq!(decode(cursor), json!(["natural", page + 1]), "page {page}");
	}
	// `before` and the two together, from the cursors the reference service made.
	let cursor = |n: i64| {
		use base64::Engine as _;
		base64::engine::general_purpose::STANDARD.encode(json!(["natural", n]).to_string())
	};
	edge.ok_all(&[
		("before", &edges(&format!(r#"(before: "{}")"#, cursor(3)))),
		("after", &edges(&format!(r#"(first: 2, after: "{}")"#, cursor(1)))),
		("after and offset", &edges(&format!(r#"(first: 2, offset: 1, after: "{}")"#, cursor(1)))),
		(
			"after and before",
			&edges(&format!(r#"(after: "{}", before: "{}")"#, cursor(1), cursor(3))),
		),
	])
	.await;
}

// ── Schema ────────────────────────────────────────────────────────────────────────────────

/// F22 (pagination), F5 (aggregates): the `orderBy` enums list the same values (the whole schema
/// is compared by `parity_schema.rs`; this names the ones that were wrong).
#[tokio::test]
async fn f22_order_by_values() {
	let Some(app) = Pair::app() else { return };
	let values = |resp: &Value| -> Vec<String> {
		let mut names: Vec<String> = resp["data"]["__type"]["enumValues"]
			.as_array()
			.unwrap()
			.iter()
			.map(|v| v["name"].as_str().unwrap().to_string())
			.collect();
		names.sort();
		names
	};
	let query = r#"{ __type(name: "TestAuthorsOrderBy") { enumValues { name } } }"#;
	let (ts, rs) = (app.ts.query(query).await, app.rs.query(query).await);
	// The reference also orders by an aggregate of the hidden `_block_range`
	// (`BOOKS_SUM_BLOCK_RANGE_ASC`), which this service does not offer (see `ACCEPTED` in
	// `parity_schema.rs`).
	let mut ts_values = values(&ts);
	ts_values.retain(|name| !name.contains("_BLOCK_RANGE_"));
	assert_eq!(ts_values, values(&rs));
	assert!(values(&rs).contains(&"PRIMARY_KEY_ASC".to_string()));
	assert!(values(&rs).contains(&"BOOKS_COUNT_ASC".to_string()));
}
