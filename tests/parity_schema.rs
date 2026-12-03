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

//! Whole-schema parity with the TypeScript service.
//!
//! Both services are introspected in full and every type, field, argument, argument
//! type, default value, input field, enum value and interface is compared. This is the
//! check that the API a client sees is the same one: a type-name comparison is not
//! enough, because most past regressions were a missing argument, a renamed enum value
//! or a different nullability inside a type whose name matched.
//!
//! A difference must either be fixed or be listed in [`ACCEPTED`] with the reason it is
//! intended. An entry that no longer matches anything fails the test too, so the list
//! cannot rot.

#[allow(unused)]
mod common;

use std::collections::BTreeSet;

use common::*;
use regex::Regex;
use serde_json::Value;

const INTROSPECTION: &str = r#"
query {
  __schema {
    queryType { name } mutationType { name } subscriptionType { name }
    types {
      kind name
      fields(includeDeprecated: true) {
        name isDeprecated
        args { name type { ...T } defaultValue }
        type { ...T }
      }
      inputFields { name type { ...T } defaultValue }
      interfaces { name }
      enumValues(includeDeprecated: true) { name isDeprecated }
      possibleTypes { name }
    }
  }
}
fragment T on __Type {
  kind name ofType { kind name ofType { kind name ofType { kind name ofType { kind name ofType { kind name } } } } }
}
"#;

/// The columns of the fixtures that the schema hides, as a regular expression over their names in
/// camel case and in upper case (where a leading `_` is gone, and `_id` is left out: the fork of
/// the plugin that builds those values skips it): `_id` and `_block_range` of every historical
/// table, and the ones tagged `@omit` (`naming_creators.secret`, `hidden_things.secret_*`,
/// `hidden_parts.secret_weight`).
macro_rules! hidden {
	(camel) => {
		"(?:_id|_blockRange|secret|secretAmount|secretLevel|secretSeen|secretNote|secretWeight)"
	};
	(upper) => {
		"(?:BLOCK_RANGE|SECRET|SECRET_AMOUNT|SECRET_LEVEL|SECRET_SEEN|SECRET_NOTE|SECRET_WEIGHT)"
	};
}

/// The aggregates, as the names of their types and of their `orderBy` values spell them.
macro_rules! aggregate {
	(type) => {
		"(?:Sum|DistinctCount|Min|Max|Average|StddevSample|StddevPopulation|VarianceSample|VariancePopulation)"
	};
	(value) => {
		"(?:SUM|DISTINCT_COUNT|MIN|MAX|AVERAGE|STDDEV_SAMPLE|STDDEV_POPULATION|VARIANCE_SAMPLE|VARIANCE_POPULATION)"
	};
}

/// Differences that are intended, as `(side, pattern, reason)`.
///
/// `side` is `"rust"` for a fact only the Rust schema has and `"ts"` for one only the
/// TypeScript schema has. `pattern` is a regular expression matched against the whole
/// fact (see [`facts`] for the fact syntax).
const ACCEPTED: &[(&str, &str, &str)] = &[
	// The reference lists a column in every place a column goes, without asking whether the
	// schema shows it: `AddAggregateTypesPlugin` walks `table.attributes` and never looks at
	// `@omit`, `PgDistinctPlugin` only skips names that start with `_`, and the fork of
	// `OrderByAggregatesPlugin` leaves out `_id` but not `_block_range`. So a client can read the
	// value of a column tagged `@omit` (`aggregates { max { secret } }` under a filter on `id`,
	// `orderBy: PARTS_MAX_SECRET_WEIGHT_ASC` and the cursor, `distinct: [SECRET]`), and compare it
	// (`having`, the `aggregates` filter of a relation). This service offers none of them for a
	// column it hides: see the migration guide, section 5.2.
	(
		"ts",
		concat!(r"^field \w+", aggregate!(type), r"Aggregates\.", hidden!(camel), r": \w+!?$"),
		"aggregate types do not offer a column the schema hides",
	),
	(
		"ts",
		concat!(r"^input \w+", aggregate!(type), r"AggregateFilter\.", hidden!(camel), r": \w+$"),
		"the aggregates filter of a relation does not offer a column the schema hides",
	),
	(
		"ts",
		concat!(r"^input \w+Having", aggregate!(type), r"Input\.", hidden!(camel), r": \w+$"),
		"`having` does not compare an aggregate of a column the schema hides",
	),
	(
		"ts",
		concat!(
			r"^enum \w+OrderBy\.\w+_",
			aggregate!(value),
			"_",
			hidden!(upper),
			r"_(?:ASC|DESC)$"
		),
		"no `orderBy` value for an aggregate of a column the schema hides",
	),
	(
		"ts",
		concat!(r"^enum \w+_distinct_enum\.", hidden!(upper), "$"),
		"`distinct` does not name a column the schema hides",
	),
	// GraphQL introspection meta-types follow the spec version of each engine
	// (`specifiedByURL` vs `specifiedByUrl`, `isOneOf`, `includeDeprecated` nullability).
	(
		"rust",
		r"^(type|field|arg|enum|input) __\w+",
		"introspection meta-types: newer spec in async-graphql",
	),
	(
		"ts",
		r"^(type|field|arg|enum|input) __\w+",
		"introspection meta-types: older spec in graphql-js 15",
	),
	// GetMetadataPlugin declares `_MetadatasEdge`, but `_Metadatas` has no `edges` field, so
	// nothing can select it. async-graphql leaves unreachable types out of the schema.
	("ts", r"^(type|field) _MetadatasEdge\b", "declared by TS but unreachable from any field"),
	// Compatibility with clients written against earlier omnihedron releases, which only
	// ever offered `blockHeight`. On projects whose history mode is `timestamp` the TS name
	// (`timestamp`) is registered and `blockHeight` stays accepted beside it.
	(
		"rust",
		r"^arg \w+\.\w+\(blockHeight\): String$",
		"`blockHeight` kept beside `timestamp` for existing clients",
	),
	// async-graphql lists its built-in scalars whether or not a field uses them. The `omniplex`
	// schema has no float column, so the TypeScript service has no `Float` there.
	("rust", r"^type Float SCALAR$", "a built-in scalar no field uses"),
	// A filtered row count next to the other aggregates. PostGraphile has no such field;
	// existing omnihedron clients use it.
	(
		"rust",
		r"^field \w+Aggregates\.count: BigInt!$",
		"`aggregates { count }` kept for existing clients",
	),
];

/// One-to-one fields that `@singleForeignFieldName` names: (type, the TypeScript name, the name
/// here). SubQuery and Omniplex write the tag in that spelling. PostGraphile only knows
/// `@foreignSingleFieldName`, so the TypeScript service names such a field after the table. The
/// tag is honoured here, and the TypeScript facts are renamed before the comparison, so that the
/// field's type, arguments and filter are still compared.
const TAG_NAMED: &[(&str, &str, &str)] = &[
	("TestAuthor", "authoredTestAuthorProfile", "profile"),
	("TestOrder", "testOrderReceiptByOrderId", "receipt"),
	("TestOrder", "testOrderDispatchByOrderId", "dispatch"),
	("RelayerV2", "relayerActivityByRelayerId", "latestActivity"),
];

/// A fact of the TypeScript schema under the name a [`TAG_NAMED`] field has here.
fn tag_named(fact: &str) -> String {
	for (on, theirs, ours) in TAG_NAMED {
		for (before, after) in [
			(format!("field {on}.{theirs}:"), format!("field {on}.{ours}:")),
			(format!("arg {on}.{theirs}("), format!("arg {on}.{ours}(")),
			(format!("input {on}Filter.{theirs}:"), format!("input {on}Filter.{ours}:")),
			(
				format!("input {on}Filter.{theirs}Exists:"),
				format!("input {on}Filter.{ours}Exists:"),
			),
		] {
			if let Some(rest) = fact.strip_prefix(&before) {
				return format!("{after}{rest}");
			}
		}
	}
	fact.to_string()
}

fn type_ref(t: &Value) -> String {
	match t["kind"].as_str() {
		Some("NON_NULL") => format!("{}!", type_ref(&t["ofType"])),
		Some("LIST") => format!("[{}]", type_ref(&t["ofType"])),
		_ => t["name"].as_str().unwrap_or("?").to_string(),
	}
}

fn default_of(v: &Value) -> String {
	match v["defaultValue"].as_str() {
		Some(d) => format!(" = {d}"),
		None => String::new(),
	}
}

/// Flatten a schema into one line per fact, so two schemas can be compared as sets.
///
/// ```text
/// root query Query
/// type Transfer OBJECT
/// interface Transfer: Node
/// field Transfer.amount: BigFloat!
/// arg Query.transfers(first): Int
/// arg Query.transfers(orderBy): [TransfersOrderBy!] = [PRIMARY_KEY_ASC]
/// input TransferFilter.amount: BigFloatFilter
/// enum TransfersOrderBy.AMOUNT_ASC
/// possible Node: Transfer
/// deprecated Owner.someField
/// ```
fn facts(schema: &Value) -> BTreeSet<String> {
	let mut out = BTreeSet::new();
	for (label, key) in
		[("query", "queryType"), ("mutation", "mutationType"), ("subscription", "subscriptionType")]
	{
		if let Some(name) = schema[key]["name"].as_str() {
			out.insert(format!("root {label} {name}"));
		}
	}
	for t in schema["types"].as_array().into_iter().flatten() {
		let name = t["name"].as_str().unwrap_or("?");
		out.insert(format!("type {name} {}", t["kind"].as_str().unwrap_or("?")));
		for i in t["interfaces"].as_array().into_iter().flatten() {
			out.insert(format!("interface {name}: {}", i["name"].as_str().unwrap_or("?")));
		}
		for p in t["possibleTypes"].as_array().into_iter().flatten() {
			out.insert(format!("possible {name}: {}", p["name"].as_str().unwrap_or("?")));
		}
		for f in t["fields"].as_array().into_iter().flatten() {
			let field = f["name"].as_str().unwrap_or("?");
			out.insert(format!("field {name}.{field}: {}", type_ref(&f["type"])));
			if f["isDeprecated"].as_bool() == Some(true) {
				out.insert(format!("deprecated {name}.{field}"));
			}
			for a in f["args"].as_array().into_iter().flatten() {
				out.insert(format!(
					"arg {name}.{field}({}): {}{}",
					a["name"].as_str().unwrap_or("?"),
					type_ref(&a["type"]),
					default_of(a)
				));
			}
		}
		for f in t["inputFields"].as_array().into_iter().flatten() {
			out.insert(format!(
				"input {name}.{}: {}{}",
				f["name"].as_str().unwrap_or("?"),
				type_ref(&f["type"]),
				default_of(f)
			));
		}
		for e in t["enumValues"].as_array().into_iter().flatten() {
			out.insert(format!("enum {name}.{}", e["name"].as_str().unwrap_or("?")));
		}
	}
	out
}

async fn schema_facts(url: &str) -> BTreeSet<String> {
	let resp = TestClient::new(url).query(INTROSPECTION).await;
	assert!(
		!has_graphql_errors(&resp),
		"introspection failed on {url}: {}",
		serde_json::to_string(&resp["errors"]).unwrap()
	);
	facts(&resp["data"]["__schema"])
}

/// Compare the two schemas of one service pair and fail on any unaccepted difference.
/// Returns the accepted-list entries that matched at least one fact.
async fn assert_schema_parity(label: &str, ts_url: &str, rust_url: &str) -> BTreeSet<usize> {
	let (ts, rust) = (schema_facts(ts_url).await, schema_facts(rust_url).await);
	let ts: BTreeSet<String> = ts.iter().map(|fact| tag_named(fact)).collect();
	let accepted: Vec<(&str, Regex, &str)> = ACCEPTED
		.iter()
		.map(|(side, pattern, reason)| {
			(*side, Regex::new(pattern).expect("valid pattern"), *reason)
		})
		.collect();

	let mut used = BTreeSet::new();
	let mut unexpected = Vec::new();
	for (side, only) in [("ts", ts.difference(&rust)), ("rust", rust.difference(&ts))] {
		for fact in only {
			match accepted.iter().position(|(s, re, _)| *s == side && re.is_match(fact)) {
				Some(i) => {
					used.insert(i);
				},
				None => unexpected.push(format!("only in {side}: {fact}")),
			}
		}
	}

	println!("[{label}] ts facts: {}, rust facts: {}", ts.len(), rust.len());
	if !unexpected.is_empty() {
		let shown: Vec<&String> = unexpected.iter().take(80).collect();
		panic!(
			"[{label}] {} schema differences are neither fixed nor accepted (showing up to 80):\n{}",
			unexpected.len(),
			shown.iter().map(|s| format!("  {s}")).collect::<Vec<_>>().join("\n")
		);
	}
	used
}

#[tokio::test]
async fn schema_matches_typescript() {
	let mut used = BTreeSet::new();
	let mut ran = false;
	if services_available() {
		used.extend(assert_schema_parity("app", &ts_url(), &rust_url()).await);
		ran = true;
	}
	if edge_services_available() {
		used.extend(assert_schema_parity("edge", &edge_ts_url(), &edge_rust_url()).await);
		ran = true;
	}
	if omniplex_services_available() {
		used.extend(
			assert_schema_parity("omniplex", &omniplex_ts_url(), &omniplex_rust_url()).await,
		);
		ran = true;
	}
	if !ran {
		eprintln!("SKIP: no service pair available.");
		return;
	}
	// Only judge staleness when every pair was compared: an entry may exist for one schema only.
	if services_available() && edge_services_available() && omniplex_services_available() {
		let stale: Vec<&str> = ACCEPTED
			.iter()
			.enumerate()
			.filter(|(i, _)| !used.contains(i))
			.map(|(_, (_, pattern, _))| *pattern)
			.collect();
		assert!(
			stale.is_empty(),
			"accepted differences that no longer occur — remove them: {stale:?}"
		);
	}
}
