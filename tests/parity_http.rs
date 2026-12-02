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

//! The HTTP behaviour of the service, compared request by request with the TypeScript service
//! (Apollo Server 3 on Express): which requests are errors and with which status, code and
//! headers, what a response looks like, and that no request can take the process down.
//!
//! Needs the `edge` pair. A response is compared on its status, the headers that matter to a
//! client, and its body as JSON with the stack traces Apollo adds in development removed. The
//! text of a GraphQL *validation* message is the engine's own and is not compared, only the
//! code; every message Apollo itself writes is.
//!
//! The limits (`--query-depth-limit`, ...), subscriptions and hot reload need a service started
//! with flags or a database that changes underneath it; their unit tests are in `src/pipeline`,
//! `src/validation`, `src/schema/subscriptions.rs` and `src/db`.

#[allow(unused)]
mod common;
use std::{collections::BTreeMap, io::Write};

use common::*;
use serde_json::{Value, json};

const HEADERS: [&str; 10] = [
	"content-type",
	"cache-control",
	"allow",
	"access-control-allow-origin",
	"access-control-allow-methods",
	"access-control-allow-headers",
	"vary",
	"query-complexity",
	"max-query-complexity",
	"content-encoding",
];

struct Reply {
	status: u16,
	headers: BTreeMap<String, String>,
	text: String,
}

impl Reply {
	fn json(&self) -> Option<Value> {
		serde_json::from_str(&self.text).ok()
	}

	/// The keys of the top-level `data` object, in the order they were written.
	fn data_keys(&self) -> Vec<String> {
		let body = &self.text;
		let Some(start) = body.find("\"data\":{") else { return vec![] };
		let (mut depth, mut keys, mut chars) = (0, vec![], body[start + 7..].chars().peekable());
		while let Some(c) = chars.next() {
			match c {
				'{' | '[' => depth += 1,
				'}' | ']' => {
					depth -= 1;
					if depth == 0 {
						break;
					}
				},
				'"' => {
					let mut s = String::new();
					while let Some(c) = chars.next() {
						match c {
							'\\' => {
								chars.next();
							},
							'"' => break,
							c => s.push(c),
						}
					}
					if depth == 1 && chars.peek() == Some(&':') {
						keys.push(s);
					}
				},
				_ => {},
			}
		}
		keys
	}
}

#[derive(Clone)]
struct Req {
	method: &'static str,
	path: String,
	headers: Vec<(&'static str, String)>,
	body: Option<Vec<u8>>,
}

impl Req {
	fn post(body: &Value) -> Self {
		Self {
			method: "POST",
			path: "/".into(),
			headers: vec![("content-type", "application/json".into())],
			body: Some(body.to_string().into_bytes()),
		}
	}

	fn raw(content_type: Option<&str>, body: &[u8]) -> Self {
		let mut req =
			Self { method: "POST", path: "/".into(), headers: vec![], body: Some(body.to_vec()) };
		if let Some(ct) = content_type {
			req.headers.push(("content-type", ct.into()));
		}
		req
	}

	fn get(path: &str) -> Self {
		Self { method: "GET", path: path.into(), headers: vec![], body: None }
	}

	fn method(method: &'static str, path: &str) -> Self {
		Self { method, path: path.into(), headers: vec![], body: None }
	}

	fn header(mut self, name: &'static str, value: &str) -> Self {
		self.headers.push((name, value.into()));
		self
	}

	fn at(mut self, path: &str) -> Self {
		self.path = path.into();
		self
	}
}

fn encode(s: &str) -> String {
	url_escape(s)
}

fn url_escape(s: &str) -> String {
	s.bytes()
		.map(|b| match b {
			b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' =>
				(b as char).to_string(),
			_ => format!("%{b:02X}"),
		})
		.collect()
}

async fn send(base: &str, req: &Req) -> Reply {
	// Accept-Encoding stays off unless a test asks for it, so bodies arrive as written.
	let client = reqwest::Client::builder()
		.no_gzip()
		.no_brotli()
		.no_deflate()
		.redirect(reqwest::redirect::Policy::none())
		.timeout(std::time::Duration::from_secs(30))
		.build()
		.unwrap();
	let method = reqwest::Method::from_bytes(req.method.as_bytes()).unwrap();
	let mut builder = client.request(method, format!("{base}{}", req.path));
	for (name, value) in &req.headers {
		builder = builder.header(*name, value);
	}
	if let Some(body) = &req.body {
		builder = builder.body(body.clone());
	}
	let response = builder
		.send()
		.await
		.unwrap_or_else(|e| panic!("{} {} failed: {e}", req.method, req.path));
	let status = response.status().as_u16();
	let headers = HEADERS
		.iter()
		.filter_map(|h| {
			Some((h.to_string(), response.headers().get(*h)?.to_str().ok()?.to_owned()))
		})
		.map(|(k, v)| {
			let v = if k == "content-type" { v.to_lowercase().replace(' ', "") } else { v };
			(k, v)
		})
		.collect();
	let text = response.text().await.unwrap_or_default();
	Reply { status, headers, text }
}

/// Without stack traces, and with validation message text replaced unless `exact`.
fn normalise(value: &Value, exact: bool) -> Value {
	match value {
		Value::Object(map) => Value::Object(
			map.iter()
				.filter(|(k, _)| *k != "exception")
				.map(|(k, v)| match (k.as_str(), v) {
					("message", Value::String(_)) if !exact => (k.clone(), json!("<message>")),
					_ => (k.clone(), normalise(v, exact)),
				})
				.collect(),
		),
		Value::Array(items) => Value::Array(items.iter().map(|v| normalise(v, exact)).collect()),
		other => other.clone(),
	}
}

struct Pair {
	ts: String,
	rust: String,
}

fn pair() -> Option<Pair> {
	edge_services_available().then(|| Pair { ts: edge_ts_url(), rust: edge_rust_url() })
}

impl Pair {
	/// The same request to both; everything that matters to a client must agree. `exact` keeps
	/// the message text of GraphQL errors in the comparison.
	async fn same(&self, name: &str, req: &Req, exact: bool) -> (Reply, Reply) {
		self.same_but(name, req, exact, &[]).await
	}

	/// [`Self::same`] without the headers in `ignore`.
	async fn same_but(
		&self,
		name: &str,
		req: &Req,
		exact: bool,
		ignore: &[&str],
	) -> (Reply, Reply) {
		let (mut ts, mut rust) = (send(&self.ts, req).await, send(&self.rust, req).await);
		for header in ignore {
			ts.headers.remove(*header);
			rust.headers.remove(*header);
		}
		assert_eq!(
			ts.status, rust.status,
			"{name}: status\n ts:   {}\n rust: {}",
			ts.text, rust.text
		);
		let pick = |r: &Reply| {
			r.headers
				.iter()
				// Compression headers depend on the size of the answer, not on the request.
				.filter(|(k, _)| k.as_str() != "vary" || r.headers.contains_key("vary"))
				.map(|(k, v)| (k.clone(), v.clone()))
				.collect::<BTreeMap<_, _>>()
		};
		assert_eq!(pick(&ts), pick(&rust), "{name}: headers");
		match (ts.json(), rust.json()) {
			(Some(t), Some(r)) => {
				assert_eq!(normalise(&t, exact), normalise(&r, exact), "{name}: body");
			},
			_ => assert_eq!(ts.text.trim(), rust.text.trim(), "{name}: body text"),
		}
		(ts, rust)
	}
}

const ITEMS: &str = "{ items(first: 2, orderBy: ID_ASC) { nodes { id } totalCount } }";

fn query(q: &str) -> Req {
	Req::post(&json!({ "query": q }))
}

// ── F3, F4, F5, F19: where GraphQL is served and how it answers ───────────────────────────────

#[tokio::test]
async fn f3_graphql_is_served_on_every_path() {
	let Some(p) = pair() else { return };
	for path in ["/", "/graphql", "/foo/bar", "//", "/?x=1", "/graphql/"] {
		p.same(&format!("POST {path}"), &query(ITEMS).at(path), true).await;
		p.same(
			&format!("GET {path}"),
			&Req::get(&format!(
				"{path}{}query={}",
				if path.contains('?') { "&" } else { "?" },
				encode(ITEMS)
			)),
			true,
		)
		.await;
	}
}

#[tokio::test]
async fn f4_get_with_a_query_string() {
	let Some(p) = pair() else { return };
	let vars = encode(r#"{"f":1}"#);
	let q = encode("query($f:Int){ items(first:$f, orderBy: ID_ASC){ nodes { id } } }");
	for (name, path) in [
		("query only", format!("/?query={}", encode(ITEMS))),
		("variables", format!("/?query={q}&variables={vars}")),
		(
			"operation name",
			format!(
				"/?query={}&operationName=B",
				encode("query A{__typename} query B{items(first:1, orderBy: ID_ASC){totalCount}}")
			),
		),
		("no query", "/".to_owned()),
		("empty query", "/?query=".to_owned()),
		("bad variables", format!("/?query={q}&variables={}", encode("{f"))),
		("repeated query", format!("/?query={}&query={}", encode("{ a }"), encode("{ b }"))),
	] {
		p.same(&format!("GET {name}"), &Req::get(&path), true).await;
	}
}

#[tokio::test]
async fn f5_responses_are_application_json() {
	let Some(p) = pair() else { return };
	let (ts, rust) = p.same("single", &query("{ __typename }"), true).await;
	assert_eq!(ts.headers["content-type"], "application/json;charset=utf-8");
	assert_eq!(rust.headers["content-type"], ts.headers["content-type"]);
	p.same("batch", &Req::post(&json!([{ "query": "{ __typename }" }])), true).await;
}

#[tokio::test]
async fn f19_cache_control_only_on_successful_single_queries() {
	let Some(p) = pair() else { return };
	let (ts, rust) = p.same("query", &query(ITEMS), true).await;
	assert_eq!(ts.headers.get("cache-control").map(String::as_str), Some("max-age=5, public"));
	assert_eq!(rust.headers.get("cache-control"), ts.headers.get("cache-control"));
	for (name, req) in [
		("typename", query("{ __typename }")),
		("error", query("{ nope }")),
		("batch", Req::post(&json!([{ "query": ITEMS }]))),
		("introspection", query("{ __schema { queryType { name } } }")),
	] {
		let (ts, _) = p.same(name, &req, false).await;
		assert!(!ts.headers.contains_key("cache-control"), "{name}");
	}
}

// ── F6, F9, F10: request errors ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn f6_request_errors_are_400_without_data() {
	let Some(p) = pair() else { return };
	for (name, body) in [
		("syntax", json!({ "query": "{ items(first:1) { totalCount }" })),
		("unknown field", json!({ "query": "{ items(first:1) { totalCount } nope }" })),
		("unknown argument", json!({ "query": "{ items(nope: 1) { totalCount } }" })),
		("argument type", json!({ "query": "{ items(first: \"x\") { totalCount } }" })),
		("missing argument", json!({ "query": "{ item { id } }" })),
		("undeclared variable", json!({ "query": "{ items(first: $f) { totalCount } }" })),
		("unused variable", json!({ "query": "query($f: Int){ items(first:1) { totalCount } }" })),
		("unknown fragment", json!({ "query": "{ ...F }" })),
		(
			"unused fragment",
			json!({ "query": "{ __typename } fragment F on Query { __typename }" }),
		),
		("two operations", json!({ "query": "query A { __typename } query B { __typename }" })),
		("unknown operation", json!({ "query": "query A { __typename }", "operationName": "B" })),
		(
			"variable type",
			json!({ "query": "query($f: Int){ items(first:$f){ totalCount } }", "variables": { "f": "abc" } }),
		),
		(
			"required variable",
			json!({ "query": "query($f: Int!){ items(first:$f){ totalCount } }" }),
		),
		(
			"null variable",
			json!({ "query": "query($f: Int!){ items(first:$f){ totalCount } }", "variables": { "f": null } }),
		),
		("variables not an object", json!({ "query": "{ __typename }", "variables": 5 })),
		("no query", json!({ "variables": {} })),
		("empty query", json!({ "query": "" })),
		("mutation", json!({ "query": "mutation { __typename }" })),
	] {
		let (ts, rust) = p.same(name, &Req::post(&body), false).await;
		assert_eq!(ts.status, 400, "{name}");
		let rust = rust.json().unwrap();
		assert!(rust.get("data").is_none(), "{name}: {rust}");
		assert!(rust["errors"][0]["extensions"]["code"].is_string(), "{name}: {rust}");
	}
}

#[tokio::test]
async fn f9_f10_int_values_are_32_bit_integers() {
	let Some(p) = pair() else { return };
	let q = "query($f: Int){ items(first:$f, orderBy: ID_ASC){ totalCount nodes { id } } }";
	for (name, body) in [
		("literal too big", br#"{"query":"{ items(first: 99999999999) { totalCount } }"}"#.to_vec()),
		("literal at the edge", br#"{"query":"{ items(first: 2147483647) { totalCount } }"}"#.to_vec()),
		("literal over the edge", br#"{"query":"{ items(first: 2147483648) { totalCount } }"}"#.to_vec()),
		("variable too big", json!({ "query": q, "variables": { "f": 99999999999_i64 } }).to_string().into_bytes()),
		("variable 2.0", br#"{"query":"query($f: Int){ items(first:$f, orderBy: ID_ASC){ totalCount nodes { id } } }","variables":{"f":2.0}}"#.to_vec()),
		("variable 1.5", json!({ "query": q, "variables": { "f": 1.5 } }).to_string().into_bytes()),
		("variable string", json!({ "query": q, "variables": { "f": "1" } }).to_string().into_bytes()),
		("variable true", json!({ "query": q, "variables": { "f": true } }).to_string().into_bytes()),
	] {
		p.same(name, &Req::raw(Some("application/json"), &body), false).await;
	}
}

// ── F8, F44, relations F44: execution ─────────────────────────────────────────────────────────

#[tokio::test]
async fn f8_data_keys_follow_the_query() {
	let Some(p) = pair() else { return };
	let q = "{ a: items(first:1, orderBy: ID_ASC){ totalCount } b: __typename c: _metadata { chain } d: owners(first:1, orderBy: ID_ASC){ nodes { id } } e: __typename }";
	let (ts, rust) = p.same("root fields", &query(q), true).await;
	assert_eq!(ts.data_keys(), ["a", "b", "c", "d", "e"]);
	assert_eq!(rust.data_keys(), ts.data_keys());
	let q = "{ ... { b: __typename } items(first:1){ totalCount } a: __typename ...F } fragment F on Query { f: __typename a: __typename }";
	let (ts, rust) = p.same("fragments", &query(q), true).await;
	assert_eq!(rust.data_keys(), ts.data_keys());
}

#[tokio::test]
async fn f44_directives_see_variable_defaults() {
	let Some(p) = pair() else { return };
	for (name, body) in [
		(
			"include default true",
			json!({ "query": "query($w: Boolean = true){ items(first:1, orderBy: ID_ASC){ nodes { id name @include(if:$w) } } }" }),
		),
		(
			"skip default true",
			json!({ "query": "query($w: Boolean = true){ items(first:1, orderBy: ID_ASC){ nodes { id name @skip(if:$w) } } }" }),
		),
		(
			"given beats default",
			json!({ "query": "query($w: Boolean = true){ items(first:1, orderBy: ID_ASC){ nodes { id name @include(if:$w) } } }", "variables": { "w": false } }),
		),
		(
			"root skipped by default",
			json!({ "query": "query($s: Boolean = true){ items(first:1) @skip(if:$s) { totalCount } __typename }" }),
		),
		(
			"everything skipped",
			json!({ "query": "{ items(first:1) @skip(if: true) { totalCount } }" }),
		),
		(
			"missing required",
			json!({ "query": "query($w: Boolean!){ items(first:1){ nodes { id name @include(if:$w) } } }" }),
		),
		(
			"default for an argument",
			json!({ "query": "query($f: Int = 1){ items(first:$f, orderBy: ID_ASC){ nodes { id } } }" }),
		),
	] {
		p.same(name, &Req::post(&body), false).await;
	}
}

// ── F13..F15, F20, F21: bodies ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn f13_persisted_queries() {
	use sha2::{Digest, Sha256};
	let Some(p) = pair() else { return };
	// A query text no earlier run has registered with the TypeScript service.
	let stamp = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_nanos();
	let text = format!("{{ __typename }} # apq {stamp}");
	let hash = hex::encode(Sha256::digest(text.as_bytes()));
	let ext = |hash: &str, version: Value| json!({ "persistedQuery": { "version": version, "sha256Hash": hash } });
	for (name, body) in [
		("hash alone, unknown", json!({ "extensions": ext(&hash, json!(1)) })),
		("register", json!({ "query": text, "extensions": ext(&hash, json!(1)) })),
		("hash alone, known", json!({ "extensions": ext(&hash, json!(1)) })),
		("wrong hash", json!({ "query": text, "extensions": ext(&"0".repeat(64), json!(1)) })),
		("version 2", json!({ "extensions": ext(&hash, json!(2)) })),
		("malformed", json!({ "extensions": { "persistedQuery": "x" } })),
	] {
		p.same(name, &Req::post(&body), true).await;
	}
}

#[tokio::test]
async fn f14_f15_body_formats() {
	let Some(p) = pair() else { return };
	let form = format!(
		"query={}&variables={}",
		encode("query($f:Int){ items(first:$f, orderBy: ID_ASC){ totalCount } }"),
		encode(r#"{"f":2}"#)
	);
	let q = "query($f:Int){ items(first:$f, orderBy: ID_ASC){ nodes { id } } }";
	let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
	gzip.write_all(br#"{"query":"{ __typename }"}"#).unwrap();
	let gzip = gzip.finish().unwrap();
	for (name, req) in [
		("variables as a string", Req::post(&json!({ "query": q, "variables": "{\"f\":1}" }))),
		("variables as an array", Req::post(&json!({ "query": q, "variables": [1] }))),
		("variables as bad json", Req::post(&json!({ "query": q, "variables": "{f" }))),
		("form", Req::raw(Some("application/x-www-form-urlencoded"), form.as_bytes())),
		(
			"form with an operation name",
			Req::raw(
				Some("application/x-www-form-urlencoded"),
				format!("query={}&operationName=", encode("{ __typename }")).as_bytes(),
			),
		),
		("gzip", Req::raw(Some("application/json"), &gzip).header("content-encoding", "gzip")),
		(
			"corrupt gzip",
			Req::raw(Some("application/json"), b"nope").header("content-encoding", "gzip"),
		),
		(
			"unknown encoding",
			Req::raw(Some("application/json"), b"{}").header("content-encoding", "br"),
		),
		("charset", Req::raw(Some("application/json; charset=latin1"), b"{}")),
		("text/plain", Req::raw(Some("text/plain"), br#"{"query":"{ __typename }"}"#)),
		("no content type", Req::raw(None, br#"{"query":"{ __typename }"}"#)),
		("application/graphql", Req::raw(Some("application/graphql"), b"{ __typename }")),
		(
			"graphql+json",
			Req::raw(Some("application/graphql+json"), br#"{"query":"{ __typename }"}"#),
		),
		("upper-case type", Req::raw(Some("APPLICATION/JSON"), br#"{"query":"{ __typename }"}"#)),
		("empty body", Req::raw(Some("application/json"), b"")),
		("empty object", Req::raw(Some("application/json"), b"{}")),
		("scalar body", Req::raw(Some("application/json"), b"42")),
		("null body", Req::raw(Some("application/json"), b"null")),
		("query not a string", Req::post(&json!({ "query": 123 }))),
		("query is a document", Req::post(&json!({ "query": { "kind": "Document" } }))),
		(
			"extensions not json",
			Req::post(&json!({ "query": "{ __typename }", "extensions": "{x" })),
		),
		("operation name 5", Req::post(&json!({ "query": "{ __typename }", "operationName": 5 }))),
	] {
		// Parser messages of the JSON body differ in wording between JavaScript and Rust.
		p.same(name, &req, false).await;
	}
}

#[tokio::test]
async fn f20_the_body_limit_is_100_kib() {
	let Some(p) = pair() else { return };
	let padded = |len: usize| {
		let mut text = String::from(r#"{"query":"{ __typename } #"#);
		text.push_str(&"a".repeat(len - text.len() - 2));
		text.push_str("\"}");
		text.into_bytes()
	};
	for len in [99_000, 102_400, 102_401, 110_031, 1_048_576, 2_100_031] {
		p.same(&format!("{len} bytes"), &Req::raw(Some("application/json"), &padded(len)), true)
			.await;
	}
}

#[tokio::test]
async fn f21_batches() {
	let Some(p) = pair() else { return };
	let one = json!({ "query": "{ __typename }" });
	for (name, body) in [
		("empty", json!([])),
		("one", json!([one])),
		("three", json!([one, one, { "query": ITEMS }])),
		(
			"mixed errors",
			json!([one, { "query": "{ nope }" }, { "query": "{ x" }, { "query": "" }]),
		),
		("non-objects", json!([one, 5, "x"])),
		("with null", json!([one, null])),
		("nested array", json!([[one]])),
		("empty object", json!([{}])),
		(
			"apq miss",
			json!([{ "extensions": { "persistedQuery": { "version": 1, "sha256Hash": "1".repeat(64) } } }, one]),
		),
	] {
		// Batch items run at once and the response carries the `query-complexity` of the one that
		// finishes last; how Node orders the finishes of items that fail at different points is
		// not something to copy, so a mixed batch is not compared on that header.
		let mixed = name != "one" && name != "three";
		let ignore: &[&str] = if mixed { &["query-complexity"] } else { &[] };
		p.same_but(name, &Req::post(&body), false, ignore).await;
	}
}

// ── F16, F17, other methods ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn f16_the_apollo_health_check() {
	let Some(p) = pair() else { return };
	for path in [
		"/.well-known/apollo/server-health",
		"/.well-known/apollo/server-health/",
		"/.well-known/apollo/server-health/x",
		"/.well-known/apollo/server-healthx",
	] {
		for method in ["GET", "POST", "HEAD", "OPTIONS", "PUT"] {
			p.same(&format!("{method} {path}"), &Req::method(method, path), true).await;
		}
	}
}

#[tokio::test]
async fn f17_cors_preflight_echoes_the_requested_headers() {
	let Some(p) = pair() else { return };
	for (name, headers) in [
		(
			"bare",
			vec![("origin", "https://example.com"), ("access-control-request-method", "POST")],
		),
		(
			"one header",
			vec![
				("origin", "https://example.com"),
				("access-control-request-method", "POST"),
				("access-control-request-headers", "content-type"),
			],
		),
		(
			"several",
			vec![
				("origin", "https://example.com"),
				("access-control-request-method", "POST"),
				("access-control-request-headers", "content-type,authorization,x-custom"),
			],
		),
		("no origin", vec![("access-control-request-method", "POST")]),
	] {
		for path in ["/", "/graphql", "/foo"] {
			let mut req = Req::method("OPTIONS", path);
			for (k, v) in &headers {
				req = req.header(k, v);
			}
			let (ts, rust) = p.same(&format!("{name} {path}"), &req, true).await;
			assert_eq!(ts.status, 204);
			assert_eq!(
				rust.headers["access-control-allow-methods"],
				"GET,HEAD,PUT,PATCH,POST,DELETE"
			);
		}
	}
	let actual = query("{ nope }").header("origin", "https://example.com");
	p.same("actual request", &actual, false).await;
}

#[tokio::test]
async fn other_methods_are_405() {
	let Some(p) = pair() else { return };
	for method in ["PUT", "DELETE", "PATCH", "HEAD"] {
		let (ts, _) = p.same(method, &Req::method(method, "/"), true).await;
		assert_eq!(ts.status, 405);
		assert_eq!(ts.headers["allow"], "GET, POST");
	}
	p.same("GET without a query", &Req::get("/"), true).await;
}

// ── F18: query-complexity headers ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn f18_the_complexity_header() {
	let Some(p) = pair() else { return };
	for (name, body) in [
		("typename", json!({ "query": "{ __typename }" })),
		("fields", json!({ "query": ITEMS })),
		("introspection", json!({ "query": "{ __schema { queryType { name } } }" })),
		(
			"two operations, one named",
			json!({ "query": "query A { items(first:1){ totalCount } } query B { owners(first:1){ totalCount } }", "operationName": "B" }),
		),
		(
			"two operations, none named",
			json!({ "query": "query A { __typename } query B { items(first:1){ totalCount } }" }),
		),
		(
			"skipped by a variable",
			json!({ "query": "query($s:Boolean!){ items(first:1) @skip(if:$s) { nodes { id name } } }", "variables": { "s": true } }),
		),
		(
			"skipped by a default",
			json!({ "query": "query($s:Boolean = true){ items(first:1) @skip(if:$s) { nodes { id name } } }" }),
		),
		(
			"interface",
			json!({ "query": "{ node(nodeId: \"x\") { nodeId ... on Item { id name } ... on Owner { id } } }" }),
		),
		("syntax error", json!({ "query": "{ items(" })),
		("validation error", json!({ "query": "{ nope }" })),
	] {
		let (ts, rust) = p.same(name, &Req::post(&body), false).await;
		assert_eq!(
			rust.headers.get("query-complexity"),
			ts.headers.get("query-complexity"),
			"{name}"
		);
	}
}

// ── F1, REPORT 2.1: nothing a client sends can take the process down ──────────────────────────

#[tokio::test]
async fn f1_hostile_documents_are_errors_and_the_service_stays_up() {
	let Some(p) = pair() else { return };
	let nested = |n: usize| {
		let mut f = String::from("{id:{equalTo:\"x\"}}");
		for _ in 0..n {
			f = format!("{{and:[{f}]}}");
		}
		format!("{{ items(filter: {f}) {{ totalCount }} }}")
	};
	let doubling: String = std::iter::once("{ ...F0 }".to_owned())
		.chain(
			(0..40).map(|i| format!(" fragment F{i} on Query {{ ...F{} ...F{} }}", i + 1, i + 1)),
		)
		.chain(std::iter::once(" fragment F40 on Query { __typename }".to_owned()))
		.collect();
	let chain: String = std::iter::once("{ ...F0 }".to_owned())
		.chain((0..2500).map(|i| format!(" fragment F{i} on Query {{ ...F{} }}", i + 1)))
		.chain(std::iter::once(" fragment F2500 on Query { __typename }".to_owned()))
		.collect();
	let cycle: String = std::iter::once("{ ...F0 }".to_owned())
		.chain((0..2000).map(|i| format!(" fragment F{i} on Query {{ ...F{} }}", (i + 1) % 2000)))
		.collect();
	let cases: Vec<(&str, String, bool)> = vec![
		("self cycle", "{ items(first:1){ nodes { ...A } } } fragment A on Item { id ...A }".into(), true),
		("two-fragment cycle", "{ items(first:1){ nodes { ...A } } } fragment A on Item { id ...B } fragment B on Item { name ...A }".into(), true),
		("unused cycle", "{ __typename } fragment A on Item { ...B } fragment B on Item { ...A }".into(), true),
		("long cycle", cycle, true),
		("literal nested 50", nested(50), false),
		("literal nested 1000", nested(1000), false),
		("list nested 5000", format!("{{ items(filter: {{id: {{in: {}\"x\"{}}}}}) {{ totalCount }} }}", "[".repeat(5000), "]".repeat(5000)), false),
		("braces", format!("{}{}", "{".repeat(20000), "}".repeat(20000)), false),
		("doubling fragments", doubling, false),
		("long fragment chain", chain, false),
	];
	for (name, doc, both) in cases {
		let req = query(&doc);
		let rust = send(&p.rust, &req).await;
		assert!(rust.status == 400 || rust.status == 200, "{name}: status {}", rust.status);
		let alive = send(&p.rust, &query("{ __typename }")).await;
		assert_eq!(alive.status, 200, "{name}: the service did not survive");
		if both && name != "long cycle" {
			// The TypeScript service answers a fragment cycle with a validation error too.
			let ts = send(&p.ts, &req).await;
			assert_eq!((ts.status, rust.status), (400, 400), "{name}");
			assert_eq!(
				normalise(&ts.json().unwrap(), true),
				normalise(&rust.json().unwrap(), true),
				"{name}"
			);
		}
	}
}
