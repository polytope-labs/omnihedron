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

//! A port of Apollo Server 3's `runHttpQuery` and request pipeline, as the TypeScript service
//! runs them: which requests are errors, with which status, code and headers, and what a
//! successful response contains.
//!
//! Each GraphQL operation goes through [`process`]. Parsing, validation, the limits, variable
//! coercion and execution are the engine's work plus [`super::ext`]; this module decides what
//! each outcome looks like on the wire.

use std::{
	collections::HashMap,
	sync::{Arc, Mutex, atomic::Ordering},
};

use async_graphql::{
	Name, Request as GqlRequest, ServerError, Value, Variables,
	dynamic::Schema,
	parser::{
		parse_query,
		types::{ExecutableDocument, OperationDefinition, OperationType},
	},
};
use axum::http::Method;
use serde::Serialize;
use serde_json::{Map, Value as Json};
use sha2::{Digest, Sha256};
use tracing::debug;

use super::{
	ext::{Limits, RequestState},
	shape,
};
use crate::{
	config::Config,
	resolvers::dataloader::RelationLoader,
	validation::{
		INTERNAL_SERVER_ERROR, coded, guard,
		variables::{coerce_variable_values, js_number},
	},
};

const JSON: &str = "application/json; charset=utf-8";
const HTML: &str = "text/html; charset=utf-8";

/// What goes back to the client.
#[derive(Debug)]
pub struct Reply {
	pub status: u16,
	pub content_type: &'static str,
	pub headers: Vec<(&'static str, String)>,
	pub body: String,
}

impl Reply {
	/// A plain-text error, as Express's `res.send(string)` sends it.
	pub fn text(status: u16, message: &str) -> Self {
		Self { status, content_type: HTML, headers: vec![], body: message.to_owned() }
	}

	fn json(status: u16, body: &impl Serialize, headers: Vec<(&'static str, String)>) -> Self {
		// `prettyJSONStringify`: compact JSON and a newline.
		let mut body = serde_json::to_string(body).unwrap_or_else(|_| "{}".into());
		body.push('\n');
		Self { status, content_type: JSON, headers, body }
	}

	/// A body that is already JSON, sent as it is.
	pub fn raw_json(status: u16, body: String) -> Self {
		Self { status, content_type: JSON, headers: vec![], body }
	}

	/// `{"errors": [...]}` with no `data`.
	fn errors(status: u16, errors: &[ServerError], headers: Vec<(&'static str, String)>) -> Self {
		Self::json(status, &Body { errors, data: None }, headers)
	}
}

#[derive(Serialize)]
struct Body<'a> {
	#[serde(skip_serializing_if = "<[ServerError]>::is_empty")]
	errors: &'a [ServerError],
	#[serde(skip_serializing_if = "Option::is_none")]
	data: Option<&'a Value>,
}

/// Automatic persisted queries: Apollo Server keeps registered queries in memory, by hash. This
/// one is bounded, so a client cannot grow it without limit; an evicted query is simply
/// registered again by the client's next full request.
#[derive(Default)]
pub struct ApqCache(Mutex<HashMap<String, String>>);

impl ApqCache {
	const CAPACITY: usize = 10_000;

	fn get(&self, hash: &str) -> Option<String> {
		self.0.lock().expect("apq lock").get(hash).cloned()
	}

	fn set(&self, hash: String, query: String) {
		let mut cache = self.0.lock().expect("apq lock");
		if cache.len() >= Self::CAPACITY &&
			let Some(evicted) = cache.keys().next().cloned()
		{
			cache.remove(&evicted);
		}
		cache.insert(hash, query);
	}
}

/// What a request runs against.
pub struct Ctx<'a> {
	pub schema: Schema,
	pub cfg: &'a Config,
	pub pool: Option<&'a deadpool_postgres::Pool>,
	pub apq: &'a ApqCache,
}

/// The four fields of a GraphQL-over-HTTP request, as `parseGraphQLRequest` extracts them.
#[derive(Debug, Default)]
struct Params {
	/// `None` when the key is absent, which matters to persisted queries.
	query: Option<Json>,
	operation_name: Option<Json>,
	variables: Option<Json>,
	extensions: Option<Json>,
}

/// JavaScript truthiness.
fn truthy(v: &Json) -> bool {
	match v {
		Json::Null => false,
		Json::Bool(b) => *b,
		Json::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
		Json::String(s) => !s.is_empty(),
		_ => true,
	}
}

/// `parseGraphQLRequest`.
fn parse_params(raw: &Json) -> Result<Params, Reply> {
	let bad = |message: &str| Reply::text(400, message);
	let object = match raw {
		Json::Object(o) => o.clone(),
		// `null.query` throws a TypeError, which Apollo answers with a 500.
		Json::Null => {
			let error = coded(
				"Cannot read properties of null (reading 'query')",
				None,
				INTERNAL_SERVER_ERROR,
			);
			return Err(Reply::errors(500, &[error], vec![]));
		},
		// Numbers, strings and arrays have none of these properties.
		_ => Map::new(),
	};
	let mut params = Params {
		query: object.get("query").cloned(),
		operation_name: object.get("operationName").cloned(),
		variables: object.get("variables").cloned(),
		extensions: object.get("extensions").cloned(),
	};
	if let Some(Json::String(s)) = &params.extensions &&
		!s.is_empty()
	{
		params.extensions =
			Some(serde_json::from_str(s).map_err(|_| bad("Extensions are invalid JSON."))?);
	}
	if let Some(query) = &params.query &&
		truthy(query) &&
		!query.is_string()
	{
		return Err(bad(if query.get("kind").is_some_and(|k| k == "Document") {
			"GraphQL queries must be strings. It looks like you're sending the internal graphql-js representation of a parsed query in your request instead of a request in the GraphQL query language. You can convert an AST to a string using the `print` function from `graphql`, or use a client like `apollo-client` which converts the internal representation to a string for you."
		} else {
			"GraphQL queries must be strings."
		}));
	}
	if let Some(Json::String(s)) = &params.variables &&
		!s.is_empty()
	{
		params.variables =
			Some(serde_json::from_str(s).map_err(|_| bad("Variables are invalid JSON."))?);
	}
	Ok(params)
}

/// `runHttpQuery` for a GET or POST whose body or query string parsed to `payload`.
pub async fn run_http_query(ctx: &Ctx<'_>, method: &Method, payload: Json) -> Reply {
	let empty = match &payload {
		Json::Object(o) => o.is_empty(),
		Json::Array(a) => a.is_empty(),
		_ => true,
	};
	match *method {
		Method::POST if empty => {
			return Reply::text(
				400,
				"POST body missing, invalid Content-Type, or JSON object has no keys.",
			);
		},
		Method::GET if empty => return Reply::text(400, "GET query missing."),
		Method::POST | Method::GET => {},
		_ => {
			let mut reply = Reply::text(405, "Apollo Server supports only GET/POST requests.");
			reply.headers.push(("allow", "GET, POST".into()));
			return reply;
		},
	}

	if let Json::Array(items) = payload {
		let mut requests = Vec::with_capacity(items.len());
		for item in &items {
			match parse_params(item) {
				Ok(p) => requests.push(p),
				Err(reply) => return reply,
			}
		}
		// Apollo runs the items concurrently. The response headers are those of whichever item
		// finishes last, which is how `query-complexity` and `cache-control` end up there.
		let headers: Mutex<Vec<(&'static str, String)>> = Mutex::default();
		let responses = futures::future::join_all(requests.into_iter().map(|params| {
			let headers = &headers;
			async move {
				let done = process(ctx, params, true, method).await;
				let mut merged = headers.lock().expect("batch headers lock");
				for (name, value) in done.headers {
					merged.retain(|(n, _)| *n != name);
					merged.push((name, value));
				}
				done.body
			}
		}))
		.await;
		let body = format!("[{}]", responses.join(","));
		return Reply {
			status: 200,
			content_type: JSON,
			headers: headers.into_inner().expect("batch headers lock"),
			body: body + "\n",
		};
	}

	let params = match parse_params(&payload) {
		Ok(p) => p,
		Err(reply) => return reply,
	};
	let done = process(ctx, params, false, method).await;
	let status = done.status.unwrap_or(if done.data.is_none() { 400 } else { 200 });
	let mut reply = if done.data.is_none() && !done.errors.is_empty() {
		Reply::errors(status, &done.errors, done.headers)
	} else {
		Reply::json(status, &Body { errors: &done.errors, data: done.data.as_ref() }, done.headers)
	};
	if done.data.is_none() && done.errors.is_empty() {
		reply.status = status;
	}
	reply
}

/// The outcome of one operation.
struct Processed {
	errors: Vec<ServerError>,
	/// `None` is graphql-js's `undefined`: the request failed before it could run.
	data: Option<Value>,
	status: Option<u16>,
	headers: Vec<(&'static str, String)>,
	/// The item as it appears in a batch response.
	body: String,
}

/// `processGraphQLRequest`.
async fn process(ctx: &Ctx<'_>, params: Params, batched: bool, method: &Method) -> Processed {
	let mut complexity: Option<usize> = None;
	let mut headers: Vec<(&'static str, String)> = Vec::new();
	let outcome = process_inner(ctx, params, batched, method, &mut complexity, &mut headers).await;

	// The complexity plugin's `willSendResponse`: runs for every response, with `undefined` when
	// the operation never got far enough to be measured.
	headers.push((
		"query-complexity",
		complexity.map_or_else(|| "undefined".to_owned(), |c| c.to_string()),
	));
	if let Some(max) = ctx.cfg.query_complexity {
		headers.push(("max-query-complexity", max.to_string()));
	}

	let Outcome { errors, data, status } = outcome;
	let body = serde_json::to_string(&Body { errors: &errors, data: data.as_ref() })
		.unwrap_or_else(|_| "{}".into());
	crate::metrics::record_response_size(body.len());
	Processed { errors, data, status, headers, body }
}

struct Outcome {
	errors: Vec<ServerError>,
	data: Option<Value>,
	status: Option<u16>,
}

impl Outcome {
	/// A request that failed before it ran. Apollo's pipeline errors carry no `locations`; only
	/// the errors of fields that ran do.
	fn failed(mut errors: Vec<ServerError>, status: Option<u16>) -> Self {
		for error in &mut errors {
			error.locations.clear();
		}
		Self { errors, data: None, status }
	}
}

const PERSISTED_QUERY_NOT_FOUND: &str = "PERSISTED_QUERY_NOT_FOUND";

async fn process_inner(
	ctx: &Ctx<'_>,
	params: Params,
	batched: bool,
	method: &Method,
	complexity: &mut Option<usize>,
	headers: &mut Vec<(&'static str, String)>,
) -> Outcome {
	let fail =
		|message: &str| Outcome::failed(vec![coded(message, None, INTERNAL_SERVER_ERROR)], None);

	// ── Persisted queries ───────────────────────────────────────────────────────────────────
	let persisted = params
		.extensions
		.as_ref()
		.and_then(|e| e.get("persistedQuery"))
		.filter(|p| truthy(p));
	let mut register: Option<(String, String)> = None;
	let query: String = if let Some(persisted) = persisted {
		if persisted.get("version").and_then(Json::as_f64) != Some(1.0) {
			return fail("Unsupported persisted query version");
		}
		let hash = persisted.get("sha256Hash").and_then(Json::as_str).unwrap_or_default();
		match &params.query {
			None => match ctx.apq.get(hash) {
				Some(query) => query,
				None => {
					headers.push(("cache-control", "private, no-cache, must-revalidate".into()));
					return Outcome::failed(
						vec![coded("PersistedQueryNotFound", None, PERSISTED_QUERY_NOT_FOUND)],
						Some(200),
					);
				},
			},
			Some(query) => {
				let query = query.as_str().unwrap_or_default().to_owned();
				if hex::encode(Sha256::digest(query.as_bytes())) != hash {
					return fail("provided sha does not match query");
				}
				register = Some((hash.to_owned(), query.clone()));
				query
			},
		}
	} else {
		match params.query.as_ref().and_then(Json::as_str).filter(|q| !q.is_empty()) {
			Some(query) => query.to_owned(),
			None => {
				return fail(
					"GraphQL operations must contain a non-empty `query` or a `persistedQuery` extension.",
				);
			},
		}
	};

	// ── Parse, bounded ──────────────────────────────────────────────────────────────────────
	if let Err(error) = guard::check_source_nesting(&query) {
		return Outcome::failed(vec![error], None);
	}
	let doc = match parse_query(&query) {
		Ok(doc) => doc,
		Err(error) => return Outcome::failed(vec![parse_error(&error)], None),
	};
	if let Err(errors) = guard::check_fragments(&doc) {
		return Outcome::failed(errors, None);
	}
	// A root type that does not exist. The TypeScript service answers this from the complexity
	// plugin with a 400, which is where the request ends up in the pipeline as well.
	if let Ok((_, op)) = select_operation(&doc, params.operation_name.as_ref()) {
		let registry = ctx.schema.registry();
		let missing = match op.node.ty {
			OperationType::Query => false,
			OperationType::Mutation => registry.mutation_type.is_none(),
			OperationType::Subscription => registry.subscription_type.is_none(),
		};
		if missing {
			let message = format!("Schema is not configured for {}s.", op.node.ty);
			return fail(&message);
		}
	}

	// ── What graphql-js would find at execution, held back until validation and the limits ─
	let (variables, mut execution_errors) = match &params.variables {
		None | Some(Json::Null) | Some(Json::Array(_)) => (Map::new(), vec![]),
		Some(Json::Object(map)) => (map.clone(), vec![]),
		Some(_) => (
			Map::new(),
			vec![coded(
				"Variables must be provided as an Object where each property is a variable value. Perhaps look to see if an unparsed JSON string was provided.",
				None,
				INTERNAL_SERVER_ERROR,
			)],
		),
	};
	let mut coerced = Variables::default();
	let mut engine_operation: Option<String> = None;
	match &select_operation(&doc, params.operation_name.as_ref()) {
		Err(error) =>
			if execution_errors.is_empty() {
				execution_errors.push(error.clone());
			},
		Ok((name, op)) => {
			engine_operation = name.map(|n| n.to_string());
			match coerce_variable_values(
				ctx.schema.registry(),
				&op.node.variable_definitions,
				&variables,
			) {
				Ok(values) => coerced = values,
				Err(errors) =>
					if execution_errors.is_empty() {
						execution_errors = errors;
					},
			}
		},
	}

	let state = Arc::new(RequestState {
		operation_name: params
			.operation_name
			.as_ref()
			.filter(|n| truthy(n))
			.map(|n| n.as_str().map(str::to_owned).unwrap_or_else(|| n.to_string())),
		variables,
		limits: Limits {
			complexity: ctx.cfg.query_complexity,
			depth: ctx.cfg.query_depth_limit,
			aliases: ctx.cfg.query_alias_limit,
		},
		execution_errors,
		doc: doc.clone(),
		complexity: Mutex::default(),
		executed: Default::default(),
		hooks_passed: Default::default(),
		field_errors: Mutex::default(),
	});

	// ── Execute ─────────────────────────────────────────────────────────────────────────────
	let start = std::time::Instant::now();
	let mut request = GqlRequest::new(query.as_str()).variables(coerced.clone());
	request.set_parsed_query(doc);
	if let Some(name) = &engine_operation {
		request.operation_name = Some(name.clone());
	}
	let mut request = request.data(ctx.cfg.name.clone()).data(state.clone());
	// Resolvers share one pooled connection per request. Without a pool (tests with a schema
	// that never touches the database) there is nothing to hand them.
	if let Some(pool) = ctx.pool {
		let loader = async_graphql::dataloader::DataLoader::new(
			RelationLoader::new(pool.clone()),
			tokio::spawn,
		);
		let client = match crate::db::RequestClient::new(pool).await {
			Ok(c) => Arc::new(c),
			Err(e) => {
				return Outcome::failed(
					vec![coded(format!("Database unavailable: {e}"), None, INTERNAL_SERVER_ERROR)],
					Some(500),
				);
			},
		};
		request = request.data(loader).data(client);
	}
	let mut response = ctx.schema.execute(request).await;

	*complexity = *state.complexity.lock().expect("complexity lock");
	if state.hooks_passed.load(Ordering::Acquire) &&
		let Some((hash, query)) = register
	{
		ctx.apq.set(hash, query);
	}

	let executed = state.executed.load(Ordering::Acquire);
	let duration = start.elapsed();
	record_metrics(&query, params.operation_name.as_ref(), duration, &response, *complexity);

	if !executed {
		// The request never ran: validation, a limit, or a variable failed. The engine's own
		// errors have no code, and those are validation errors.
		let errors = std::mem::take(&mut response.errors)
			.into_iter()
			.map(|e| with_default_code(e, "GRAPHQL_VALIDATION_FAILED"))
			.collect();
		return Outcome::failed(errors, None);
	}

	// ── Shape the result like graphql-js ────────────────────────────────────────────────────
	let mut data = response.data;
	let mut errors: Vec<ServerError> =
		std::mem::take(&mut *state.field_errors.lock().expect("lock"));
	let dropped = std::mem::take(&mut response.errors);
	shape::null_holders(&mut data, &dropped);
	errors.extend(dropped);
	let mut errors: Vec<ServerError> = errors
		.into_iter()
		.map(|e| with_default_code(e, INTERNAL_SERVER_ERROR))
		.collect();

	let mut real_root_field = false;
	if let Ok((_, op)) = select_operation(&state.doc, params.operation_name.as_ref()) {
		let (keys, real) = shape::root_keys(&state.doc, &op.node.selection_set, &coerced);
		real_root_field = real;
		shape::order_root(&mut data, &keys);
		// Errors surface in the order the fields were asked for.
		errors.sort_by_key(|e| match e.path.first() {
			Some(async_graphql::PathSegment::Field(f)) =>
				keys.iter().position(|k| k.as_str() == f).unwrap_or(usize::MAX),
			_ => usize::MAX,
		});
	}

	// The cache-control plugin: a resolved non-meta root field gives the default max-age of 5
	// seconds, but only to a single request that produced no errors.
	if errors.is_empty() && !batched && real_root_field && *method != Method::HEAD {
		headers.push(("cache-control", "max-age=5, public".into()));
	}
	Outcome { errors, data: Some(data), status: None }
}

/// `getOperationAST` plus the errors graphql-js `execute` reports when it cannot choose.
fn select_operation<'a>(
	doc: &'a ExecutableDocument,
	requested: Option<&Json>,
) -> Result<(Option<&'a Name>, &'a async_graphql::Positioned<OperationDefinition>), ServerError> {
	let err = |m: String| coded(m, None, INTERNAL_SERVER_ERROR);
	match requested {
		None | Some(Json::Null) => {
			let mut ops = doc.operations.iter();
			match (ops.next(), ops.next()) {
				(Some(op), None) => Ok(op),
				(None, _) => Err(err("Must provide an operation.".into())),
				_ => Err(err(
					"Must provide operation name if query contains multiple operations.".into()
				)),
			}
		},
		Some(name) => {
			let shown = match name {
				Json::String(s) => s.clone(),
				Json::Number(n) => js_number(n.as_f64().unwrap_or_default()),
				other => other.to_string(),
			};
			name.as_str()
				.and_then(|wanted| {
					doc.operations.iter().find(|(n, _)| n.map(Name::as_str) == Some(wanted))
				})
				.ok_or_else(|| err(format!("Unknown operation named \"{shown}\".")))
		},
	}
}

fn with_default_code(mut error: ServerError, code: &str) -> ServerError {
	let extensions = error.extensions.get_or_insert_with(Default::default);
	if extensions.get("code").is_none() {
		extensions.set("code", code);
	}
	error
}

/// A parse error the way a client reads one: graphql-js says `Syntax Error: <what was wrong>`
/// and points at the place. The parser's own message is a formatted excerpt of the source, so
/// only its last line, the expectation, is kept.
fn parse_error(error: &async_graphql::parser::Error) -> ServerError {
	use async_graphql::parser::Error as E;
	let pos = error.positions().next();
	match error {
		E::Syntax { message, .. } => {
			let expectation = message.lines().rev().find_map(|l| l.trim().strip_prefix("= "));
			coded(
				format!("Syntax Error: {}", expectation.unwrap_or("Unexpected token.")),
				pos,
				"GRAPHQL_PARSE_FAILED",
			)
		},
		E::MultipleOperations { .. } => coded(
			"This anonymous operation must be the only defined operation.",
			pos,
			"GRAPHQL_VALIDATION_FAILED",
		),
		E::OperationDuplicated { operation, .. } => coded(
			format!("There can be only one operation named \"{operation}\"."),
			pos,
			"GRAPHQL_VALIDATION_FAILED",
		),
		E::FragmentDuplicated { fragment, .. } => coded(
			format!("There can be only one fragment named \"{fragment}\"."),
			pos,
			"GRAPHQL_VALIDATION_FAILED",
		),
		E::RecursionLimitExceeded => coded(
			format!(
				"Syntax Error: Query nesting exceeds the maximum depth of {}.",
				guard::MAX_RECURSION_DEPTH
			),
			None,
			"GRAPHQL_PARSE_FAILED",
		),
		other => coded(format!("Syntax Error: {other}"), pos, "GRAPHQL_PARSE_FAILED"),
	}
}

fn record_metrics(
	query: &str,
	operation_name: Option<&Json>,
	duration: std::time::Duration,
	response: &async_graphql::Response,
	complexity: Option<usize>,
) {
	let preview: String = query.split_whitespace().collect::<Vec<_>>().join(" ");
	debug!(
		operation = %operation_name.and_then(Json::as_str).unwrap_or("<anonymous>"),
		duration_ms = duration.as_millis(),
		has_errors = !response.errors.is_empty(),
		query = %preview,
		"GraphQL request completed"
	);
	let query_type = classify_query(&preview);
	crate::metrics::record_graphql_query(query_type);
	crate::metrics::record_graphql_duration(query_type, duration.as_secs_f64());
	if let Some(c) = complexity {
		crate::metrics::record_query_complexity(c);
	}
	if !response.errors.is_empty() {
		crate::metrics::record_graphql_error();
	}
}

/// Classify a query string into a type for metrics labeling.
fn classify_query(query: &str) -> &'static str {
	let q = query.to_lowercase();
	if q.contains("_metadata") {
		"metadata"
	} else if q.contains("aggregates") {
		"aggregate"
	} else if q.contains("subscription") {
		"subscription"
	} else if q.contains("bynodeid") || q.contains("node(") {
		"single"
	} else if q.contains("first") ||
		q.contains("last") ||
		q.contains("after") ||
		q.contains("before") ||
		q.contains("totalcount")
	{
		"connection"
	} else {
		"single"
	}
}
