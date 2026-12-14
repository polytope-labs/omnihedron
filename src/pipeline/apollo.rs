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
	collections::{BTreeMap, HashMap},
	sync::{
		Arc, Mutex, PoisonError,
		atomic::{AtomicUsize, Ordering},
	},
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
use futures::StreamExt;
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
	resolvers::dataloader::StatementLoader,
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
/// one holds at most [`ApqCache::CAPACITY`] bytes of them, and when it is full drops the query
/// that was used longest ago, so a client can neither grow it without limit nor push out the
/// queries other clients use by registering many of its own. An evicted query is simply
/// registered again by the client's next full request.
pub struct ApqCache(Mutex<Lru>);

impl ApqCache {
	/// The bytes of hashes and queries kept: room for thousands of the queries client
	/// applications send, which are a few kilobytes at most. A query is at most the 100 kB a
	/// body can hold.
	const CAPACITY: usize = 16 * 1024 * 1024;

	fn with_capacity(capacity: usize) -> Self {
		Self(Mutex::new(Lru { capacity, ..Lru::default() }))
	}

	fn lock(&self) -> std::sync::MutexGuard<'_, Lru> {
		// Nothing in `Lru` can panic half way through an update.
		self.0.lock().unwrap_or_else(PoisonError::into_inner)
	}

	fn get(&self, hash: &str) -> Option<String> {
		self.lock().get(hash)
	}

	fn set(&self, hash: String, query: String) {
		self.lock().set(hash, query);
	}
}

impl Default for ApqCache {
	fn default() -> Self {
		Self::with_capacity(Self::CAPACITY)
	}
}

/// Queries by hash, in the order they were last used.
#[derive(Default)]
struct Lru {
	/// The query of each hash, and when it was last used.
	entries: HashMap<String, (String, u64)>,
	/// The hash used at each moment, oldest first. Moments are a counter, not a clock.
	order: BTreeMap<u64, String>,
	moment: u64,
	/// What `entries` hold: every hash and query.
	bytes: usize,
	capacity: usize,
}

impl Lru {
	fn get(&mut self, hash: &str) -> Option<String> {
		let (query, used) = self.entries.get_mut(hash)?;
		self.moment += 1;
		self.order.remove(used);
		self.order.insert(self.moment, hash.to_owned());
		*used = self.moment;
		Some(query.clone())
	}

	fn remove(&mut self, hash: &str) {
		if let Some((query, used)) = self.entries.remove(hash) {
			self.bytes -= hash.len() + query.len();
			self.order.remove(&used);
		}
	}

	fn set(&mut self, hash: String, query: String) {
		self.remove(&hash);
		let size = hash.len() + query.len();
		if size > self.capacity {
			return;
		}
		while self.bytes + size > self.capacity {
			let Some((_, oldest)) = self.order.pop_first() else { break };
			if let Some((query, _)) = self.entries.remove(&oldest) {
				self.bytes -= oldest.len() + query.len();
			}
		}
		self.moment += 1;
		self.order.insert(self.moment, hash.clone());
		self.bytes += size;
		self.entries.insert(hash, (query, self.moment));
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

	let shared = &Shared {
		deadline: tokio::time::Instant::now() + ctx.cfg.request_deadline(),
		statements: Arc::default(),
	};

	if let Json::Array(items) = payload {
		let mut requests = Vec::with_capacity(items.len());
		for item in &items {
			match parse_params(item) {
				Ok(p) => requests.push(p),
				Err(reply) => return reply,
			}
		}
		// Apollo runs the items concurrently, and so does this, a few at a time. The response
		// headers are those of whichever item finishes last, which is how `query-complexity` and
		// `cache-control` end up there.
		let headers: Mutex<Vec<(&'static str, String)>> = Mutex::default();
		let responses: Vec<String> = futures::stream::iter(requests)
			.map(|params| {
				let headers = &headers;
				async move {
					let done = process(ctx, params, true, method, shared).await;
					let mut merged = headers.lock().expect("batch headers lock");
					for (name, value) in done.headers {
						merged.retain(|(n, _)| *n != name);
						merged.push((name, value));
					}
					done.body
				}
			})
			.buffered(batch_width(ctx))
			.collect()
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
	let done = process(ctx, params, false, method, shared).await;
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

/// Most operations of a batch that run at the same time. Each holds a connection of the pool for
/// as long as it runs, and one request must not hold them all: a batch gets half the pool, and
/// never more than four, which keeps the operations a batching client sends busy enough.
fn batch_width(ctx: &Ctx<'_>) -> usize {
	const MOST: usize = 4;
	ctx.pool.map_or(MOST, |pool| (pool.status().max_size / 2).clamp(1, MOST))
}

/// What the operations of one HTTP request share. A batch is one request: what bounds a request
/// bounds all of its operations together.
struct Shared {
	/// When the request is dropped, wherever it is.
	deadline: tokio::time::Instant,
	/// The statements it has run, of which it may run [`crate::db::MAX_STATEMENTS`].
	statements: Arc<AtomicUsize>,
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
async fn process(
	ctx: &Ctx<'_>,
	params: Params,
	batched: bool,
	method: &Method,
	shared: &Shared,
) -> Processed {
	let mut complexity: Option<usize> = None;
	let mut headers: Vec<(&'static str, String)> = Vec::new();
	let outcome =
		process_inner(ctx, params, batched, method, shared, &mut complexity, &mut headers).await;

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
	shared: &Shared,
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

	let Prepared { request, state, coerced, .. } = match prepare(
		&ctx.schema,
		ctx.cfg,
		&query,
		params.operation_name.as_ref(),
		params.variables.as_ref(),
	) {
		Ok(prepared) => prepared,
		Err(errors) => return Outcome::failed(errors, None),
	};

	// ── Execute ─────────────────────────────────────────────────────────────────────────────
	let start = std::time::Instant::now();
	// Without a pool (tests with a schema that never touches the database) there is nothing to
	// hand the resolvers.
	let request = match ctx.pool {
		Some(pool) =>
			with_database(request, pool, ctx.cfg.query_explain, shared.statements.clone()),
		None => request,
	};
	// Past the deadline the operation is dropped, wherever it is: waiting for a connection or for
	// a statement. Dropping it cancels its client (see `with_client`), so what is still to run is
	// refused, even in the task of the loader. A statement already sent runs on until PostgreSQL's
	// statement timeout ends it, and its connection goes back to the pool and serves the next
	// request after it.
	let execution = tokio::time::timeout_at(shared.deadline, ctx.schema.execute(request)).await;

	*complexity = *state.complexity.lock().expect("complexity lock");
	if state.hooks_passed.load(Ordering::Acquire) &&
		let Some((hash, query)) = register
	{
		ctx.apq.set(hash, query);
	}
	let Ok(mut response) = execution else {
		crate::metrics::record_graphql_error();
		return Outcome::failed(vec![deadline_error(ctx.cfg)], Some(500));
	};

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
	let mut errors: Vec<ServerError> = state.take_field_errors();
	let dropped = std::mem::take(&mut response.errors);
	shape::null_holders(&mut data, &dropped);
	errors.extend(dropped);
	let mut errors: Vec<ServerError> = errors
		.into_iter()
		.map(|e| with_default_code(e, INTERNAL_SERVER_ERROR))
		.collect();

	let mut real_root_field = false;
	if let Ok((_, op)) = select_operation(&state.doc, params.operation_name.as_ref()) {
		let registry = ctx.schema.registry();
		errors = shape::lift_to_root(&mut data, errors, |key| {
			let field = shape::root_field(&state.doc, &op.node.selection_set.node, key)?;
			let ty = registry.types.get(&registry.query_type)?;
			let non_null = ty.field_by_name(field.node.name.node.as_str())?.ty.ends_with('!');
			Some((field.pos, non_null))
		});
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

/// An operation that has passed what every operation passes before it runs, and is ready to.
pub struct Prepared {
	pub request: GqlRequest,
	pub state: Arc<RequestState>,
	/// The variables as the engine reads them.
	pub coerced: Variables,
	/// What kind of operation it is, when the request names one the document has.
	pub operation: Option<OperationType>,
}

/// Everything an operation is checked for before it runs, whichever way it arrived: a request over
/// HTTP and an operation on a WebSocket both go through here, and a check added here is one both
/// get. The limits on the size and the nesting of the document, the root type that must exist, the
/// variables, and what [`super::ext`] applies once the engine has validated it
/// (`--query-depth-limit`, `--query-alias-limit`, `--query-complexity`, introspection in
/// production, `Int` literals).
///
/// The errors of nullable fields are held back in the returned state
/// ([`RequestState::take_field_errors`]), for whoever builds the answer to put in it.
pub fn prepare(
	schema: &Schema,
	cfg: &Config,
	query: &str,
	operation_name: Option<&Json>,
	variables: Option<&Json>,
) -> Result<Prepared, Vec<ServerError>> {
	let fail = |message: &str| vec![coded(message, None, INTERNAL_SERVER_ERROR)];

	// ── Parse, bounded ──────────────────────────────────────────────────────────────────────
	guard::check_source_nesting(query).map_err(|error| vec![error])?;
	let doc = parse_query(query).map_err(|error| vec![parse_error(&error)])?;
	// The variables as sent. What graphql-js would find at execution, such as variables that are
	// not an object, is held back until validation and the limits have passed.
	let (variables, mut execution_errors) = match variables {
		None | Some(Json::Null) | Some(Json::Array(_)) => (Map::new(), vec![]),
		Some(Json::Object(map)) => (map.clone(), vec![]),
		Some(_) => (
			Map::new(),
			fail(
				"Variables must be provided as an Object where each property is a variable value. Perhaps look to see if an unparsed JSON string was provided.",
			),
		),
	};
	guard::check_expansion(&doc, &variables)?;
	// A root type that does not exist. The TypeScript service answers this from the complexity
	// plugin with a 400, which is where the request ends up in the pipeline as well.
	let selected = select_operation(&doc, operation_name);
	if let Ok((_, op)) = &selected {
		let registry = schema.registry();
		let missing = match op.node.ty {
			OperationType::Query => false,
			OperationType::Mutation => registry.mutation_type.is_none(),
			OperationType::Subscription => registry.subscription_type.is_none(),
		};
		if missing {
			return Err(fail(&format!("Schema is not configured for {}s.", op.node.ty)));
		}
	}

	// ── What graphql-js would find at execution, held back until validation and the limits ─
	let mut coerced = Variables::default();
	let mut engine_operation: Option<String> = None;
	let mut operation = None;
	match &selected {
		Err(error) =>
			if execution_errors.is_empty() {
				execution_errors.push(error.clone());
			},
		Ok((name, op)) => {
			engine_operation = name.map(|n| n.to_string());
			operation = Some(op.node.ty);
			match coerce_variable_values(
				schema.registry(),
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
		operation_name: operation_name
			.filter(|n| truthy(n))
			.map(|n| n.as_str().map(str::to_owned).unwrap_or_else(|| n.to_string())),
		variables,
		limits: Limits {
			complexity: cfg.query_complexity,
			depth: cfg.query_depth_limit,
			aliases: cfg.query_alias_limit,
		},
		introspection: !cfg.production,
		execution_errors,
		doc: doc.clone(),
		complexity: Mutex::default(),
		executed: Default::default(),
		hooks_passed: Default::default(),
		field_errors: Mutex::default(),
		unlisted_errors: Default::default(),
		variable_sizes: Default::default(),
		resolved_values: Default::default(),
	});

	if cfg.query_explain && operation_name.and_then(Json::as_str) != Some("IntrospectionQuery") {
		// Escaped: the text is the client's, and may hold a line break.
		tracing::info!("GraphQL query: {query:?}");
	}
	let mut request = GqlRequest::new(query).variables(coerced.clone());
	request.set_parsed_query(doc);
	if let Some(name) = engine_operation {
		request.operation_name = Some(name);
	}
	let request = request.data(cfg.name.clone()).data(state.clone());
	Ok(Prepared { request, state, coerced, operation })
}

/// What an operation reads the database through: one connection for all of it, which the first
/// statement takes from the pool, and a bound on the statements counted on `statements`, which
/// the operations of a batch share. The loader of the statements that every parent row asks runs
/// them on the same connection.
pub fn with_database(
	request: GqlRequest,
	pool: &deadpool_postgres::Pool,
	explain: bool,
	statements: Arc<AtomicUsize>,
) -> GqlRequest {
	let client = crate::db::RequestClient::with_explain(pool, explain).counting_on(statements);
	with_client(request, Arc::new(client))
}

/// [`with_database`] over a client that the caller has made.
///
/// The request owns a guard that cancels the client when it is dropped, so that whatever ends the
/// request (its deadline, a client that hung up) ends its statements too: the loader runs them in a
/// task of its own, which holds the client and would go on with the rest of its batch.
pub(crate) fn with_client(
	request: GqlRequest,
	client: Arc<crate::db::RequestClient>,
) -> GqlRequest {
	request
		.data(StatementLoader::dataloader(client.clone()))
		.data(CancelWithRequest(client.cancel_on_drop()))
		.data(client)
}

/// The guard of a request's client, in the data of the request. The data of a request holds one
/// value of each type, so a guard under its own name cannot be replaced by another
/// `.data(DropGuard)`, which would drop this one and cancel the request.
struct CancelWithRequest(#[allow(dead_code)] tokio_util::sync::DropGuard);

/// What a request that was dropped at its deadline is told.
pub fn deadline_error(cfg: &Config) -> ServerError {
	coded(
		format!(
			"The request did not finish within {} ms, {} times --query-timeout, and was cancelled.",
			cfg.request_deadline().as_millis(),
			crate::config::REQUEST_DEADLINE_FACTOR
		),
		None,
		INTERNAL_SERVER_ERROR,
	)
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
		query = ?preview,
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

#[cfg(test)]
mod tests {
	use async_graphql::dynamic::{
		Field, FieldFuture, FieldValue, InputValue, Object, Schema, TypeRef,
	};
	use serde_json::json;

	use super::*;
	use crate::{
		config::Cli, pipeline::ext::PipelineExtension, validation::guard::MAX_RECURSION_DEPTH,
	};

	fn value_field(name: &str, ty: TypeRef, result: Result<i32, &'static str>) -> Field {
		Field::new(name, ty, move |_| {
			FieldFuture::new(async move {
				match result {
					Ok(n) => Ok(Some(FieldValue::value(n))),
					Err(message) => Err(async_graphql::Error::new(message)),
				}
			})
		})
	}

	/// `Query { ok slow hang db boom boomNn obj list(first: Int) eq(first: Int) rows(n: Int) }`,
	/// where `boom*` fail, `slow` finishes after everything else, `hang` never finishes, `db` runs
	/// a statement, `obj { x bad badNn }` fails below the root, and `rows` is a list of `n` of
	/// `Row { tagged(filter: [Int]) bad }`, of which `bad` fails.
	fn schema() -> Schema {
		let int = || TypeRef::named(TypeRef::INT);
		let tagged = Field::new("tagged", int(), |ctx| {
			FieldFuture::new(async move {
				let items = ctx.args.try_get("filter")?.list()?.len();
				// As a field that waits for its statement does, its arguments in hand.
				tokio::task::yield_now().await;
				Ok(Some(FieldValue::value(items as i32)))
			})
		})
		.argument(InputValue::new("filter", TypeRef::named_list(TypeRef::INT)));
		let row = Object::new("Row")
			.field(tagged)
			.field(value_field("bad", int(), Err("bad row")));
		let rows = Field::new("rows", TypeRef::named_list("Row"), |ctx| {
			FieldFuture::new(async move {
				let n = ctx.args.try_get("n")?.i64()?;
				let rows = (0..n).map(|_| FieldValue::NULL.with_type("Row"));
				Ok(Some(FieldValue::list(rows)))
			})
		})
		.argument(InputValue::new("n", int()));
		let obj = Object::new("Obj")
			.field(value_field("x", int(), Ok(1)))
			.field(value_field("bad", int(), Err("bad field")))
			.field(value_field("badNn", TypeRef::named_nn(TypeRef::INT), Err("bad non-null")))
			.field(Field::new("badAhead", int(), |_| {
				FieldFuture::new(async {
					Err::<Option<FieldValue>, _>(shape::lookahead(async_graphql::Error::new(
						"ahead",
					)))
				})
			}));
		let slow = Field::new("slow", int(), |_| {
			FieldFuture::new(async {
				tokio::time::sleep(std::time::Duration::from_millis(50)).await;
				Ok(Some(FieldValue::value(2)))
			})
		});
		// Never finishes, as a statement that waits for a lock does.
		let hang = Field::new("hang", int(), |_| {
			FieldFuture::new(async {
				std::future::pending::<()>().await;
				Ok(None::<FieldValue>)
			})
		});
		// Runs a statement: the first one takes the request's connection from the pool.
		let db = Field::new("db", int(), |ctx| {
			FieldFuture::new(async move {
				let client = ctx.data::<Arc<crate::db::RequestClient>>()?;
				client
					.query("SELECT 1", &[])
					.await
					.map_err(|e| async_graphql::Error::new(format!("statement failed: {e}")))?;
				Ok(Some(FieldValue::value(1)))
			})
		});
		let eq = Field::new("eq", int(), |ctx| {
			FieldFuture::new(async move {
				let first = ctx.args.get("first").map(|v| v.i64()).transpose()?;
				Ok(first.map(FieldValue::value))
			})
		})
		.argument(InputValue::new("first", int()));
		let query = Object::new("Query")
			.field(value_field("ok", int(), Ok(1)))
			.field(slow)
			.field(hang)
			.field(db)
			.field(value_field("boom", int(), Err("boom")))
			.field(value_field("boomNn", TypeRef::named_nn(TypeRef::INT), Err("boom non-null")))
			.field(Field::new("obj", TypeRef::named("Obj"), |_| {
				FieldFuture::new(async { Ok(Some(FieldValue::NULL.with_type("Obj"))) })
			}))
			.field(eq)
			.field(rows);
		Schema::build("Query", None, None)
			.register(obj)
			.register(row)
			.register(query)
			.extension(PipelineExtension)
			.limit_recursive_depth(MAX_RECURSION_DEPTH)
			.finish()
			.expect("test schema")
	}

	fn config(flags: &[&str]) -> Config {
		let args = ["omnihedron", "--name", "t"].into_iter().chain(flags.iter().copied());
		match Cli::try_parse_from(args).expect("flags") {
			Cli::Serve(cfg) => *cfg,
			other => panic!("expected serve, got {other:?}"),
		}
	}

	struct Run {
		status: u16,
		headers: Vec<(&'static str, String)>,
		body: Json,
		text: String,
	}

	impl Run {
		fn header(&self, name: &str) -> Option<&str> {
			self.headers.iter().rev().find(|(n, _)| *n == name).map(|(_, v)| v.as_str())
		}
	}

	async fn run_with(flags: &[&str], method: Method, payload: Json) -> Run {
		run_config(config(flags), method, payload).await
	}

	async fn run_config(cfg: Config, method: Method, payload: Json) -> Run {
		let apq = ApqCache::default();
		let ctx = Ctx { schema: schema(), cfg: &cfg, pool: None, apq: &apq };
		let reply = run_http_query(&ctx, &method, payload).await;
		Run {
			status: reply.status,
			headers: reply.headers,
			body: serde_json::from_str(&reply.body).unwrap_or(Json::Null),
			text: reply.body,
		}
	}

	async fn run(query: &str) -> Run {
		run_with(&[], Method::POST, json!({ "query": query })).await
	}

	fn code(run: &Run) -> &str {
		run.body["errors"][0]["extensions"]["code"].as_str().unwrap_or_default()
	}

	#[tokio::test]
	async fn root_fields_come_back_in_query_order() {
		let r = run("{ slow ok }").await;
		assert_eq!(r.text, "{\"data\":{\"slow\":2,\"ok\":1}}\n");
		let r = run("{ a: ok ... { z: slow } b: ok } ").await;
		assert_eq!(r.text, "{\"data\":{\"a\":1,\"z\":2,\"b\":1}}\n");
	}

	#[tokio::test]
	async fn a_failing_nullable_field_is_null_with_a_path() {
		let r = run("{ boom ok }").await;
		assert_eq!(r.status, 200);
		assert_eq!(r.body["data"], json!({ "boom": null, "ok": 1 }));
		let error = &r.body["errors"][0];
		assert_eq!(error["message"], "boom");
		assert_eq!(error["path"], json!(["boom"]));
		assert_eq!(error["locations"], json!([{ "line": 1, "column": 3 }]));
		assert_eq!(error["extensions"]["code"], "INTERNAL_SERVER_ERROR");
		// A response with errors is not cacheable.
		assert_eq!(r.header("cache-control"), None);
		// `errors` precedes `data`, as in Apollo's response.
		assert!(r.text.starts_with("{\"errors\":"), "{}", r.text);
	}

	/// A field that fails under every row of a list fails once for each: the response lists the
	/// first thousand, and says how many more there were.
	#[tokio::test]
	async fn a_response_lists_a_bounded_number_of_field_errors() {
		use crate::pipeline::ext::MAX_FIELD_ERRORS;
		let r = run(&format!("{{ rows(n: {MAX_FIELD_ERRORS}) {{ bad }} }}")).await;
		let errors = r.body["errors"].as_array().unwrap();
		assert_eq!(errors.len(), MAX_FIELD_ERRORS);
		assert!(errors.iter().all(|e| e["message"] == "bad row"));

		let r = run(&format!("{{ rows(n: {}) {{ bad }} ok }}", MAX_FIELD_ERRORS + 2000)).await;
		assert_eq!(r.status, 200);
		assert_eq!(r.body["data"]["ok"], 1);
		assert_eq!(r.body["data"]["rows"].as_array().unwrap().len(), MAX_FIELD_ERRORS + 2000);
		let errors = r.body["errors"].as_array().unwrap();
		assert_eq!(errors.len(), MAX_FIELD_ERRORS + 1);
		assert_eq!(errors[0]["path"], json!(["rows", 0, "bad"]));
		assert_eq!(
			errors[MAX_FIELD_ERRORS]["message"],
			"2000 more errors are not listed: a response lists the first 1000."
		);
	}

	/// The engine copies the arguments of a field for every row it resolves the field under, and
	/// resolves the rows of a list together. What they hold together is bounded: past the bound
	/// a field fails at once, and the ones before it answer.
	#[tokio::test]
	async fn the_arguments_of_a_field_count_once_for_every_row() {
		use crate::validation::guard::MAX_RESOLVED_VALUES;
		let query = "query($f: [Int]) { rows(n: 100) { tagged(filter: $f) } }";
		let send = |items: usize| {
			let payload = json!({ "query": query, "variables": { "f": vec![1; items] } });
			run_with(&[], Method::POST, payload)
		};
		// A list of 3,999 items is 4,000 values, a hundred times over; `n` is one more.
		let r = send(3_999).await;
		assert_eq!(r.body["errors"], Json::Null, "{}", r.text);
		assert_eq!(r.body["data"]["rows"][99]["tagged"], 3_999);

		// 10,000 values a hundred times over is twice the bound: the first rows answer.
		let r = send(9_999).await;
		let rows = r.body["data"]["rows"].as_array().unwrap();
		let answered = rows.iter().filter(|row| row["tagged"] == 9_999).count();
		assert_eq!(answered, MAX_RESOLVED_VALUES / 10_000 - 1, "{answered} rows answered");
		let errors = r.body["errors"].as_array().unwrap();
		assert_eq!(errors.len(), 100 - answered);
		assert_eq!(
			errors[0]["message"],
			"The arguments of the request hold more than 500000 values, those of a field counted once for every row it is read under."
		);
		assert_eq!(errors[0]["path"], json!(["rows", answered, "tagged"]));
		assert_eq!(errors[0]["locations"], json!([{ "line": 1, "column": 35 }]));
	}

	#[tokio::test]
	async fn a_failing_non_null_field_nulls_its_holder() {
		let r = run("{ boomNn ok }").await;
		assert_eq!((r.status, &r.body["data"]), (200, &Json::Null));
		assert_eq!(r.body["errors"][0]["path"], json!(["boomNn"]));
		let r = run("{ obj { x badNn } ok }").await;
		assert_eq!(r.body["data"], json!({ "obj": null, "ok": 1 }));
		let r = run("{ obj { x bad } }").await;
		assert_eq!(r.body["data"], json!({ "obj": { "x": 1, "bad": null } }));
		assert_eq!(r.body["errors"][0]["path"], json!(["obj", "bad"]));
	}

	#[tokio::test]
	async fn an_error_a_look_ahead_would_find_fails_the_root_field() {
		let r = run("{ obj { x badAhead } ok }").await;
		assert_eq!(r.body["data"], json!({ "obj": null, "ok": 1 }));
		let errors = r.body["errors"].as_array().unwrap();
		assert_eq!(errors.len(), 1);
		assert_eq!(errors[0]["path"], json!(["obj"]));
		assert_eq!(errors[0]["locations"], json!([{ "line": 1, "column": 3 }]));
		assert_eq!(errors[0]["extensions"], json!({ "code": "INTERNAL_SERVER_ERROR" }));
	}

	#[tokio::test]
	async fn errors_follow_the_order_of_the_query() {
		let r = run("{ b: boom ok a: boom }").await;
		let paths: Vec<_> = r.body["errors"]
			.as_array()
			.unwrap()
			.iter()
			.map(|e| e["path"][0].clone())
			.collect();
		assert_eq!(paths, [json!("b"), json!("a")]);
	}

	#[tokio::test]
	async fn request_errors_are_400_without_data() {
		for (query, expected) in [
			("{ ok ", "GRAPHQL_PARSE_FAILED"),
			("{ nope }", "GRAPHQL_VALIDATION_FAILED"),
			("{ ok(nope: 1) }", "GRAPHQL_VALIDATION_FAILED"),
			("query A { ok } query B { ok }", INTERNAL_SERVER_ERROR),
			("query($f: Int) { ok }", "GRAPHQL_VALIDATION_FAILED"),
			("mutation { ok }", INTERNAL_SERVER_ERROR),
			("{ ...A } fragment A on Query { ...A }", "GRAPHQL_VALIDATION_FAILED"),
		] {
			let r = run(query).await;
			assert_eq!(r.status, 400, "{query}: {}", r.text);
			assert!(r.body.get("data").is_none(), "{query}: {}", r.text);
			assert_eq!(code(&r), expected, "{query}");
			assert!(r.body["errors"][0].get("locations").is_none(), "{query}");
		}
	}

	/// The guards run before the engine, so each of these is an error and costs nothing.
	#[tokio::test]
	async fn hostile_documents_are_refused_before_the_engine() {
		// A string with no closing `"""` is `""`, and the brackets after it nest.
		let deep = format!("{{ eq(first: [\"\"\"x\" {}", "[".repeat(5000));
		let r = run(&deep).await;
		assert_eq!((r.status, code(&r)), (400, "GRAPHQL_PARSE_FAILED"));
		// Fragments that spread each other and end in one that does not exist.
		let mut doubling = String::from("{ ...F0 }");
		for i in 0..60 {
			doubling += &format!(" fragment F{i} on Query {{ ...F{} ...F{} }}", i + 1, i + 1);
		}
		doubling += " fragment F60 on Query { ...Nope }";
		let r = run(&doubling).await;
		assert_eq!((r.status, code(&r)), (400, "GRAPHQL_VALIDATION_FAILED"));
		assert!(r.body["errors"][0]["message"].as_str().unwrap().contains("selections"));
		// One variable, referred to at many places, is as large as all of them together.
		let q = format!(
			"query($f: [Int]) {{ {} }}",
			(0..3).map(|i| format!("a{i}: eq(first: $f)")).collect::<Vec<_>>().join(" ")
		);
		let big = vec![1; 40_000];
		let r = run_with(&[], Method::POST, json!({ "query": q, "variables": { "f": big } })).await;
		assert_eq!((r.status, code(&r)), (400, "GRAPHQL_VALIDATION_FAILED"));
		assert!(r.body["errors"][0]["message"].as_str().unwrap().contains("100000 values"));
	}

	#[tokio::test]
	async fn variables_are_coerced_before_the_engine_sees_them() {
		let q = "query($f: Int) { eq(first: $f) }";
		let r = run_with(&[], Method::POST, json!({ "query": q, "variables": { "f": 7 } })).await;
		assert_eq!(r.body["data"], json!({ "eq": 7 }));
		// `2.0` is a whole number, so it is an Int.
		let body = br#"{"query":"query($f: Int) { eq(first: $f) }","variables":{"f":2.0}}"#;
		let r = run_with(&[], Method::POST, serde_json::from_slice(body).unwrap()).await;
		assert_eq!(r.body["data"], json!({ "eq": 2 }));
		for bad in [json!(99999999999_i64), json!("1"), json!(1.5), json!(true)] {
			let r =
				run_with(&[], Method::POST, json!({ "query": q, "variables": { "f": bad } })).await;
			assert_eq!((r.status, code(&r)), (400, "BAD_USER_INPUT"), "{bad}");
			assert!(r.body.get("data").is_none());
		}
	}

	/// As graphql-js: fifty errors, then one that says there were more.
	#[tokio::test]
	async fn a_request_with_many_variable_errors_gets_fifty_and_a_last_one() {
		let q = "query($f: [Int]) { eq(first: $f) }";
		let body = json!({ "query": q, "variables": { "f": vec!["x"; 5000] } });
		let r = run_with(&[], Method::POST, body).await;
		assert_eq!(r.status, 400);
		let errors = r.body["errors"].as_array().unwrap();
		assert_eq!(errors.len(), 51);
		assert_eq!(errors[0]["extensions"]["code"], "BAD_USER_INPUT");
		assert_eq!(
			errors[50]["message"],
			"Too many errors processing variables, error limit reached. Execution aborted."
		);
		assert_eq!(errors[50]["extensions"]["code"], INTERNAL_SERVER_ERROR);
		assert!(r.text.len() < 20_000, "{} bytes", r.text.len());
	}

	#[tokio::test]
	async fn skip_and_include_see_variable_defaults() {
		let q = "query($w: Boolean = true) { ok @include(if: $w) slow @skip(if: $w) }";
		assert_eq!(run(q).await.body["data"], json!({ "ok": 1 }));
		let r =
			run_with(&[], Method::POST, json!({ "query": q, "variables": { "w": false } })).await;
		assert_eq!(r.body["data"], json!({ "slow": 2 }));
		// Everything skipped selects nothing.
		let r = run("{ ok @skip(if: true) }").await;
		assert_eq!(r.text, "{\"data\":{}}\n");
	}

	#[tokio::test]
	async fn an_unset_variable_is_not_filled_in() {
		let q = "query($f: Int) { eq(first: $f) }";
		let r = run(q).await;
		assert_eq!(r.body["data"], json!({ "eq": null }));
	}

	#[tokio::test]
	async fn variables_may_be_a_json_string() {
		let q = "query($f: Int) { eq(first: $f) }";
		let r = run_with(&[], Method::POST, json!({ "query": q, "variables": "{\"f\":3}" })).await;
		assert_eq!(r.body["data"], json!({ "eq": 3 }));
		let r = run_with(&[], Method::POST, json!({ "query": q, "variables": "{f" })).await;
		assert_eq!((r.status, r.text.as_str()), (400, "Variables are invalid JSON."));
	}

	#[tokio::test]
	async fn introspection_is_off_in_production() {
		let mut cfg = config(&[]);
		cfg.production = true;
		let q = json!({ "query": "{ __schema { queryType { name } } }" });
		let r = run_config(cfg.clone(), Method::POST, q.clone()).await;
		assert_eq!((r.status, code(&r)), (400, "GRAPHQL_VALIDATION_FAILED"));
		assert!(
			r.body["errors"][0]["message"]
				.as_str()
				.unwrap()
				.starts_with("GraphQL introspection is not allowed")
		);
		let r = run_config(cfg, Method::POST, json!({ "query": "{ __typename }" })).await;
		assert_eq!(r.status, 200);
		assert_eq!(run_with(&[], Method::POST, q).await.status, 200);
	}

	#[tokio::test]
	async fn int_literals_are_32_bit() {
		let r = run("{ eq(first: 99999999999) }").await;
		assert_eq!((r.status, code(&r)), (400, "GRAPHQL_VALIDATION_FAILED"));
		assert_eq!(
			r.body["errors"][0]["message"],
			"Int cannot represent non 32-bit signed integer value: 99999999999"
		);
		assert_eq!(run("{ eq(first: 2147483647) }").await.status, 200);
	}

	#[tokio::test]
	async fn cache_control_only_on_successful_single_queries() {
		assert_eq!(run("{ ok }").await.header("cache-control"), Some("max-age=5, public"));
		assert_eq!(run("{ __typename }").await.header("cache-control"), None);
		assert_eq!(run("{ nope }").await.header("cache-control"), None);
		let batch = run_with(&[], Method::POST, json!([{ "query": "{ ok }" }])).await;
		assert_eq!(batch.header("cache-control"), None);
		let get = run_with(&[], Method::GET, json!({ "query": "{ ok }" })).await;
		assert_eq!(get.header("cache-control"), Some("max-age=5, public"));
	}

	#[tokio::test]
	async fn the_complexity_header_is_always_sent() {
		assert_eq!(run("{ ok slow }").await.header("query-complexity"), Some("2"));
		assert_eq!(run("{ __typename }").await.header("query-complexity"), Some("0"));
		assert_eq!(run("{ nope }").await.header("query-complexity"), Some("undefined"));
		let r =
			run_with(&["--query-complexity", "5"], Method::POST, json!({"query": "{ ok }"})).await;
		assert_eq!(r.header("max-query-complexity"), Some("5"));
	}

	#[tokio::test]
	async fn limits_reject_with_400_and_apply_in_unsafe_mode() {
		let post = |q: &str| json!({ "query": q });
		for flags in
			[&["--query-complexity", "1"][..], &["--query-complexity", "1", "--unsafe-mode"]]
		{
			let r = run_with(flags, Method::POST, post("{ ok slow }")).await;
			assert_eq!((r.status, code(&r)), (400, INTERNAL_SERVER_ERROR), "{flags:?}");
			assert_eq!(
				r.body["errors"][0]["message"],
				"Sorry, too complicated query! Current 2 is over 1 that is the max allowed complexity."
			);
			assert_eq!(r.header("query-complexity"), Some("2"));
			assert_eq!(run_with(flags, Method::POST, post("{ ok }")).await.status, 200);
		}
		let r = run_with(&["--query-depth-limit", "0"], Method::POST, post("{ obj { x } }")).await;
		assert_eq!(
			(r.status, r.body["errors"][0]["message"].as_str()),
			(400, Some("Query is too deep. Maximum depth allowed is 0."))
		);
		let r =
			run_with(&["--query-alias-limit", "1"], Method::POST, post("{ a: ok b: ok }")).await;
		assert_eq!(
			(r.status, r.body["errors"][0]["message"].as_str()),
			(400, Some("Alias limit exceeded"))
		);
	}

	#[tokio::test]
	async fn validation_errors_win_over_limits() {
		let r = run_with(
			&["--query-depth-limit", "0"],
			Method::POST,
			json!({"query": "{ obj { nope } }"}),
		)
		.await;
		assert_eq!(code(&r), "GRAPHQL_VALIDATION_FAILED");
	}

	#[tokio::test]
	async fn batches_run_every_item_and_always_answer_200() {
		let batch =
			json!([{ "query": "{ ok }" }, { "query": "{ nope }" }, { "query": "{ ok" }, {}]);
		let r = run_with(&[], Method::POST, batch).await;
		assert_eq!(r.status, 200);
		let items = r.body.as_array().unwrap();
		assert_eq!(items[0], json!({ "data": { "ok": 1 } }));
		assert_eq!(items[1]["errors"][0]["extensions"]["code"], "GRAPHQL_VALIDATION_FAILED");
		assert_eq!(items[2]["errors"][0]["extensions"]["code"], "GRAPHQL_PARSE_FAILED");
		assert!(
			items[3]["errors"][0]["message"]
				.as_str()
				.unwrap()
				.starts_with("GraphQL operations must contain")
		);
		// A null item takes the whole request down.
		let r = run_with(&[], Method::POST, json!([{ "query": "{ ok }" }, null])).await;
		assert_eq!(r.status, 500);
	}

	#[tokio::test]
	async fn http_level_errors_are_plain_text() {
		let r = run_with(&[], Method::POST, json!({})).await;
		assert_eq!(
			(r.status, r.text.as_str()),
			(400, "POST body missing, invalid Content-Type, or JSON object has no keys.")
		);
		let r = run_with(&[], Method::POST, json!([])).await;
		assert_eq!(r.status, 400);
		let r = run_with(&[], Method::GET, json!({})).await;
		assert_eq!((r.status, r.text.as_str()), (400, "GET query missing."));
		let r = run_with(&[], Method::PUT, json!({ "query": "{ ok }" })).await;
		assert_eq!((r.status, r.header("allow")), (405, Some("GET, POST")));
		let r = run_with(&[], Method::POST, json!({ "query": 5 })).await;
		assert_eq!((r.status, r.text.as_str()), (400, "GraphQL queries must be strings."));
		let r = run_with(&[], Method::POST, json!({ "query": "{ ok }", "extensions": "{x" })).await;
		assert_eq!((r.status, r.text.as_str()), (400, "Extensions are invalid JSON."));
	}

	#[tokio::test]
	async fn persisted_queries_register_on_first_use() {
		use sha2::{Digest, Sha256};
		let query = "{ ok } # persisted";
		let hash = hex::encode(Sha256::digest(query.as_bytes()));
		let ext = json!({ "persistedQuery": { "version": 1, "sha256Hash": hash } });
		let cfg = config(&[]);
		let apq = ApqCache::default();
		let ctx = Ctx { schema: schema(), cfg: &cfg, pool: None, apq: &apq };
		let send = |body: Json| {
			let ctx = &ctx;
			async move {
				let r = run_http_query(ctx, &Method::POST, body).await;
				(r.status, r.headers, serde_json::from_str::<Json>(&r.body).unwrap())
			}
		};
		let (status, headers, body) = send(json!({ "extensions": ext })).await;
		assert_eq!(status, 200);
		assert_eq!(body["errors"][0]["message"], "PersistedQueryNotFound");
		assert_eq!(body["errors"][0]["extensions"]["code"], "PERSISTED_QUERY_NOT_FOUND");
		assert!(headers.contains(&("cache-control", "private, no-cache, must-revalidate".into())));
		let (status, _, body) = send(json!({ "query": query, "extensions": ext })).await;
		assert_eq!((status, &body["data"]), (200, &json!({ "ok": 1 })));
		let (status, _, body) = send(json!({ "extensions": ext })).await;
		assert_eq!((status, &body["data"]), (200, &json!({ "ok": 1 })));
		let wrong = json!({ "persistedQuery": { "version": 1, "sha256Hash": "0".repeat(64) } });
		let (status, _, body) = send(json!({ "query": query, "extensions": wrong })).await;
		assert_eq!(
			(status, body["errors"][0]["message"].as_str()),
			(400, Some("provided sha does not match query"))
		);
		let (status, _, body) =
			send(json!({ "extensions": { "persistedQuery": { "version": 2 } } })).await;
		assert_eq!(
			(status, body["errors"][0]["message"].as_str()),
			(400, Some("Unsupported persisted query version"))
		);
	}

	#[tokio::test]
	async fn operation_selection_follows_graphql_js() {
		let q = "query A { ok } query B { slow }";
		let r = run_with(&[], Method::POST, json!({ "query": q, "operationName": "B" })).await;
		assert_eq!(r.body["data"], json!({ "slow": 2 }));
		let r = run_with(&[], Method::POST, json!({ "query": q, "operationName": "C" })).await;
		assert_eq!(
			(r.status, r.body["errors"][0]["message"].as_str()),
			(400, Some("Unknown operation named \"C\"."))
		);
		let r = run_with(&[], Method::POST, json!({ "query": q })).await;
		assert_eq!(
			r.body["errors"][0]["message"],
			"Must provide operation name if query contains multiple operations."
		);
		// Only the selected operation is measured by the complexity limit.
		let r = run_with(
			&["--query-complexity", "1"],
			Method::POST,
			json!({ "query": q, "operationName": "A" }),
		)
		.await;
		assert_eq!(r.status, 200);
	}

	// ── Bounds on one request ────────────────────────────────────────────────────────────────

	async fn run_with_pool(pool: &deadpool_postgres::Pool, body: Json) -> Run {
		let (cfg, apq) = (config(&[]), ApqCache::default());
		let ctx = Ctx { schema: schema(), cfg: &cfg, pool: Some(pool), apq: &apq };
		let reply = run_http_query(&ctx, &Method::POST, body).await;
		Run {
			status: reply.status,
			headers: reply.headers,
			body: serde_json::from_str(&reply.body).unwrap_or(Json::Null),
			text: reply.body,
		}
	}

	/// A request takes its connection when it first needs one: what is refused before it runs, and
	/// what asks nothing of the database, is answered with the database down.
	#[tokio::test]
	async fn a_connection_is_taken_by_the_first_statement() {
		let pool = crate::db::unreachable_pool(10);
		let post = |q: &str| json!({ "query": q });
		let r = run_with_pool(&pool, post("{ __typename ok }")).await;
		assert_eq!((r.status, &r.body["data"]), (200, &json!({ "__typename": "Query", "ok": 1 })));
		let r = run_with_pool(&pool, post("{ nope }")).await;
		assert_eq!((r.status, code(&r)), (400, "GRAPHQL_VALIDATION_FAILED"));
		let r = run_with_pool(&pool, post("{ ok")).await;
		assert_eq!((r.status, code(&r)), (400, "GRAPHQL_PARSE_FAILED"));
		let r = run_with_pool(&pool, post("{ __schema { queryType { name } } }")).await;
		assert_eq!(r.status, 200);
		// A statement needs it, and the failure is the statement's.
		let r = run_with_pool(&pool, post("{ ok db }")).await;
		assert_eq!((r.status, &r.body["data"]), (200, &json!({ "ok": 1, "db": null })));
		assert!(r.body["errors"][0]["message"].as_str().unwrap().starts_with("statement failed"));
		assert_eq!(r.body["errors"][0]["path"], json!(["db"]));
	}

	/// The deadline is three times `--query-timeout`: 60 ms for a timeout of 20 ms.
	#[tokio::test(start_paused = true)]
	async fn a_request_that_does_not_finish_in_time_is_cancelled() {
		let flags = ["--query-timeout", "20"];
		let post = |q: &str| json!({ "query": q });
		// `slow` takes 50 ms.
		let r = run_with(&flags, Method::POST, post("{ slow }")).await;
		assert_eq!((r.status, &r.body["data"]), (200, &json!({ "slow": 2 })));
		let r = run_with(&flags, Method::POST, post("{ ok hang }")).await;
		assert_eq!((r.status, code(&r)), (500, INTERNAL_SERVER_ERROR));
		assert_eq!(
			r.body["errors"][0]["message"],
			"The request did not finish within 60 ms, 3 times --query-timeout, and was cancelled."
		);
		assert!(r.body.get("data").is_none(), "{}", r.text);
		// The deadline is on the request, however it is spent.
		let flags = ["--query-timeout", "40"];
		let r = run_with(&flags, Method::POST, post("{ slow }")).await;
		assert_eq!(r.status, 200);
		let two = "{ a: slow b: hang }";
		assert_eq!(run_with(&flags, Method::POST, post(two)).await.status, 500);
	}

	/// A request that asks for many fields runs many statements, and the timeout of a statement
	/// does not bound their sum: the deadline of the request does. Past it the statements stop,
	/// the statement that is running ends on the server, and the connection goes back to the pool
	/// idle. (The statements of a nested connection are one for the whole page of its parents, so
	/// it takes fields, not rows, to run so many.)
	#[tokio::test]
	async fn the_statements_of_a_request_stop_at_its_deadline() {
		use std::time::{Duration, Instant};
		let Some(pool) = crate::db::pool::database_pool(1).await else { return };
		let pool = Arc::new(pool);
		let flags = ["--unsafe", "--query-limit", "1000", "--query-timeout", "50"];
		let Some((schema, cfg)) =
			crate::schema::testing::database_schema(&pool, "omniplex", &flags).await
		else {
			return;
		};
		let apq = ApqCache::default();
		let ctx = Ctx { schema, cfg: &cfg, pool: Some(&pool), apq: &apq };
		// 400 aliases of a page of the 320 orders, one statement each, which take seconds: under a
		// deadline of 150 ms, and well within the 10,000 statements a request may run. One alias
		// first, so that the connection and the statement are ready, and the deadline is not met
		// while the statement is prepared.
		let alias = |i: usize| {
			format!(
				"a{i}: iOrderV3s(first: 1000) {{ nodes {{ id user sourceChain destChain commitment }} }} "
			)
		};
		let reply =
			run_http_query(&ctx, &Method::POST, json!({ "query": format!("{{ {} }}", alias(0)) }))
				.await;
		assert_eq!(reply.status, 200, "{}", &reply.body[..reply.body.len().min(300)]);
		let aliases: String = (0..400).map(alias).collect();
		let query = format!("{{ {aliases} }}");
		let started = Instant::now();
		let reply = run_http_query(&ctx, &Method::POST, json!({ "query": query })).await;
		assert_eq!(reply.status, 500, "{}", &reply.body[..reply.body.len().min(300)]);
		assert!(reply.body.contains("did not finish within 150 ms"), "{}", reply.body);
		assert!(started.elapsed() < Duration::from_secs(1), "{:?}", started.elapsed());
		// The connection is idle again, and serves the next request.
		for _ in 0..100 {
			if pool.status().available == 1 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
		assert_eq!(pool.status().available, 1);
		let reply = run_http_query(
			&ctx,
			&Method::POST,
			json!({ "query": "{ iOrderV3s(first: 1) { totalCount } }" }),
		)
		.await;
		assert_eq!(reply.status, 200, "{}", reply.body);
	}

	/// The statements that the dataloader runs for a request, in a task of its own, stop with the
	/// request. Six root fields each ask a nested connection of a view that takes half a second to
	/// read, with a filter of its own, so they are six groups of statements for the loader to run
	/// one after another on the connection of the request. Past the deadline the request is
	/// dropped: the group that is running is abandoned and the others are refused, so the
	/// connection is idle again at once, and nothing runs after the deadline.
	#[tokio::test]
	async fn the_batched_statements_of_a_request_stop_with_it() {
		use std::{
			sync::atomic::AtomicUsize,
			time::{Duration, Instant},
		};

		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}.owners (id int PRIMARY KEY); \
			CREATE TABLE {s}.pets (id int PRIMARY KEY, owner_id int NOT NULL REFERENCES {s}.owners (id), size int NOT NULL); \
			INSERT INTO {s}.owners SELECT g FROM generate_series(1, 5) g; \
			INSERT INTO {s}.pets SELECT g, 1 + g % 5, g % 7 FROM generate_series(1, 20) g; \
			CREATE VIEW {s}.slow_pets AS SELECT id, owner_id, size FROM {s}.pets \
			  WHERE EXISTS (SELECT 1 FROM (SELECT pg_sleep(0.5)) s); \
			COMMENT ON VIEW {s}.slow_pets IS '@foreignKey (owner_id) REFERENCES owners (id)|@primaryKey id';";
		let Some(scratch) = Scratch::create("batchdeadline", ddl, 1).await else { return };
		let schema = scratch.schema(&["--query-timeout", "100"]).await;
		let fields: String = (0..6)
			.map(|i| {
				format!(
					"f{i}: owners {{ nodes {{ id slowPets(filter: {{ size: {{ greaterThan: {i} }} }}) \
					 {{ totalCount }} }} }} "
				)
			})
			.collect();
		let Prepared { request, .. } =
			prepare(&schema.0, &schema.1, &format!("{{ {fields} }}"), None, None).expect("valid");
		let statements = Arc::new(AtomicUsize::new(0));
		let request = with_database(request, &scratch.pool, false, statements.clone());
		let deadline = schema.1.request_deadline();
		assert_eq!(deadline, Duration::from_millis(300));

		let started = Instant::now();
		assert!(tokio::time::timeout(deadline, schema.0.execute(request)).await.is_err());
		assert!(
			started.elapsed() < deadline + Duration::from_millis(200),
			"{:?}",
			started.elapsed()
		);
		// What was counted by the deadline: the six statements of the owners, and a group of the
		// loader (5 owners) for each that had begun. The loader's batches run at the same time,
		// each its groups one after another, and a group is counted when it begins, so how many
		// had begun depends on how the six were split into batches (three, usually): at least one.
		let at_deadline = statements.load(Ordering::SeqCst);
		assert!(at_deadline > 6 && (at_deadline - 6) % 5 == 0, "{at_deadline} at the deadline");

		// The connection comes back as soon as the statement that was abandoned is over, not when
		// the five that were still to run would have been (2.5 s later).
		for _ in 0..30 {
			if scratch.pool.status().available == 1 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
		assert_eq!(scratch.pool.status().available, 1, "{:?}", started.elapsed());
		assert!(started.elapsed() < Duration::from_millis(1_800), "{:?}", started.elapsed());
		tokio::time::sleep(Duration::from_millis(1_200)).await;
		assert_eq!(
			statements.load(Ordering::SeqCst),
			at_deadline,
			"statements ran after the deadline"
		);
		scratch.remove().await;
	}

	/// The items of a batch share the deadline of the request: those that are not done are
	/// errors, and the others answer.
	#[tokio::test(start_paused = true)]
	async fn the_items_of_a_batch_share_one_deadline() {
		let batch =
			json!([{ "query": "{ ok }" }, { "query": "{ hang }" }, { "query": "{ slow }" }]);
		let r = run_with(&["--query-timeout", "20"], Method::POST, batch).await;
		assert_eq!(r.status, 200);
		let items = r.body.as_array().unwrap();
		assert_eq!(items[0], json!({ "data": { "ok": 1 } }));
		assert!(items[1]["errors"][0]["message"].as_str().unwrap().contains("did not finish"));
		assert_eq!(items[2], json!({ "data": { "slow": 2 } }));
	}

	/// A batch is one request: its operations run the statements of one between them.
	#[tokio::test]
	async fn the_items_of_a_batch_share_one_bound_on_statements() {
		let Some(pool) = crate::db::pool::database_pool(4).await else { return };
		// Three operations of 4,000 statements each.
		let fields: String = (0..4_000).map(|i| format!("a{i}: db ")).collect();
		let batch = json!(vec![json!({ "query": format!("{{ {fields} }}") }); 3]);
		let r = run_with_pool(&pool, batch).await;
		let items = r.body.as_array().unwrap();
		let ran = |item: &Json| {
			item["data"].as_object().unwrap().values().filter(|v| **v == json!(1)).count()
		};
		assert_eq!(items.iter().map(ran).sum::<usize>(), crate::db::MAX_STATEMENTS);
		let refused = items
			.iter()
			.flat_map(|item| item["errors"].as_array().cloned().unwrap_or_default())
			.any(|e| {
				e["message"] == "statement failed: The request ran more than 10000 statements."
			});
		assert!(refused, "{}", &r.text[..r.text.len().min(400)]);
	}

	/// How many operations of a batch ran at the same time.
	#[tokio::test]
	async fn a_batch_runs_a_few_operations_at_a_time() {
		use std::sync::atomic::AtomicUsize;
		let (running, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
		let field = {
			let (running, most) = (running.clone(), most.clone());
			Field::new("track", TypeRef::named(TypeRef::INT), move |_| {
				let (running, most) = (running.clone(), most.clone());
				FieldFuture::new(async move {
					let now = running.fetch_add(1, Ordering::SeqCst) + 1;
					most.fetch_max(now, Ordering::SeqCst);
					tokio::time::sleep(std::time::Duration::from_millis(20)).await;
					running.fetch_sub(1, Ordering::SeqCst);
					Ok(Some(FieldValue::value(1)))
				})
			})
		};
		let schema = Schema::build("Query", None, None)
			.register(Object::new("Query").field(field))
			.extension(PipelineExtension)
			.finish()
			.unwrap();
		let (cfg, apq) = (config(&[]), ApqCache::default());
		let batch = json!(vec![json!({ "query": "{ track }" }); 12]);
		let reply = run_batch(&schema, &cfg, &apq, None, batch.clone()).await;
		assert_eq!(
			serde_json::from_str::<Json>(&reply.body).unwrap().as_array().unwrap().len(),
			12
		);
		assert_eq!(most.swap(0, Ordering::SeqCst), 4);
		// Half the pool, and no more than four.
		for (pool_size, width) in [(1, 1), (3, 1), (4, 2), (7, 3), (10, 4), (50, 4)] {
			let pool = crate::db::unreachable_pool(pool_size);
			run_batch(&schema, &cfg, &apq, Some(&pool), batch.clone()).await;
			assert_eq!(most.swap(0, Ordering::SeqCst), width, "pool of {pool_size}");
		}
	}

	async fn run_batch(
		schema: &Schema,
		cfg: &Config,
		apq: &ApqCache,
		pool: Option<&deadpool_postgres::Pool>,
		body: Json,
	) -> Reply {
		let ctx = Ctx { schema: schema.clone(), cfg, pool, apq };
		run_http_query(&ctx, &Method::POST, body).await
	}

	#[test]
	fn persisted_queries_are_bounded_by_bytes_and_the_least_recently_used_goes_first() {
		// Each entry is a 4-byte hash and a 6-byte query.
		let cache = ApqCache::with_capacity(30);
		let query = |n: u32| format!("{{ q{n} }}");
		for n in 1..=3 {
			cache.set(format!("h{n:03}"), query(n));
		}
		assert_eq!(cache.get("h001"), Some(query(1)));
		// The fourth does not fit: the one used least recently, `h002`, makes room.
		cache.set("h004".into(), query(4));
		assert_eq!(cache.get("h002"), None);
		for n in [1, 3, 4] {
			assert_eq!(cache.get(&format!("h{n:03}")), Some(query(n)));
		}
		// A flood evicts by age, and never holds more than it may.
		for n in 10..1000 {
			cache.set(format!("h{n:03}"), query(n));
			assert!(cache.lock().bytes <= 30);
		}
		assert_eq!(cache.get("h001"), None);
		// The newer queries are longer, and two of them fill it.
		assert_eq!(cache.lock().entries.len(), 2);
		assert_eq!(cache.get("h999"), Some(query(999)));
		// Registering a hash again replaces it, and an entry too large for the cache is not kept.
		cache.set("h999".into(), "{ replaced }".into());
		assert_eq!(cache.get("h999"), Some("{ replaced }".into()));
		cache.set("big!".into(), "x".repeat(100));
		assert_eq!(cache.get("big!"), None);
		let held = cache.lock();
		assert_eq!(
			held.bytes,
			held.entries.iter().map(|(h, (q, _))| h.len() + q.len()).sum::<usize>()
		);
	}

	/// The default holds 16 MiB: thousands of the documents clients send, and a flood of 100 kB
	/// documents keeps the newest of them.
	#[test]
	fn the_default_persisted_query_store_holds_16_mib() {
		let cache = ApqCache::default();
		let big = "x".repeat(100 * 1024);
		for n in 0..1000 {
			cache.set(format!("{n:064}"), big.clone());
		}
		let held = cache.lock().entries.len();
		assert!((150..=165).contains(&held), "{held} entries of 100 kB");
		assert_eq!(cache.get(&format!("{:064}", 999)), Some(big));
		assert_eq!(cache.get(&format!("{:064}", 0)), None);
	}
}
