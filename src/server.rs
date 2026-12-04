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

//! HTTP server: axum router, GraphQL-over-HTTP, WebSocket subscriptions, and health checks.
//!
//! GraphQL is served on every path, as Apollo Server mounted at `/` behind Express is:
//!
//! - `POST` (single or batched) and `GET ?query=` run operations, see [`crate::pipeline`];
//! - `OPTIONS` answers CORS preflights, `GET` with `Accept: text/html` serves the playground when
//!   it is enabled, and `/.well-known/apollo/server-health` is Apollo's health check;
//! - WebSockets on `/` (and `/ws`) serve subscriptions when they are enabled.
//!
//! `/health` and `/metrics` are omnihedron's own operational endpoints and keep answering `GET`;
//! every other method on them is GraphQL like on any other path, counted, limited and logged as
//! such. Only a `GET` of those two is left out of the count of requests in flight, which a health
//! check must not wait behind.
//!
//! What a client may take from the server is bounded: a body is read within [`BODY_READ_TIMEOUT`],
//! and no more than [`Config::max_in_flight`] requests are in flight at once, after which the
//! answer is 503 at once instead of a place in a queue for a pool connection. A request is in
//! flight once its body is read: one that is still sending holds no place. The time a connection
//! may take to send a header or to read a response is in [`crate::accept`].

use std::sync::{
	Arc,
	atomic::{AtomicBool, AtomicUsize, Ordering},
};

use async_graphql::{dynamic::Schema, http::ALL_WEBSOCKET_PROTOCOLS};
use axum::{
	Router,
	extract::{FromRequestParts, MatchedPath, State, WebSocketUpgrade},
	http::{HeaderMap, HeaderValue, Method, StatusCode, header},
	middleware,
	response::{Html, IntoResponse, Json, Response},
	routing::{any, get},
};
use tokio::sync::{OnceCell, RwLock};
use tower_http::{
	compression::{
		CompressionLayer,
		predicate::{DefaultPredicate, Predicate, SizeAbove},
	},
	trace::TraceLayer,
};
use tracing::{info, trace};

use crate::{
	config::Config,
	hot_reload::{ListenerStatus, SchemaState},
	pipeline::{
		apollo::{ApqCache, Ctx, Reply, run_http_query},
		request::{BODY_LIMIT, BodyError, parse_body, parse_query_string},
	},
	websocket::{self, Sockets},
};

/// Thread-safe shared reference to the live GraphQL schema, swapped atomically on hot reload.
pub type SharedSchema = Arc<RwLock<Schema>>;

/// Shared state injected into every axum handler via [`axum::extract::State`].
#[derive(Clone)]
pub struct AppState {
	pub schema: SharedSchema,
	pub cfg: Arc<Config>,
	pub pool: Arc<deadpool_postgres::Pool>,
	/// Where the schema is read: the primary. It is `pool` itself unless requests read a replica
	/// (`DB_HOST_READ`).
	pub schema_pool: Arc<deadpool_postgres::Pool>,
	/// Prometheus metrics handle, present only when `--metrics` is enabled.
	pub metrics_handle: Option<metrics_exporter_prometheus::PrometheusHandle>,
	/// Schema state for health check depth.
	pub schema_state: Arc<SchemaState>,
	/// Whether the server is shutting down (health returns 503).
	pub shutting_down: Arc<AtomicBool>,
	/// Number of in-flight requests.
	pub in_flight: Arc<AtomicUsize>,
	/// Persisted queries registered by clients.
	pub apq: Arc<ApqCache>,
	/// What the last check of the database for `/health` found.
	pub database_check: Arc<DatabaseCheck>,
	/// The open WebSockets, and what they share.
	pub sockets: Arc<Sockets>,
}

/// How long what `/health` found in the database is kept. A load balancer asks every few seconds,
/// and anyone may ask as often as they like, and each answer used to take a pool connection and run
/// a catalog query.
const HEALTH_TTL: std::time::Duration = std::time::Duration::from_secs(1);

/// What `/health` learns from the database: whether it answered, with how many tables, and how
/// long that took. A pool with no free connection did not ask it: that is busy, not down.
#[derive(Clone, Copy)]
struct Checked {
	up: bool,
	tables: Option<usize>,
	pool_busy: bool,
	latency_ms: f64,
}

/// What asking the database for its tables came to.
enum Probe {
	Answered(usize),
	/// Every connection of the pool is in use, and none came free in time: the database was not
	/// asked, so nothing is known of it.
	PoolBusy,
	/// It did not answer, or a connection to it could not be made.
	Down,
}

/// Ask the database how many tables the schema has, with until `deadline` to wait for a pool
/// connection and for the answer.
async fn probe_database(
	pool: &deadpool_postgres::Pool,
	schema: &str,
	deadline: tokio::time::Instant,
) -> Probe {
	let client = match tokio::time::timeout_at(deadline, pool.get()).await {
		Ok(Ok(client)) => client,
		Ok(Err(_)) => return Probe::Down,
		Err(_) => {
			// The wait for a connection ran out. When the pool is full every connection is held
			// by a request; when it is not, a new one could not be made in time.
			let status = pool.status();
			return if status.size >= status.max_size { Probe::PoolBusy } else { Probe::Down };
		},
	};
	// Count the same set of tables the schema was built from. Counting every table would never
	// match: introspection leaves out SubQuery's internal tables.
	match tokio::time::timeout_at(deadline, crate::introspection::count_tables(&client, schema))
		.await
	{
		Ok(Ok(count)) => Probe::Answered(count),
		_ => Probe::Down,
	}
}

/// The number of tables to compare with the schema's, when the database answered: those of the
/// host the schema is read on. With a replica that is the primary, which is asked apart: the
/// replica has other tables while it is behind, and a reload, which reads the primary, would find
/// nothing to do. `None` when that host did not say.
async fn tables_of_the_schema(
	state: &AppState,
	found: &Probe,
	deadline: tokio::time::Instant,
) -> Option<usize> {
	let Probe::Answered(count) = found else { return None };
	if Arc::ptr_eq(&state.pool, &state.schema_pool) {
		return Some(*count);
	}
	let schema = &state.schema_state.schema_name;
	match probe_database(&state.schema_pool, schema, deadline).await {
		Probe::Answered(count) => Some(count),
		_ => None,
	}
}

/// The check of the database for `/health`, kept for [`HEALTH_TTL`]. Callers that come while it is
/// being made wait for that one answer, and none holds a lock while it waits.
#[derive(Default)]
pub struct DatabaseCheck(std::sync::Mutex<Option<(tokio::time::Instant, Arc<OnceCell<Checked>>)>>);

impl DatabaseCheck {
	/// The last check, or the one `check` makes when it is older than [`HEALTH_TTL`] or there is
	/// none.
	async fn get<Fut: std::future::Future<Output = Checked>>(
		&self,
		check: impl FnOnce() -> Fut,
	) -> Checked {
		let entry = {
			let mut last = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
			match last.as_ref() {
				Some((at, entry)) if at.elapsed() <= HEALTH_TTL => entry.clone(),
				_ => {
					let entry = Arc::new(OnceCell::new());
					*last = Some((tokio::time::Instant::now(), entry.clone()));
					entry
				},
			}
		};
		*entry.get_or_init(check).await
	}
}

/// Apollo's health check path; it answers for itself and everything below it.
const APOLLO_HEALTH: &str = "/.well-known/apollo/server-health";

/// Marks a response that Express would have produced before its `compression()` middleware ran,
/// which therefore carries neither `Vary: Accept-Encoding` nor a compressed body.
#[derive(Clone, Copy)]
struct Uncompressed;

/// Compress what Node's `compression()` middleware compresses: responses of 1 kB and more.
#[derive(Clone)]
struct CompressWhat;

impl Predicate for CompressWhat {
	fn should_compress<B>(&self, response: &axum::http::Response<B>) -> bool
	where
		B: axum::body::HttpBody,
	{
		response.extensions().get::<Uncompressed>().is_none() &&
			DefaultPredicate::new().and(SizeAbove::new(1024)).should_compress(response)
	}
}

/// Whether a request is one of the operational endpoints: a `GET` of `/health`, or of `/metrics`
/// when it is served on this port. They are not GraphQL, so what is counted and limited for GraphQL
/// leaves them out, as does the request log, which keeps them at trace level.
fn is_operational(req: &axum::http::Request<impl Sized>, metrics: bool) -> bool {
	*req.method() == Method::GET &&
		(req.uri().path() == "/health" || (metrics && req.uri().path() == "/metrics"))
}

/// Construct the axum [`Router`] with all routes, middleware, and CORS headers.
pub fn build_router(state: AppState) -> Router {
	let cfg = state.cfg.clone();
	let metrics = cfg.metrics_on_public_port();

	// `/` and `/ws` are named so that metrics get a route label; everything else falls through to
	// GraphQL. `/health` and `/metrics` answer `GET` themselves and hand every other method to
	// GraphQL, so that nothing that is GraphQL can reach the engine around the layers below.
	let mut app = Router::new()
		.route("/", any(graphql_entry))
		.route("/ws", any(graphql_entry))
		.route("/health", any(health_or_graphql))
		.fallback(graphql_entry);
	if metrics {
		app = app.route("/metrics", any(metrics_or_graphql));
	}
	let app = app.layer(middleware::from_fn(catch_panics));

	// Metrics middleware — records request count and duration per method/path/status.
	// Must stay a `Router::layer` on the routes themselves: `MatchedPath` is only in
	// the request extensions once routing has happened.
	let app = if cfg.metrics {
		app.layer(middleware::from_fn_with_state(state.clone(), metrics_middleware))
	} else {
		app
	};

	// Requests are traced at info level, the operational ones at trace level so that health checks
	// and scrapes do not fill the log.
	let app = app.layer(
		TraceLayer::new_for_http()
			.make_span_with(move |req: &axum::http::Request<_>| {
				let request_id = &uuid::Uuid::new_v4().to_string()[..8];
				if is_operational(req, metrics) {
					tracing::trace_span!("http",
						request_id = %request_id,
						method = %req.method(),
						path = %req.uri().path(),
					)
				} else {
					tracing::info_span!("http",
						request_id = %request_id,
						method = %req.method(),
						path = %req.uri().path(),
					)
				}
			})
			.on_response(
				|res: &axum::http::Response<_>,
				 latency: std::time::Duration,
				 span: &tracing::Span| {
					let status = res.status();
					let duration_ms = latency.as_millis();
					if span.metadata().is_some_and(|m| *m.level() == tracing::Level::INFO) {
						info!(status = %status, duration_ms, "request");
					} else {
						trace!(status = %status, duration_ms, "request");
					}
				},
			),
	);

	app.layer(middleware::from_fn(vary_accept_encoding))
		.layer(CompressionLayer::new().no_zstd().compress_when(CompressWhat))
		.with_state(state)
}

/// What is served on `--metrics-address`: `/metrics`, and nothing else, so that what a scraper
/// may reach is not what a client may. Nothing here is GraphQL.
pub fn build_metrics_router(state: AppState) -> Router {
	Router::new().route("/metrics", get(metrics_handler)).with_state(state)
}

async fn health_or_graphql(State(state): State<AppState>, req: axum::extract::Request) -> Response {
	if req.method() == Method::GET {
		health_handler(State(state)).await
	} else {
		graphql_entry(State(state), req).await
	}
}

async fn metrics_or_graphql(
	State(state): State<AppState>,
	req: axum::extract::Request,
) -> Response {
	if req.method() == Method::GET {
		metrics_handler(State(state)).await.into_response()
	} else {
		graphql_entry(State(state), req).await
	}
}

/// A handler that panics still answers. Without this the task of the connection unwinds, and the
/// client sees the connection close with no answer. The panic itself is logged by the hook of
/// [`crate::logging::log_panics`]; nothing it held is kept, so the next request is served as usual.
async fn catch_panics(req: axum::extract::Request, next: middleware::Next) -> Response {
	use futures::FutureExt;
	match std::panic::AssertUnwindSafe(next.run(req)).catch_unwind().await {
		Ok(response) => response,
		Err(_) => early(Reply::raw_json(
			500,
			r#"{"errors":[{"message":"Internal server error","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}"#
				.into(),
		)),
	}
}

/// Node's `compression()` adds `Vary: Accept-Encoding` to everything it sits in front of.
async fn vary_accept_encoding(req: axum::extract::Request, next: middleware::Next) -> Response {
	let mut response = next.run(req).await;
	if response.extensions().get::<Uncompressed>().is_none() &&
		!response.headers().contains_key(header::VARY)
	{
		response
			.headers_mut()
			.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
	}
	response
}

fn is_websocket_upgrade(headers: &HeaderMap) -> bool {
	headers
		.get(header::UPGRADE)
		.and_then(|v| v.to_str().ok())
		.is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
}

/// Everything that is GraphQL: the entry point for any path and method not claimed elsewhere.
async fn graphql_entry(State(state): State<AppState>, req: axum::extract::Request) -> Response {
	let (mut parts, body) = req.into_parts();

	if state.cfg.subscription &&
		is_websocket_upgrade(&parts.headers) &&
		matches!(parts.uri.path(), "/" | "/ws")
	{
		return match WebSocketUpgrade::from_request_parts(&mut parts, &state).await {
			Ok(ws) => graphql_ws(state, ws).await,
			Err(rejection) => rejection.into_response(),
		};
	}

	// Nest's body parsers run first, on every request, and answer for themselves when they fail.
	let content_length = parts
		.headers
		.get(header::CONTENT_LENGTH)
		.and_then(|v| v.to_str().ok())
		.and_then(|v| v.parse::<usize>().ok());
	let header_str = |name| parts.headers.get(name).and_then(|v| v.to_str().ok());
	// A compressed body is held in memory until it is inflated, and the limit applies to what it
	// inflates to as well.
	let compressed = header_str(header::CONTENT_ENCODING)
		.is_some_and(|e| !e.trim().eq_ignore_ascii_case("identity"));
	let cap = if compressed { COMPRESSED_BODY_CAP } else { BODY_LIMIT + 1 };
	let Ok(read) = tokio::time::timeout(BODY_READ_TIMEOUT, read_limited(body, cap)).await else {
		return early(Reply::raw_json(
			408,
			format!(
				r#"{{"errors":[{{"message":"The request body did not arrive within {} s.","extensions":{{"code":"REQUEST_TIMEOUT"}}}}]}}"#,
				BODY_READ_TIMEOUT.as_secs()
			),
		));
	};
	let Some(bytes) = read else {
		return early(Reply::raw_json(413, BodyError::too_large().body()));
	};
	// In flight from here on. Counted any earlier, clients that send their bodies slowly would
	// hold the places of the bound, and every other request would be refused.
	let (_counted, count) = InFlight::enter(&state.in_flight);
	if count > state.cfg.max_in_flight() {
		return too_many_in_flight(state.cfg.max_in_flight());
	}
	let payload = match parse_body(
		header_str(header::CONTENT_TYPE),
		header_str(header::CONTENT_ENCODING),
		content_length,
		bytes,
	) {
		Ok(payload) => payload,
		Err(error) => return early(Reply::raw_json(error.status, error.body())),
	};

	if parts.method == Method::POST &&
		let Some(batch) = payload.as_array() &&
		batch.len() > state.cfg.batch_limit()
	{
		return early(Reply::raw_json(
			500,
			r#"{"errors":[{"message":"Batch query limit exceeded","extensions":{"code":"BAD_USER_INPUT"}}]}"#
				.into(),
		));
	}

	let path = parts.uri.path();
	if path == APOLLO_HEALTH ||
		path.strip_prefix(APOLLO_HEALTH).is_some_and(|rest| rest.starts_with('/'))
	{
		let mut response = Response::new(axum::body::Body::from(r#"{"status":"pass"}"#));
		response.headers_mut().insert(
			header::CONTENT_TYPE,
			HeaderValue::from_static("application/health+json; charset=utf-8"),
		);
		return response;
	}

	let mut response = if parts.method == Method::OPTIONS {
		preflight(&parts.headers)
	} else if state.cfg.playground && parts.method == Method::GET && prefers_html(&parts.headers) {
		let mut response = Html(include_str!("graphiql.html").to_string()).into_response();
		response
			.headers_mut()
			.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/html"));
		response
	} else {
		let payload = if parts.method == Method::GET {
			parse_query_string(parts.uri.query())
		} else {
			payload
		};
		// The request keeps the schema it started with: a reload swaps the shared one, and must
		// not wait for, or be waited for by, a slow query.
		let schema = state.schema.read().await.clone();
		let ctx = Ctx { schema, cfg: &state.cfg, pool: Some(&state.pool), apq: &state.apq };
		run_http_query(&ctx, &parts.method, payload).await.into_response()
	};
	response
		.headers_mut()
		.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
	response
}

/// How long the body of a request has to arrive, once its header has. A body is at most 100 kB, and
/// a client that sends it a byte at a time would otherwise hold a task and the bytes it has sent
/// for as long as it likes. The 30 seconds are ten times what the slowest link a client application
/// is used on takes (a few kilobytes a second), and the same as the write timeout.
const BODY_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Most bytes of a compressed request body that are read before it is refused: what a body may
/// inflate to, and a kilobyte for the headers and framing of the compression, which adds a few
/// bytes to a body it cannot make smaller. A longer one is not one a client has any reason to
/// send, and every byte of it is one a client can park in memory for as long as it likes.
const COMPRESSED_BODY_CAP: usize = BODY_LIMIT + 1024;

/// Most bytes of a refused request body that are read and discarded, so that the client sees the
/// refusal instead of a reset connection.
const DRAIN_CAP: usize = 64 * 1024 * 1024;

/// Read a request body of at most `cap` bytes. A longer one is discarded and `None` returned.
async fn read_limited(body: axum::body::Body, cap: usize) -> Option<bytes::Bytes> {
	use futures::StreamExt;
	let mut stream = body.into_data_stream();
	let mut buffer = bytes::BytesMut::new();
	let (mut over, mut drained) = (false, 0usize);
	while let Some(Ok(chunk)) = stream.next().await {
		if over {
			drained += chunk.len();
			if drained > DRAIN_CAP {
				break;
			}
		} else if buffer.len() + chunk.len() > cap {
			over = true;
		} else {
			buffer.extend_from_slice(&chunk);
		}
	}
	(!over).then(|| buffer.freeze())
}

/// A response Express sends before CORS and compression have a say.
fn early(reply: Reply) -> Response {
	let mut response = reply.into_response();
	response.extensions_mut().insert(Uncompressed);
	response
}

/// The `cors` package with its defaults: any origin, and whatever headers the preflight asks for.
fn preflight(request: &HeaderMap) -> Response {
	let mut response = StatusCode::NO_CONTENT.into_response();
	let headers = response.headers_mut();
	headers.insert(
		header::ACCESS_CONTROL_ALLOW_METHODS,
		HeaderValue::from_static("GET,HEAD,PUT,PATCH,POST,DELETE"),
	);
	headers.insert(header::VARY, HeaderValue::from_static("Access-Control-Request-Headers"));
	if let Some(requested) = request.get(header::ACCESS_CONTROL_REQUEST_HEADERS) {
		headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, requested.clone());
	}
	headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
	response
}

/// Apollo's `prefersHtml`: of `text/html` and `application/json`, the client lists HTML first.
fn prefers_html(headers: &HeaderMap) -> bool {
	let Some(accept) = headers.get(header::ACCEPT).and_then(|v| v.to_str().ok()) else {
		return false;
	};
	let mut listed: Vec<(usize, f32, &str)> = accept
		.split(',')
		.enumerate()
		.filter_map(|(i, item)| {
			let mut parts = item.split(';');
			let kind = parts.next()?.trim();
			let q = parts
				.find_map(|p| p.trim().strip_prefix("q=").and_then(|q| q.parse::<f32>().ok()))
				.unwrap_or(1.0);
			(q > 0.0).then_some((i, q, kind))
		})
		.collect();
	// Highest quality first; the client's own order breaks ties.
	listed.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
	listed
		.iter()
		.find(|(_, _, kind)| {
			kind.eq_ignore_ascii_case("text/html") || kind.eq_ignore_ascii_case("application/json")
		})
		.is_some_and(|(_, _, kind)| kind.eq_ignore_ascii_case("text/html"))
}

impl IntoResponse for Reply {
	fn into_response(self) -> Response {
		let mut response = Response::new(axum::body::Body::from(self.body));
		*response.status_mut() = StatusCode::from_u16(self.status).unwrap_or(StatusCode::OK);
		let headers = response.headers_mut();
		headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(self.content_type));
		for (name, value) in self.headers {
			if let Ok(value) = HeaderValue::from_str(&value) {
				headers.append(axum::http::HeaderName::from_static(name), value);
			}
		}
		response
	}
}

/// Upgrade to a WebSocket, unless the server is shutting down or has as many as it takes. The
/// socket is served the schema of now, and ends when the schema is reloaded.
async fn graphql_ws(state: AppState, ws: WebSocketUpgrade) -> Response {
	// The protocol the answer names is the one the socket speaks: the upgrade takes the first of
	// ours that the client lists, whatever order the client lists them in.
	let ws = ws.protocols(ALL_WEBSOCKET_PROTOCOLS);
	let Some(protocol) = websocket::selected(ws.selected_protocol()) else {
		return StatusCode::BAD_REQUEST.into_response();
	};
	let admission =
		if state.shutting_down.load(Ordering::Relaxed) { None } else { state.sockets.admit() };
	let Some(admission) = admission else {
		let message = if state.shutting_down.load(Ordering::Relaxed) {
			"The server is shutting down.".to_string()
		} else {
			format!(
				"The server has {} WebSockets open, the most it takes. Try again shortly.",
				state.sockets.limit()
			)
		};
		let mut reply = Reply::raw_json(
			503,
			serde_json::json!({
				"errors": [{ "message": message, "extensions": { "code": "SERVICE_UNAVAILABLE" } }]
			})
			.to_string(),
		);
		reply.headers.push(("retry-after", "1".into()));
		reply.headers.push(("access-control-allow-origin", "*".into()));
		return early(reply);
	};
	// Before the schema is read: a reload between the two must end the socket, not leave it on a
	// schema that is already gone.
	let reloads = state.schema_state.reloads();
	let schema: Schema = state.schema.read().await.clone();
	let executor = websocket::SocketExecutor::new(
		schema,
		state.cfg.clone(),
		state.pool.clone(),
		state.sockets.clone(),
		state.in_flight.clone(),
	);
	// A message is no larger than a request body may be.
	ws.max_message_size(BODY_LIMIT)
		.max_frame_size(BODY_LIMIT)
		.on_upgrade(move |socket| websocket::serve(socket, protocol, executor, admission, reloads))
}

async fn health_handler(State(state): State<AppState>) -> Response {
	// During shutdown, immediately return 503 so load balancers remove us.
	if state.shutting_down.load(Ordering::Relaxed) {
		let body = serde_json::json!({
			"status": "shutting_down",
			"version": env!("CARGO_PKG_VERSION"),
		});
		return (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response();
	}

	let pool_status = state.pool.status();

	// What the reload task knows (no DB needed): when the schema was built, and whether a reload
	// since then has failed.
	let schema_state = &state.schema_state;
	let reload = schema_state.snapshot();

	// Single DB round-trip: connectivity check + schema staleness detection
	let Checked { up: db_ok, tables: tables_now, pool_busy, latency_ms: db_latency_ms } = state
		.database_check
		.get(|| async {
			let started = std::time::Instant::now();
			let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
			let found = probe_database(&state.pool, &schema_state.schema_name, deadline).await;
			Checked {
				up: matches!(found, Probe::Answered(_)),
				tables: tables_of_the_schema(&state, &found, deadline).await,
				pool_busy: matches!(found, Probe::PoolBusy),
				latency_ms: started.elapsed().as_secs_f64() * 1000.0,
			}
		})
		.await;

	// The schema is stale when a reload has failed since it was built, or when the database has
	// another number of tables than it was built from. Either way, say why. What failed is not
	// said: the text of the database's error is in the log, and this is the public port.
	let stale_reason = match (&reload.stale, tables_now) {
		(Some(stale), _) => Some(format!(
			"the last reload failed ({} attempts since {}); the log has why",
			stale.attempts, stale.since
		)),
		(None, Some(now)) if now != reload.table_count => {
			// Nothing announced it, and nothing else will: a migration that sent no notification.
			schema_state.out_of_date();
			Some(format!(
				"the database has {now} tables and the schema was built from {}",
				reload.table_count
			))
		},
		_ => None,
	};
	let schema_status = match (&stale_reason, tables_now) {
		(Some(_), _) => "stale",
		(None, Some(_)) => "current",
		(None, None) => "unknown",
	};

	// A pool with no free connection is the service at its busiest, not a database that does not
	// answer: 503 is for a database that is down, which a load balancer should take out of
	// rotation. A listener that is not connected leaves the service deaf to changes.
	let deaf = reload.listening == ListenerStatus::Disconnected;
	let overall_status = if !db_ok && !pool_busy {
		"unhealthy"
	} else if pool_busy || schema_status == "stale" || deaf {
		"degraded"
	} else {
		"healthy"
	};

	let http_status =
		if db_ok || pool_busy { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };

	let body = serde_json::json!({
		"status": overall_status,
		"checks": {
			"database": {
				"status": if db_ok { "up" } else if pool_busy { "unknown" } else { "down" },
				"latencyMs": (db_latency_ms * 100.0).round() / 100.0,
				"pool": {
					"size": pool_status.size,
					"available": pool_status.available,
					"maxSize": pool_status.max_size,
					"busy": pool_busy,
				}
			},
			"schema": {
				"status": schema_status,
				"lastReloadAt": reload.loaded_at,
				"tableCount": reload.table_count,
				"reloads": reload.reloads,
				"listener": reload.listening.as_str(),
				"staleReason": stale_reason,
				"staleSince": reload.stale.as_ref().map(|s| &s.since),
				"failedReloads": reload.stale.as_ref().map(|s| s.attempts),
			}
		},
		"version": env!("CARGO_PKG_VERSION"),
	});

	// Update pool metrics while we have the info
	crate::metrics::set_db_pool_metrics(
		pool_status.size as f64,
		pool_status.available as f64,
		pool_status.max_size as f64,
	);

	(http_status, Json(body)).into_response()
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
	match &state.metrics_handle {
		Some(handle) => (StatusCode::OK, handle.render()),
		None => (StatusCode::NOT_FOUND, "Metrics not enabled".to_string()),
	}
}

/// A request that is in flight, counted until this is dropped. A decrement after the handler
/// returns is never reached when the client hangs up: hyper drops the handler's future, and the
/// count of requests in flight, which shutdown waits for, would only ever grow.
pub(crate) struct InFlight(Arc<AtomicUsize>);

impl InFlight {
	/// Count a request, and say how many there are now.
	pub(crate) fn enter(counter: &Arc<AtomicUsize>) -> (Self, usize) {
		let count = counter.fetch_add(1, Ordering::Relaxed) + 1;
		crate::metrics::set_in_flight_requests(count);
		(Self(counter.clone()), count)
	}
}

impl Drop for InFlight {
	fn drop(&mut self) {
		let count = self.0.fetch_sub(1, Ordering::Relaxed) - 1;
		crate::metrics::set_in_flight_requests(count);
	}
}

/// The answer to a request over the bound on requests in flight.
///
/// Every GraphQL request waits for a pool connection and then for its statements, and with no
/// bound each one, however many arrive, holds a task, its body and a place in that queue until it
/// is served or its deadline passes. Past the bound the server answers 503 at once, which a
/// client can retry, instead.
fn too_many_in_flight(limit: usize) -> Response {
	let mut reply = Reply::raw_json(
		503,
		format!(
			r#"{{"errors":[{{"message":"{}","extensions":{{"code":"SERVICE_UNAVAILABLE"}}}}]}}"#,
			in_flight_message(limit)
		),
	);
	reply.headers.push(("retry-after", "1".into()));
	reply.headers.push(("access-control-allow-origin", "*".into()));
	early(reply)
}

/// What a request over the bound on requests in flight is told, over HTTP and on a socket.
pub(crate) fn in_flight_message(limit: usize) -> String {
	format!("The server has {limit} requests in flight, the most it takes. Try again shortly.")
}

/// `path` label for requests that hit no route (scanner probes, typos, …).
const UNMATCHED_PATH_LABEL: &str = "unmatched";

/// `path` label for HTTP metrics: the matched route template, never the raw URI.
///
/// The raw path is client-controlled, so using it as a label lets any client
/// mint a new permanent time series per URL it requests.
fn metrics_path_label(req: &axum::extract::Request) -> String {
	req.extensions()
		.get::<MatchedPath>()
		.map(|p| p.as_str().to_owned())
		.unwrap_or_else(|| UNMATCHED_PATH_LABEL.to_owned())
}

/// `method` label for HTTP metrics. Extension methods are arbitrary
/// client-supplied tokens, so anything non-standard collapses into `OTHER`.
fn metrics_method_label(method: &Method) -> &'static str {
	match *method {
		Method::GET => "GET",
		Method::POST => "POST",
		Method::PUT => "PUT",
		Method::DELETE => "DELETE",
		Method::HEAD => "HEAD",
		Method::OPTIONS => "OPTIONS",
		Method::CONNECT => "CONNECT",
		Method::PATCH => "PATCH",
		Method::TRACE => "TRACE",
		_ => "OTHER",
	}
}

async fn metrics_middleware(
	State(state): State<AppState>,
	req: axum::extract::Request,
	next: middleware::Next,
) -> Response {
	// Health checks and scrapes do not inflate the request metrics.
	if is_operational(&req, state.cfg.metrics_on_public_port()) {
		return next.run(req).await;
	}
	let method = metrics_method_label(req.method());
	let path = metrics_path_label(&req);
	let start = std::time::Instant::now();

	let response = next.run(req).await;

	let status = response.status().as_u16().to_string();
	let duration = start.elapsed().as_secs_f64();

	metrics::counter!(
		crate::metrics::HTTP_REQUESTS_TOTAL,
		"method" => method,
		"path" => path.clone(),
		"status" => status,
	)
	.increment(1);

	metrics::histogram!(
		crate::metrics::HTTP_REQUEST_DURATION_SECONDS,
		"method" => method,
		"path" => path,
	)
	.record(duration);

	// Refresh pool gauges on every request so Grafana always has data
	let pool_status = state.pool.status();
	crate::metrics::set_db_pool_metrics(
		pool_status.size as f64,
		pool_status.available as f64,
		pool_status.max_size as f64,
	);

	response
}

#[cfg(test)]
mod tests {
	use axum::body::Body;
	use tower::ServiceExt;

	use super::*;

	/// The whole router over a schema with one field and a pool that cannot connect: what is
	/// decided before a statement runs can be tried without a database.
	fn app(flags: &[&str]) -> Router {
		app_state(flags).0
	}

	/// [`app`], and the state it serves with.
	fn app_state(flags: &[&str]) -> (Router, AppState) {
		use async_graphql::dynamic::{Field, FieldFuture, FieldValue, Object, TypeRef};

		let args = ["omnihedron", "--name", "t"].into_iter().chain(flags.iter().copied());
		let crate::config::Cli::Serve(cfg) = crate::config::Cli::try_parse_from(args).unwrap()
		else {
			panic!("a server command line");
		};
		let ok = Field::new("ok", TypeRef::named(TypeRef::INT), |_| {
			FieldFuture::new(async { Ok(Some(FieldValue::value(1))) })
		});
		// Never answers, as a statement that waits for a lock does.
		let hang = Field::new("hang", TypeRef::named(TypeRef::INT), |_| {
			FieldFuture::new(async {
				std::future::pending::<()>().await;
				Ok(None::<FieldValue>)
			})
		});
		let schema = Schema::build("Query", None, None)
			.register(Object::new("Query").field(ok).field(hang))
			.extension(crate::pipeline::ext::PipelineExtension)
			.finish()
			.unwrap();
		let cfg = Arc::new(*cfg);
		let pool = Arc::new(crate::db::unreachable_pool(10));
		let state = AppState {
			schema: Arc::new(RwLock::new(schema)),
			cfg: cfg.clone(),
			pool: pool.clone(),
			schema_pool: pool,
			metrics_handle: None,
			schema_state: Arc::new(SchemaState::new("t".into(), 0)),
			shutting_down: Default::default(),
			in_flight: Default::default(),
			apq: Default::default(),
			database_check: Default::default(),
			sockets: Arc::new(Sockets::new(&cfg)),
		};
		(build_router(state.clone()), state)
	}

	async fn post(router: Router, encoding: Option<&str>, body: Vec<u8>) -> (StatusCode, String) {
		let mut request = axum::http::Request::builder()
			.method("POST")
			.uri("/")
			.header("content-type", "application/json");
		if let Some(encoding) = encoding {
			request = request.header("content-encoding", encoding);
		}
		let response = router.oneshot(request.body(Body::from(body)).unwrap()).await.unwrap();
		let status = response.status();
		let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
		(status, String::from_utf8_lossy(&body).into_owned())
	}

	fn batch(n: usize) -> Vec<u8> {
		serde_json::to_vec(&vec![serde_json::json!({ "query": "{ ok }" }); n]).unwrap()
	}

	const BATCH_LIMIT_EXCEEDED: &str = r#"{"errors":[{"message":"Batch query limit exceeded","extensions":{"code":"BAD_USER_INPUT"}}]}"#;

	/// A batch has a limit without a flag, and the flag changes it. 0 is not "no limit".
	#[tokio::test]
	async fn a_batch_is_limited_by_default() {
		let limit = crate::config::DEFAULT_QUERY_BATCH_LIMIT;
		let (status, body) = post(app(&[]), None, batch(limit)).await;
		assert_eq!(status, StatusCode::OK, "{body}");
		let (status, body) = post(app(&[]), None, batch(limit + 1)).await;
		assert_eq!(
			(status, body.as_str()),
			(StatusCode::INTERNAL_SERVER_ERROR, BATCH_LIMIT_EXCEEDED)
		);
		let (status, _) = post(app(&["--query-batch-limit", "3"]), None, batch(3)).await;
		assert_eq!(status, StatusCode::OK);
		let (status, body) = post(app(&["--query-batch-limit", "3"]), None, batch(4)).await;
		assert_eq!(
			(status, body.as_str()),
			(StatusCode::INTERNAL_SERVER_ERROR, BATCH_LIMIT_EXCEEDED)
		);
		let (status, _) = post(app(&["--query-batch-limit", "0"]), None, batch(limit + 1)).await;
		assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
	}

	/// What is held in memory for a compressed body is what it may inflate to, not 8 MiB.
	#[tokio::test]
	async fn a_compressed_body_is_read_up_to_the_limit_and_a_little_over() {
		use std::io::Write;
		let gzip = |data: &[u8]| {
			// Stored blocks: the body does not get smaller, as with data that does not compress.
			let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::none());
			e.write_all(data).unwrap();
			e.finish().unwrap()
		};
		let json_of = |len: usize| {
			let mut text = String::from(r#"{"query":"{ ok } #"#);
			text.push_str(&"x".repeat(len - text.len() - 2));
			text.push_str("\"}");
			text.into_bytes()
		};
		// A body of the limit's size, compressed to not much over it, is served.
		let at_the_limit = gzip(&json_of(BODY_LIMIT));
		assert!(at_the_limit.len() > BODY_LIMIT && at_the_limit.len() <= COMPRESSED_BODY_CAP);
		let (status, body) = post(app(&[]), Some("gzip"), at_the_limit).await;
		assert_eq!((status, body.as_str()), (StatusCode::OK, "{\"data\":{\"ok\":1}}\n"));
		// One that is larger than any such body is refused as soon as that many bytes are read,
		// whether or not it would have inflated to less.
		let too_long = gzip(&json_of(BODY_LIMIT + 2048));
		assert!(too_long.len() > COMPRESSED_BODY_CAP);
		let refused = r#"{"statusCode":413,"message":"request entity too large"}"#;
		let (status, body) = post(app(&[]), Some("gzip"), too_long).await;
		assert_eq!((status, body.as_str()), (StatusCode::PAYLOAD_TOO_LARGE, refused));
		let (status, body) = post(app(&[]), Some("deflate"), vec![0; 4 * 1024 * 1024]).await;
		assert_eq!((status, body.as_str()), (StatusCode::PAYLOAD_TOO_LARGE, refused));
		// What inflates to more than the limit is still refused.
		let bomb = {
			let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
			e.write_all(&json_of(BODY_LIMIT + 1)).unwrap();
			e.finish().unwrap()
		};
		assert!(bomb.len() < 1024);
		let (status, _) = post(app(&[]), Some("gzip"), bomb).await;
		assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
	}

	async fn post_to(router: &Router, uri: &str, body: Body) -> (StatusCode, String) {
		let request = axum::http::Request::builder()
			.method("POST")
			.uri(uri)
			.header("content-type", "application/json")
			.body(body)
			.unwrap();
		let response = router.clone().oneshot(request).await.unwrap();
		let status = response.status();
		let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
		(status, String::from_utf8_lossy(&body).into_owned())
	}

	/// `GET /health` asks the database once a second, however often it is asked, and the callers
	/// that come while it is asked share the one answer.
	#[tokio::test(start_paused = true)]
	async fn the_database_is_checked_once_a_second_whoever_asks() {
		use std::{sync::atomic::AtomicUsize, time::Duration};
		let (check, made) = (DatabaseCheck::default(), AtomicUsize::new(0));
		let ask = || {
			check.get(|| async {
				made.fetch_add(1, Ordering::SeqCst);
				tokio::time::sleep(Duration::from_millis(50)).await;
				Checked { up: true, tables: Some(3), pool_busy: false, latency_ms: 50.0 }
			})
		};
		let answers = futures::future::join_all((0..20).map(|_| ask())).await;
		assert!(answers.iter().all(|a| a.up && a.tables == Some(3)));
		assert_eq!(made.load(Ordering::SeqCst), 1);
		// Within the second it is not asked again, after it it is.
		tokio::time::advance(Duration::from_millis(900)).await;
		ask().await;
		assert_eq!(made.load(Ordering::SeqCst), 1);
		tokio::time::advance(Duration::from_millis(200)).await;
		ask().await;
		assert_eq!(made.load(Ordering::SeqCst), 2);
	}

	/// Past its bound the server answers 503 at once, whichever way a GraphQL request came in, and
	/// the count comes back down when requests end any way, a client that hangs up included.
	#[tokio::test]
	async fn requests_over_the_bound_are_refused_and_the_count_survives_hang_ups() {
		let (router, state) = app_state(&["--max-connection", "1"]);
		let limit = state.cfg.max_in_flight();
		assert_eq!(limit, 50);
		let hang = || Body::from(r#"{"query":"{ hang }"}"#);
		// Half of them through `POST /health`, which is GraphQL like any other path.
		let held: Vec<_> = (0..limit)
			.map(|i| {
				let router = router.clone();
				let uri = if i % 2 == 0 { "/" } else { "/health" };
				tokio::spawn(async move { post_to(&router, uri, hang()).await })
			})
			.collect();
		while state.in_flight.load(Ordering::Relaxed) < limit {
			tokio::time::sleep(std::time::Duration::from_millis(5)).await;
		}

		for uri in ["/", "/health", "/anything"] {
			let (status, body) = post_to(&router, uri, Body::from(r#"{"query":"{ ok }"}"#)).await;
			assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}: {body}");
			assert!(body.contains("The server has 50 requests in flight"), "{body}");
			assert!(body.contains("SERVICE_UNAVAILABLE"), "{body}");
		}
		// The refused ones left the count where it was.
		assert_eq!(state.in_flight.load(Ordering::Relaxed), limit);
		// A health check is not GraphQL, and is not refused: it reports on the database, which
		// this pool cannot reach.
		let request = axum::http::Request::builder().uri("/health").body(Body::empty()).unwrap();
		let response = router.clone().oneshot(request).await.unwrap();
		let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
		assert!(String::from_utf8_lossy(&body).contains(r#""status":"unhealthy""#));

		// The clients hang up: hyper drops the handlers.
		for request in held {
			request.abort();
		}
		for _ in 0..200 {
			if state.in_flight.load(Ordering::Relaxed) == 0 {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(5)).await;
		}
		assert_eq!(state.in_flight.load(Ordering::Relaxed), 0);
		let (status, _) = post_to(&router, "/", Body::from(r#"{"query":"{ ok }"}"#)).await;
		assert_eq!(status, StatusCode::OK);
	}

	/// A request is in flight once its body is read. Clients that are still sending theirs, as
	/// many as the bound, do not have the next request refused.
	#[tokio::test]
	async fn a_request_that_is_still_sending_its_body_holds_no_place() {
		use futures::StreamExt;
		let (router, state) = app_state(&["--max-connection", "1"]);
		let stalled = || {
			let first = futures::stream::once(async {
				Ok::<_, std::convert::Infallible>(bytes::Bytes::from_static(b"{\"query\":"))
			});
			Body::from_stream(first.chain(futures::stream::pending()))
		};
		let sending: Vec<_> = (0..state.cfg.max_in_flight())
			.map(|_| {
				let router = router.clone();
				tokio::spawn(async move { post_to(&router, "/", stalled()).await })
			})
			.collect();
		tokio::time::sleep(std::time::Duration::from_millis(100)).await;
		assert_eq!(state.in_flight.load(Ordering::Relaxed), 0);
		let (status, body) = post_to(&router, "/", Body::from(r#"{"query":"{ ok }"}"#)).await;
		assert_eq!(status, StatusCode::OK, "{body}");
		for request in sending {
			request.abort();
		}
	}

	/// A body that stops arriving is answered, not waited for for ever.
	#[tokio::test(start_paused = true)]
	async fn a_body_that_stops_arriving_is_a_408() {
		use futures::StreamExt;
		let stalled = futures::stream::once(async {
			Ok::<_, std::convert::Infallible>(bytes::Bytes::from_static(b"{\"query\":"))
		})
		.chain(futures::stream::pending());
		let router = app(&[]);
		let answer = post_to(&router, "/", Body::from_stream(stalled));
		let (status, body) = tokio::time::timeout(std::time::Duration::from_secs(120), answer)
			.await
			.expect("a body that stops arriving was waited for");
		assert_eq!(status, StatusCode::REQUEST_TIMEOUT, "{body}");
		assert!(body.contains("did not arrive within 30 s"), "{body}");
		assert!(body.contains("REQUEST_TIMEOUT"), "{body}");
	}

	/// A handler that panics is a 500 with a body, not a connection that closes, and the router
	/// serves the next request.
	#[tokio::test]
	async fn a_panic_in_a_handler_is_answered_with_500() {
		let router = Router::new()
			.route(
				"/",
				any(|| async {
					if true {
						panic!("a handler failed");
					}
					"never"
				}),
			)
			.route("/fine", any(|| async { "fine" }))
			.layer(middleware::from_fn(catch_panics));
		let request =
			|uri: &str| axum::http::Request::builder().uri(uri).body(Body::empty()).unwrap();
		let response = router.clone().oneshot(request("/")).await.unwrap();
		assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
		let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
		assert_eq!(
			std::str::from_utf8(&body).unwrap(),
			r#"{"errors":[{"message":"Internal server error","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}"#
		);
		let response = router.oneshot(request("/fine")).await.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
	}

	/// Mirrors the layering in `build_router`, exposing the computed labels as
	/// response headers instead of recording them.
	fn label_router() -> Router {
		async fn expose_labels(req: axum::extract::Request, next: middleware::Next) -> Response {
			if is_operational(&req, true) {
				return next.run(req).await;
			}
			let method = metrics_method_label(req.method());
			let path = metrics_path_label(&req);
			let mut res = next.run(req).await;
			res.headers_mut().insert("x-method", method.parse().unwrap());
			res.headers_mut().insert("x-path", path.parse().unwrap());
			res
		}

		Router::new()
			.route("/", any(|| async { "ok" }))
			.route("/ws", any(|| async { "ok" }))
			.route("/health", any(|| async { "ok" }))
			.fallback(|| async { "ok" })
			.layer(middleware::from_fn(expose_labels))
			.layer(CompressionLayer::new())
	}

	async fn labels(method: &str, uri: &str) -> (StatusCode, Option<String>, Option<String>) {
		let req = axum::http::Request::builder()
			.method(method)
			.uri(uri)
			.body(Body::empty())
			.unwrap();
		let res = label_router().oneshot(req).await.unwrap();
		let header = |name: &str| res.headers().get(name).map(|v| v.to_str().unwrap().to_owned());
		(res.status(), header("x-method"), header("x-path"))
	}

	#[tokio::test]
	async fn matched_routes_use_route_template() {
		let (status, method, path) = labels("POST", "/").await;
		assert_eq!(status, StatusCode::OK);
		assert_eq!(method.as_deref(), Some("POST"));
		assert_eq!(path.as_deref(), Some("/"));

		let (_, _, path) = labels("GET", "/ws?foo=bar").await;
		assert_eq!(path.as_deref(), Some("/ws"));
	}

	#[tokio::test]
	async fn every_method_reaches_the_graphql_route() {
		let (status, method, path) = labels("GET", "/").await;
		assert_eq!(status, StatusCode::OK);
		assert_eq!((method.as_deref(), path.as_deref()), (Some("GET"), Some("/")));
	}

	#[tokio::test]
	async fn other_paths_are_graphql_too_and_collapse_into_one_label() {
		for uri in ["/.env", "/.git/config", "/.aws/credentials%2esecret", "/a/b/c/d", "/graphql"] {
			let (status, _, path) = labels("GET", uri).await;
			assert_eq!(status, StatusCode::OK, "{uri}");
			assert_eq!(path.as_deref(), Some(UNMATCHED_PATH_LABEL), "{uri}");
		}
	}

	fn accept(value: &str) -> HeaderMap {
		let mut headers = HeaderMap::new();
		headers.insert(header::ACCEPT, value.parse().unwrap());
		headers
	}

	#[test]
	fn the_playground_is_for_clients_that_list_html_first() {
		assert!(prefers_html(&accept("text/html")));
		assert!(prefers_html(&accept("text/html,application/xhtml+xml,*/*;q=0.8")));
		assert!(prefers_html(&accept("application/json;q=0.5, text/html")));
		assert!(!prefers_html(&accept("application/json")));
		assert!(!prefers_html(&accept("*/*")));
		assert!(!prefers_html(&accept("text/html;q=0.5, application/json")));
		assert!(!prefers_html(&HeaderMap::new()));
	}

	#[test]
	fn a_preflight_echoes_the_requested_headers() {
		let mut request = HeaderMap::new();
		request.insert(
			header::ACCESS_CONTROL_REQUEST_HEADERS,
			"content-type,authorization".parse().unwrap(),
		);
		let response = preflight(&request);
		let h = response.headers();
		assert_eq!(response.status(), StatusCode::NO_CONTENT);
		assert_eq!(h[header::ACCESS_CONTROL_ALLOW_HEADERS], "content-type,authorization");
		assert_eq!(h[header::ACCESS_CONTROL_ALLOW_METHODS], "GET,HEAD,PUT,PATCH,POST,DELETE");
		assert_eq!(h[header::VARY], "Access-Control-Request-Headers");
		assert!(
			preflight(&HeaderMap::new())
				.headers()
				.get(header::ACCESS_CONTROL_ALLOW_HEADERS)
				.is_none()
		);
	}

	#[tokio::test]
	async fn extension_methods_collapse_into_other() {
		let (_, method, path) = labels("PROPFIND", "/whatever").await;
		assert_eq!(method.as_deref(), Some("OTHER"));
		assert_eq!(path.as_deref(), Some(UNMATCHED_PATH_LABEL));
	}

	/// A `GET` of `/health` is the operational endpoint. Any other method is GraphQL, as on any
	/// other path, and is counted and labelled like it.
	#[tokio::test]
	async fn only_a_get_of_the_infra_routes_is_left_out_of_the_metrics() {
		let (status, method, path) = labels("GET", "/health").await;
		assert_eq!(status, StatusCode::OK);
		assert_eq!((method, path), (None, None));
		let (_, method, path) = labels("POST", "/health").await;
		assert_eq!((method.as_deref(), path.as_deref()), (Some("POST"), Some("/health")));
	}

	async fn send(router: &Router, method: &str, uri: &str) -> (StatusCode, String) {
		let request = axum::http::Request::builder()
			.method(method)
			.uri(uri)
			.body(Body::empty())
			.unwrap();
		let response = router.clone().oneshot(request).await.unwrap();
		let status = response.status();
		let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
		(status, String::from_utf8_lossy(&body).into_owned())
	}

	/// By default `/metrics` is on the public port, as it was. With `--metrics-address` it is not:
	/// there it is a path like any other, and GraphQL, and the address serves it and nothing else.
	/// `/health` stays where load balancers ask for it.
	#[tokio::test]
	async fn metrics_can_be_served_off_the_public_port() {
		let handle =
			metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder().handle();
		let (_, mut state) = app_state(&[]);
		state.metrics_handle = Some(handle.clone());
		let public = build_router(state);
		assert_eq!(send(&public, "GET", "/metrics").await.0, StatusCode::OK);

		let (_, mut state) = app_state(&["--metrics-address", "127.0.0.1:9090"]);
		state.metrics_handle = Some(handle);
		assert!(!state.cfg.metrics_on_public_port());
		let moved = build_router(state.clone());
		let (status, body) = send(&moved, "GET", "/metrics").await;
		assert_eq!((status, body.as_str()), (StatusCode::BAD_REQUEST, "GET query missing."));
		assert_eq!(send(&moved, "GET", "/health").await.0, StatusCode::SERVICE_UNAVAILABLE);

		let infra = build_metrics_router(state);
		assert_eq!(send(&infra, "GET", "/metrics").await.0, StatusCode::OK);
		for (method, uri) in [("POST", "/metrics"), ("GET", "/health"), ("POST", "/"), ("GET", "/")]
		{
			let (status, _) = send(&infra, method, uri).await;
			assert!(
				matches!(status, StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED),
				"{method} {uri} reached something: {status}"
			);
		}
	}

	/// `/health` of `router`, with what the database check found (as if it had just asked).
	async fn health_with(
		router: Router,
		state: &AppState,
		found: Checked,
	) -> (StatusCode, serde_json::Value) {
		state.database_check.get(|| async move { found }).await;
		let request = axum::http::Request::builder().uri("/health").body(Body::empty()).unwrap();
		let response = router.oneshot(request).await.unwrap();
		let status = response.status();
		let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
		(status, serde_json::from_slice(&body).unwrap())
	}

	fn answered(tables: usize) -> Checked {
		Checked { up: true, tables: Some(tables), pool_busy: false, latency_ms: 1.0 }
	}

	/// `/health` says that the schema is stale when a reload has failed: it does not read "current"
	/// because the number of tables is what it was. It says that it failed, since when and after
	/// how many attempts, and not why: the database's own text (a host, a user, a table) is in the
	/// log, and this is the public port.
	#[tokio::test]
	async fn health_says_when_a_reload_failed() {
		let (router, state) = app_state(&[]);
		let (_, before) = health_with(router.clone(), &state, answered(0)).await;
		assert!(before["checks"]["schema"]["staleReason"].is_null(), "{before}");

		state.schema_state.failed();
		let (_, stale) = health_with(router.clone(), &state, answered(0)).await;
		let schema = &stale["checks"]["schema"];
		assert_eq!(schema["status"], "stale", "{stale}");
		let reason = schema["staleReason"].as_str().unwrap();
		assert!(reason.contains("the last reload failed (1 attempts since "), "{reason}");
		assert_eq!(schema["failedReloads"], 1);
		assert!(schema["staleSince"].is_string());
		assert_eq!(stale["status"], "degraded");

		state.schema_state.loaded(0, true);
		let (_, current) = health_with(router, &state, answered(0)).await;
		assert!(current["checks"]["schema"]["staleReason"].is_null(), "{current}");
		assert_eq!(current["checks"]["schema"]["reloads"], 1);
	}

	/// A pool with no free connection is a service at its busiest, not a database that does not
	/// answer: 200 and degraded, with the pool said to be busy. 503 is for a database that is down,
	/// which a load balancer should take out of rotation.
	#[tokio::test]
	async fn a_busy_pool_is_degraded_and_a_database_that_is_down_is_not() {
		let (router, state) = app_state(&[]);
		let busy = Checked { up: false, tables: None, pool_busy: true, latency_ms: 2000.0 };
		let (status, body) = health_with(router.clone(), &state, busy).await;
		assert_eq!(status, StatusCode::OK, "{body}");
		assert_eq!(body["status"], "degraded");
		assert_eq!(body["checks"]["database"]["pool"]["busy"], true);
		assert_eq!(body["checks"]["database"]["status"], "unknown");

		let (router, state) = app_state(&[]);
		let down = Checked { up: false, tables: None, pool_busy: false, latency_ms: 2000.0 };
		let (status, body) = health_with(router, &state, down).await;
		assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
		assert_eq!(body["status"], "unhealthy");
		assert_eq!(body["checks"]["database"]["pool"]["busy"], false);
	}

	/// The check tells a pool whose connections are all held from a database that does not answer:
	/// the first waits for a connection that does not come, the second cannot make one.
	#[tokio::test]
	async fn the_check_tells_a_busy_pool_from_a_database_that_is_down() {
		let Some(pool) = crate::db::pool::database_pool(1).await else { return };
		let soon = || tokio::time::Instant::now() + std::time::Duration::from_millis(300);
		let held = pool.get().await.unwrap();
		assert!(matches!(probe_database(&pool, "public", soon()).await, Probe::PoolBusy));
		drop(held);
		assert!(matches!(probe_database(&pool, "public", soon()).await, Probe::Answered(_)));
		let unreachable = crate::db::unreachable_pool(1);
		assert!(matches!(probe_database(&unreachable, "public", soon()).await, Probe::Down));
	}

	/// Whether the connection that hears of changes is there is in `/health`, and a schema that
	/// cannot hear is degraded: nothing announces a change to it. Without hot reload nothing
	/// listens, by choice.
	#[tokio::test]
	async fn health_says_whether_the_schema_listener_is_listening() {
		let (router, state) = app_state(&[]);
		let (_, body) = health_with(router.clone(), &state, answered(0)).await;
		assert_eq!(body["checks"]["schema"]["listener"], "disabled", "{body}");
		assert_eq!(body["status"], "healthy");

		state.schema_state.hot_reload(Default::default());
		let (_, body) = health_with(router.clone(), &state, answered(0)).await;
		assert_eq!(body["checks"]["schema"]["listener"], "disconnected", "{body}");
		assert_eq!(body["status"], "degraded");

		state.schema_state.listening(true);
		let (_, body) = health_with(router, &state, answered(0)).await;
		assert_eq!(body["checks"]["schema"]["listener"], "listening", "{body}");
		assert_eq!(body["status"], "healthy");
	}

	/// With a replica the tables that are compared with the schema's are the primary's, where the
	/// schema is read: the replica's differ while it is behind.
	#[tokio::test]
	async fn the_tables_of_the_schema_are_counted_where_the_schema_is_read() {
		let Some(pool) = crate::db::pool::database_pool(1).await else { return };
		let (_, mut state) = app_state(&[]);
		state.pool = Arc::new(pool);
		state.schema_pool = state.pool.clone();
		let deadline = || tokio::time::Instant::now() + std::time::Duration::from_secs(2);
		// No replica: the count that was read is the one.
		let found = Probe::Answered(7);
		assert_eq!(tables_of_the_schema(&state, &found, deadline()).await, Some(7));
		assert_eq!(tables_of_the_schema(&state, &Probe::Down, deadline()).await, None);

		// A replica: the primary is asked, and the replica's count is not used. This primary
		// cannot be reached, so nothing is known.
		state.schema_pool = Arc::new(crate::db::unreachable_pool(1));
		assert_eq!(tables_of_the_schema(&state, &found, deadline()).await, None);
		// And this one answers, with the tables of a schema it does not have.
		state.schema_pool = Arc::new(crate::db::pool::database_pool(1).await.unwrap());
		assert_eq!(tables_of_the_schema(&state, &found, deadline()).await, Some(0));
	}

	/// A database with other tables than the schema was built from is stale, and nothing else will
	/// say so (a migration that sent no notification): `/health` has the schema reloaded.
	#[tokio::test]
	async fn a_table_count_that_differs_has_the_schema_reloaded() {
		let (router, state) = app_state(&[]);
		let dirty = Arc::new(tokio::sync::Notify::new());
		state.schema_state.hot_reload(dirty.clone());
		state.schema_state.listening(true);
		let (_, body) = health_with(router.clone(), &state, answered(0)).await;
		assert!(body["checks"]["schema"]["staleReason"].is_null(), "{body}");
		let waiting = tokio::time::timeout(std::time::Duration::from_millis(50), dirty.notified());
		assert!(waiting.await.is_err(), "a reload was asked for when nothing differs");

		let (router, state) = app_state(&[]);
		state.schema_state.hot_reload(dirty.clone());
		state.schema_state.listening(true);
		let (_, body) = health_with(router, &state, answered(7)).await;
		assert_eq!(body["checks"]["schema"]["status"], "stale", "{body}");
		assert!(body["checks"]["schema"]["staleReason"].as_str().unwrap().contains("7 tables"));
		let waiting = tokio::time::timeout(std::time::Duration::from_millis(500), dirty.notified());
		assert!(waiting.await.is_ok(), "no reload was asked for");
	}
}
