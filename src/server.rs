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
//! every other method on them is GraphQL like on any other path.

use std::sync::{
	Arc,
	atomic::{AtomicBool, AtomicUsize, Ordering},
};

use async_graphql::dynamic::Schema;
use async_graphql_axum::{GraphQLProtocol, GraphQLWebSocket};
use axum::{
	Router,
	extract::{FromRequestParts, MatchedPath, State, WebSocketUpgrade},
	http::{HeaderMap, HeaderValue, Method, StatusCode, header},
	middleware,
	response::{Html, IntoResponse, Json, Response},
	routing::any,
};
use tokio::sync::RwLock;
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
	pipeline::{
		apollo::{ApqCache, Ctx, Reply, run_http_query},
		request::{BODY_LIMIT, BodyError, parse_body, parse_query_string},
	},
};

/// Thread-safe shared reference to the live GraphQL schema, swapped atomically on hot reload.
pub type SharedSchema = Arc<RwLock<Schema>>;

/// Tracks schema reload state for health checks.
pub struct SchemaState {
	/// ISO 8601 timestamp of the last schema reload.
	pub last_reload_at: RwLock<String>,
	/// Number of tables in the current schema.
	pub table_count: RwLock<usize>,
	/// The schema name (for staleness checks).
	pub schema_name: String,
}

impl SchemaState {
	pub fn new(schema_name: String, table_count: usize) -> Self {
		Self {
			last_reload_at: RwLock::new(chrono::Utc::now().to_rfc3339()),
			table_count: RwLock::new(table_count),
			schema_name,
		}
	}

	pub async fn update(&self, table_count: usize) {
		*self.last_reload_at.write().await = chrono::Utc::now().to_rfc3339();
		*self.table_count.write().await = table_count;
	}
}

/// Shared state injected into every axum handler via [`axum::extract::State`].
#[derive(Clone)]
pub struct AppState {
	pub schema: SharedSchema,
	pub cfg: Arc<Config>,
	pub pool: Arc<deadpool_postgres::Pool>,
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

/// Construct the axum [`Router`] with all routes, middleware, and CORS headers.
pub fn build_router(state: AppState) -> Router {
	let cfg = state.cfg.clone();

	// Application routes — these are tracked by in-flight and metrics middleware. `/` and `/ws`
	// are named so that metrics get a route label; everything else falls through to GraphQL.
	let mut app_router = Router::new()
		.route("/", any(graphql_entry))
		.route("/ws", any(graphql_entry))
		.fallback(graphql_entry)
		.layer(middleware::from_fn(catch_panics));

	// In-flight request tracking middleware
	app_router =
		app_router.layer(middleware::from_fn_with_state(state.clone(), in_flight_middleware));

	// Metrics middleware — records request count and duration per method/path/status.
	// Must stay a `Router::layer` on the routes themselves: `MatchedPath` is only in
	// the request extensions once routing has happened.
	if cfg.metrics {
		app_router =
			app_router.layer(middleware::from_fn_with_state(state.clone(), metrics_middleware));
	}

	// App routes get info-level request tracing
	app_router = app_router.layer(
		TraceLayer::new_for_http()
			.make_span_with(|req: &axum::http::Request<_>| {
				let request_id = &uuid::Uuid::new_v4().to_string()[..8];
				tracing::info_span!("http",
					request_id = %request_id,
					method = %req.method(),
					path = %req.uri().path(),
				)
			})
			.on_response(
				|res: &axum::http::Response<_>,
				 latency: std::time::Duration,
				 _span: &tracing::Span| {
					info!(status = %res.status(), duration_ms = latency.as_millis(), "request");
				},
			),
	);

	// Infrastructure routes — excluded from in-flight tracking so health checks
	// don't delay graceful shutdown and don't inflate request metrics. They answer GET only;
	// other methods are GraphQL requests like anywhere else.
	let mut infra_router = Router::new().route("/health", any(health_or_graphql));

	if cfg.metrics {
		infra_router = infra_router.route("/metrics", any(metrics_or_graphql));
	}
	let infra_router = infra_router.layer(middleware::from_fn(catch_panics));

	// Infra routes get trace-level request tracing
	let infra_router = infra_router.layer(
		TraceLayer::new_for_http()
			.make_span_with(|req: &axum::http::Request<_>| {
				let request_id = &uuid::Uuid::new_v4().to_string()[..8];
				tracing::trace_span!("http",
					request_id = %request_id,
					method = %req.method(),
					path = %req.uri().path(),
				)
			})
			.on_response(
				|res: &axum::http::Response<_>,
				 latency: std::time::Duration,
				 _span: &tracing::Span| {
					trace!(status = %res.status(), duration_ms = latency.as_millis(), "request");
				},
			),
	);

	Router::new()
		.merge(infra_router)
		.merge(app_router)
		.layer(middleware::from_fn(vary_accept_encoding))
		.layer(CompressionLayer::new().no_zstd().compress_when(CompressWhat))
		.with_state(state)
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
		let protocol = GraphQLProtocol::from_request_parts(&mut parts, &state).await;
		return match (WebSocketUpgrade::from_request_parts(&mut parts, &state).await, protocol) {
			(Ok(ws), Ok(protocol)) => graphql_ws(state, ws, protocol).await,
			(Err(rejection), _) => rejection.into_response(),
			(_, Err(rejection)) => rejection.into_response(),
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
	let Some(bytes) = read_limited(body, cap).await else {
		return early(Reply::raw_json(413, BodyError::too_large().body()));
	};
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

async fn graphql_ws(state: AppState, ws: WebSocketUpgrade, protocol: GraphQLProtocol) -> Response {
	let schema: Schema = state.schema.read().await.clone();
	let data = crate::schema::subscriptions::session_data(&state.cfg, &state.pool);
	ws.protocols(["graphql-transport-ws", "graphql-ws"])
		.on_upgrade(move |stream| async move {
			metrics::gauge!(crate::metrics::WEBSOCKET_CONNECTIONS_ACTIVE).increment(1.0);
			GraphQLWebSocket::new(stream, schema, protocol).with_data(data).serve().await;
			metrics::gauge!(crate::metrics::WEBSOCKET_CONNECTIONS_ACTIVE).decrement(1.0);
		})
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

	// Check schema staleness state (no DB needed)
	let schema_state = &state.schema_state;
	let last_reload = schema_state.last_reload_at.read().await.clone();
	let table_count = *schema_state.table_count.read().await;

	// Single DB round-trip: connectivity check + schema staleness detection
	let db_start = std::time::Instant::now();
	let (db_ok, schema_status) =
		match tokio::time::timeout(std::time::Duration::from_secs(2), async {
			let client = state.pool.get().await.map_err(|_| ())?;
			// Count the same set of tables the schema was built from. Counting
			// every table would never match: introspection leaves out SubQuery's
			// internal tables.
			crate::introspection::count_tables(&client, &schema_state.schema_name)
				.await
				.map_err(|_| ())
		})
		.await
		{
			Ok(Ok(current_count)) => {
				let status = if current_count == table_count { "current" } else { "stale" };
				(true, status)
			},
			_ => (false, "unknown"),
		};
	let db_latency_ms = db_start.elapsed().as_secs_f64() * 1000.0;

	let overall_status = if !db_ok {
		"unhealthy"
	} else if schema_status == "stale" {
		"degraded"
	} else {
		"healthy"
	};

	let http_status = if db_ok { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };

	let body = serde_json::json!({
		"status": overall_status,
		"checks": {
			"database": {
				"status": if db_ok { "up" } else { "down" },
				"latencyMs": (db_latency_ms * 100.0).round() / 100.0,
				"pool": {
					"size": pool_status.size,
					"available": pool_status.available,
					"maxSize": pool_status.max_size,
				}
			},
			"schema": {
				"status": schema_status,
				"lastReloadAt": last_reload,
				"tableCount": table_count,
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

/// Middleware to track in-flight requests.
async fn in_flight_middleware(
	State(state): State<AppState>,
	req: axum::extract::Request,
	next: middleware::Next,
) -> Response {
	let count = state.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
	crate::metrics::set_in_flight_requests(count);
	let response = next.run(req).await;
	let count = state.in_flight.fetch_sub(1, Ordering::Relaxed) - 1;
	crate::metrics::set_in_flight_requests(count);
	response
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
		use async_graphql::dynamic::{Field, FieldFuture, FieldValue, Object, TypeRef};

		let args = ["omnihedron", "--name", "t"].into_iter().chain(flags.iter().copied());
		let crate::config::Cli::Serve(cfg) = crate::config::Cli::try_parse_from(args).unwrap()
		else {
			panic!("a server command line");
		};
		let ok = Field::new("ok", TypeRef::named(TypeRef::INT), |_| {
			FieldFuture::new(async { Ok(Some(FieldValue::value(1))) })
		});
		let schema = Schema::build("Query", None, None)
			.register(Object::new("Query").field(ok))
			.extension(crate::pipeline::ext::PipelineExtension)
			.finish()
			.unwrap();
		build_router(AppState {
			schema: Arc::new(RwLock::new(schema)),
			cfg: Arc::new(*cfg),
			pool: Arc::new(crate::db::unreachable_pool(10)),
			metrics_handle: None,
			schema_state: Arc::new(SchemaState::new("t".into(), 0)),
			shutting_down: Default::default(),
			in_flight: Default::default(),
			apq: Default::default(),
		})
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
			let method = metrics_method_label(req.method());
			let path = metrics_path_label(&req);
			let mut res = next.run(req).await;
			res.headers_mut().insert("x-method", method.parse().unwrap());
			res.headers_mut().insert("x-path", path.parse().unwrap());
			res
		}

		let app = Router::new()
			.route("/", any(|| async { "ok" }))
			.route("/ws", any(|| async { "ok" }))
			.fallback(|| async { "ok" })
			.layer(middleware::from_fn(expose_labels));
		let infra = Router::new().route("/health", any(|| async { "ok" }));
		Router::new().merge(infra).merge(app).layer(CompressionLayer::new())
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

	#[tokio::test]
	async fn infra_routes_are_not_instrumented() {
		let (status, method, path) = labels("GET", "/health").await;
		assert_eq!(status, StatusCode::OK);
		assert_eq!((method, path), (None, None));
	}
}
