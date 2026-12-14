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

//! WebSockets: what a socket may hold, and how one is served. They are served on `/` and `/ws` when
//! `--subscription` is set, for `graphql-transport-ws` and `graphql-ws`.
//!
//! A socket runs any operation, as the TypeScript service's `graphql-ws` server does, queries
//! included, and each goes through [`prepare`] and is bounded like an HTTP request: the checks
//! of the document and of the limits are the same code, and a query has the same deadline and the
//! same bound on its statements ([`SocketExecutor`]). A subscription has no end, so what it asks of
//! the database is bounded for each event.
//!
//! What a client can make the service hold is bounded, and the socket is closed, with a code that
//! says why, when a bound is passed:
//!
//! | close code | when |
//! |---|---|
//! | 1001 | the server is shutting down, within `--shutdown-timeout` |
//! | 1009 | a message is larger than a request body can be |
//! | 1012 | the schema was reloaded: a client that connects again gets the new one |
//! | 1013 | a subscriber fell behind by more than [`BACKLOG`](crate::db::notifier::BACKLOG) events |
//! | 4408 | no `connection_init` within [`Policy::init`], or nothing came from the client, not even an answer to a ping, for [`Policy::idle`] |
//! | 4429 | the client went on sending operations past [`Policy::operations`], [`Policy::operations`] times in a row |
//!
//! Past [`Policy::operations`] operations on one socket the operation is refused, not the socket
//! (until the client keeps at it), and past [`Config::max_sockets`] sockets the upgrade is refused
//! with 503. A query is counted among the requests in flight, as one over HTTP is, and over their
//! bound it is refused with an error on the operation. Sockets are counted beside them: a socket
//! that waits for events holds no connection of the pool, and a subscription's statements wait at
//! a gate so that at most half of the pool is theirs.

use std::{
	pin::pin,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
	},
	time::Duration,
};

use async_graphql::{
	Data, Executor, Request, Response, ServerError,
	dynamic::Schema,
	http::{WebSocket as Protocol, WebSocketProtocols as Protocols, WsMessage},
	parser::types::OperationType,
};
use axum::{
	extract::ws::{CloseFrame, Message, WebSocket},
	http::header,
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt, future, stream::BoxStream};
use serde_json::Value as Json;
use tokio::{
	sync::{Semaphore, watch},
	time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::{
	config::Config,
	db::{RequestClient, notifier::BACKLOG},
	pipeline::{
		apollo::{Prepared, deadline_error, prepare, with_database},
		ext::RequestState,
	},
	resolvers::dataloader::StatementLoader,
	server::{InFlight, in_flight_message},
};

/// What one socket may hold, and how long it may be silent.
#[derive(Clone, Copy, Debug)]
pub struct Policy {
	/// Operations that run or subscribe on one socket at once. A page of a client application
	/// opens a handful; a client that opens more than this is not one of them. A client that goes
	/// on sending operations when this many have been refused in a row is closed.
	pub operations: usize,
	/// How long a socket may take to say `connection_init`. A client that opens a socket and does
	/// not speak holds a place among the sockets, and pings are answered by the connection and not
	/// by the client.
	pub init: Duration,
	/// How often the server pings a socket.
	pub ping: Duration,
	/// How long nothing may arrive from a client, a pong included, before it is closed. A client
	/// that is there answers every ping, whatever it does or does not say itself, so this does not
	/// close a subscription that is quiet, and it frees the socket of a client that is gone
	/// without a word.
	pub idle: Duration,
}

impl Policy {
	pub const DEFAULT: Policy = Policy {
		operations: 20,
		init: Duration::from_secs(10),
		ping: Duration::from_secs(30),
		idle: Duration::from_secs(90),
	};
}

/// How long the server waits for the client's answer to a close, so that the close frame is read
/// and not lost to a reset when the connection is dropped on unread data.
const CLOSE_WAIT: Duration = Duration::from_secs(2);

/// What the sockets of the process share: how many there are, the signal that ends them all, and
/// the gate at which what their subscriptions ask of the database waits.
pub struct Sockets {
	open: AtomicUsize,
	limit: usize,
	closing: CancellationToken,
	gate: Arc<Semaphore>,
	policy: Policy,
}

impl Sockets {
	pub fn new(cfg: &Config) -> Self {
		Self::with(cfg, Policy::DEFAULT)
	}

	pub fn with(cfg: &Config, policy: Policy) -> Self {
		Self {
			open: AtomicUsize::new(0),
			limit: cfg.max_sockets(),
			closing: CancellationToken::new(),
			// The other half of the pool is for requests, which a burst of events must not take.
			gate: Arc::new(Semaphore::new((cfg.max_connection / 2).max(1))),
			policy,
		}
	}

	/// A place for one more socket, or `None` when there are as many as there may be, or the
	/// server is shutting down.
	pub fn admit(self: &Arc<Self>) -> Option<Admission> {
		if self.closing.is_cancelled() {
			return None;
		}
		self.open
			.fetch_update(Ordering::AcqRel, Ordering::Acquire, |open| {
				(open < self.limit).then_some(open + 1)
			})
			.ok()?;
		metrics::gauge!(crate::metrics::WEBSOCKET_CONNECTIONS_ACTIVE).increment(1.0);
		Some(Admission(self.clone()))
	}

	/// Ask every socket to close, with a close frame. [`Self::open`] says when they have.
	pub fn close(&self) {
		self.closing.cancel();
	}

	/// How many sockets are open.
	pub fn open(&self) -> usize {
		self.open.load(Ordering::Acquire)
	}

	pub fn limit(&self) -> usize {
		self.limit
	}
}

/// A place among the open sockets, held until the socket is gone.
pub struct Admission(Arc<Sockets>);

impl Drop for Admission {
	fn drop(&mut self) {
		self.0.open.fetch_sub(1, Ordering::AcqRel);
		metrics::gauge!(crate::metrics::WEBSOCKET_CONNECTIONS_ACTIVE).decrement(1.0);
	}
}

/// What one socket shares with its operations.
#[derive(Default)]
pub struct Socket {
	/// Operations that are running or subscribed.
	live: AtomicUsize,
	/// Operations refused for the bound since the last one that was not.
	refused: AtomicUsize,
	/// Cancelled when a subscriber on this socket fell behind: the socket is closed.
	behind: CancellationToken,
	/// Cancelled when the client goes on sending operations past the bound: the socket is closed.
	flooded: CancellationToken,
}

impl Socket {
	/// A subscriber fell behind by `missed` events: it is not keeping up, and the socket is closed
	/// so that its client connects again and reads what it needs, rather than go on without them.
	/// The first says so: the others on the socket fell behind with it.
	pub fn fell_behind(&self, missed: u64) {
		if !self.behind.is_cancelled() {
			warn!(missed, "A subscriber fell behind and its socket is closed");
		}
		self.behind.cancel();
	}

	#[cfg(test)]
	pub fn is_behind(&self) -> bool {
		self.behind.is_cancelled()
	}

	fn claim(self: &Arc<Self>, most: usize) -> Option<Slot> {
		let claimed = self
			.live
			.fetch_update(Ordering::AcqRel, Ordering::Acquire, |live| {
				(live < most).then_some(live + 1)
			})
			.ok();
		match claimed {
			Some(_) => {
				self.refused.store(0, Ordering::Relaxed);
				Some(Slot(self.clone()))
			},
			None => {
				// Each refusal is an answer the protocol queues, and a client that does not stop
				// asking is not one that waits for the answer: the socket is closed.
				if self.refused.fetch_add(1, Ordering::Relaxed) + 1 >= most {
					self.flooded.cancel();
				}
				None
			},
		}
	}
}

/// The place of an operation on its socket, held until the operation ends.
struct Slot(Arc<Socket>);

impl Drop for Slot {
	fn drop(&mut self) {
		self.0.live.fetch_sub(1, Ordering::AcqRel);
	}
}

/// The protocol that was answered in the header, which is the one the socket speaks: the upgrade
/// picks the first of the server's list that the client names, and the client's own order is not
/// what decides.
pub fn selected(selected: Option<&header::HeaderValue>) -> Option<Protocols> {
	selected?.to_str().ok()?.parse().ok()
}

/// Runs the operations of one socket: it is what the protocol hands each one to.
#[derive(Clone)]
pub struct SocketExecutor {
	schema: Schema,
	cfg: Arc<Config>,
	pool: Arc<deadpool_postgres::Pool>,
	sockets: Arc<Sockets>,
	/// The requests in flight, which HTTP counts on too: a query is one.
	in_flight: Arc<AtomicUsize>,
	socket: Arc<Socket>,
}

impl SocketExecutor {
	/// The executor of a socket that is served the `schema` of now.
	pub fn new(
		schema: Schema,
		cfg: Arc<Config>,
		pool: Arc<deadpool_postgres::Pool>,
		sockets: Arc<Sockets>,
		in_flight: Arc<AtomicUsize>,
	) -> Self {
		Self { schema, cfg, pool, sockets, in_flight, socket: Arc::default() }
	}

	fn run(&self, request: Request) -> BoxStream<'static, Response> {
		let refused = |errors: Vec<ServerError>| {
			futures_util::stream::once(future::ready(Response::from_errors(errors))).boxed()
		};
		let most = self.sockets.policy.operations;
		let Some(slot) = self.socket.claim(most) else {
			return refused(vec![ServerError::new(
				format!(
					"The socket has {most} operations running, the most it takes. Complete one \
					 before you start another."
				),
				None,
			)]);
		};
		let Request { query, operation_name, variables, .. } = request;
		let name = operation_name.map(Json::String);
		let variables = variables.into_value().into_json().ok();
		let prepared =
			match prepare(&self.schema, &self.cfg, &query, name.as_ref(), variables.as_ref()) {
				Ok(prepared) => prepared,
				Err(errors) => return refused(errors),
			};
		match prepared.operation {
			Some(OperationType::Subscription) => self.subscribe(prepared, slot),
			_ => self.once(prepared, slot),
		}
	}

	/// A query is what it is over HTTP: a request in flight, with one connection for all of it, a
	/// bound on its statements, and a deadline. Over the bound on requests in flight it is
	/// refused, with an error on the operation: sockets are no way round it, and each query on one
	/// holds its document and its place in the queue for a pool connection until its deadline.
	fn once(&self, prepared: Prepared, slot: Slot) -> BoxStream<'static, Response> {
		let (counted, count) = InFlight::enter(&self.in_flight);
		let limit = self.cfg.max_in_flight();
		if count > limit {
			let error = ServerError::new(in_flight_message(limit), None);
			return futures_util::stream::once(future::ready(Response::from_errors(vec![error])))
				.boxed();
		}
		let Prepared { request, state, .. } = prepared;
		let request = with_database(request, &self.pool, self.cfg.query_explain, Arc::default());
		let (schema, cfg) = (self.schema.clone(), self.cfg.clone());
		let deadline = Instant::now() + cfg.request_deadline();
		futures_util::stream::once(async move {
			let _held = (slot, counted);
			match tokio::time::timeout_at(deadline, schema.execute(request)).await {
				Ok(response) => with_field_errors(response, &state),
				Err(_) => Response::from_errors(vec![deadline_error(&cfg)]),
			}
		})
		.boxed()
	}

	/// A subscription reads the database for each event. Holding a connection for as long as it
	/// lasts is not possible, so each statement takes one and gives it back, after waiting at the
	/// gate that keeps half of the pool for requests, and the statements an event may run are
	/// bounded like a request's: the count starts again with the next event.
	fn subscribe(&self, prepared: Prepared, slot: Slot) -> BoxStream<'static, Response> {
		let Prepared { request, state, .. } = prepared;
		let client = Arc::new(RequestClient::pooled(
			(*self.pool).clone(),
			self.sockets.gate.clone(),
			self.cfg.query_explain,
			self.cfg.request_deadline(),
		));
		let loader = StatementLoader::dataloader(client.clone());
		// What one event reads is not what the next should.
		loader.enable_all_cache(false);
		// Held by the stream, so that a subscription that is dropped (the client unsubscribed or
		// left) stops the statements that the loader still has to run for its last event.
		let cancel = client.cancel_on_drop();
		let request = request.data(loader).data(client.clone()).data(self.socket.clone());
		self.schema
			.execute_stream_with_session_data(request, Arc::default())
			.map(move |response| {
				let _held = (&slot, &cancel);
				client.reset();
				with_field_errors(response, &state)
			})
			.boxed()
	}
}

/// The response, with the errors of the fields that were nulled in it. The engine builds the
/// response of an event, and of a query, without them.
fn with_field_errors(mut response: Response, state: &RequestState) -> Response {
	response.errors.extend(state.take_field_errors());
	response
}

impl Executor for SocketExecutor {
	async fn execute(&self, request: Request) -> Response {
		self.run(request).next().await.unwrap_or_default()
	}

	fn execute_stream(
		&self,
		request: Request,
		_session_data: Option<Arc<Data>>,
	) -> BoxStream<'static, Response> {
		self.run(request)
	}
}

/// Most bytes a close frame's reason may have: a control frame holds 125, and the code is two.
/// tungstenite does not check, and a longer reason makes a frame that no client can read.
const MAX_CLOSE_REASON: usize = 123;

/// `reason`, cut to what a close frame holds, at a character.
fn close_reason(reason: &str) -> String {
	let mut end = reason.len().min(MAX_CLOSE_REASON);
	while !reason.is_char_boundary(end) {
		end -= 1;
	}
	reason[..end].to_string()
}

/// Whether the message the protocol sends is the answer to `connection_init`.
fn is_connection_ack(text: &str) -> bool {
	serde_json::from_str::<Json>(text).is_ok_and(|message| message["type"] == "connection_ack")
}

/// Whether the error of reading a frame is a message or a frame over the limit.
fn is_too_large(error: &axum::Error) -> bool {
	error.to_string().starts_with("Space limit exceeded")
}

/// Serve a socket until it ends, and close it with a frame that says why when the server ends it.
///
/// `reloads` changes when the schema is reloaded, which ends the socket: the schema it was given is
/// the one that was current when it connected.
pub async fn serve(
	socket: WebSocket,
	protocol: Protocols,
	executor: SocketExecutor,
	_admission: Admission,
	mut reloads: watch::Receiver<u64>,
) {
	let sockets = executor.sockets.clone();
	let (behind, flooded) = (executor.socket.behind.clone(), executor.socket.flooded.clone());
	let policy = sockets.policy;
	let (mut sink, mut stream) = socket.split();
	let (started, heard, too_large) = (Instant::now(), AtomicU64::new(0), AtomicBool::new(false));

	let close = {
		// Anything a client sends is a sign of life, a pong to a ping included, and only text and
		// binary frames are for the protocol.
		let input = (&mut stream)
			.take_while(|frame| {
				future::ready(match frame {
					Ok(Message::Close(_)) => false,
					Ok(_) => {
						heard.store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
						true
					},
					Err(error) => {
						too_large.store(is_too_large(error), Ordering::Relaxed);
						false
					},
				})
			})
			.filter_map(|frame| {
				future::ready(match frame {
					Ok(Message::Text(text)) => Some(Bytes::from(text)),
					Ok(Message::Binary(bytes)) => Some(bytes),
					_ => None,
				})
			});
		let mut protocol = pin!(Protocol::new(executor, input, protocol));
		let mut ping = tokio::time::interval_at(Instant::now() + policy.ping, policy.ping);
		ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
		// The client has until then to say `connection_init`, which the answer to is
		// `connection_ack`; a client that does not speak is not told apart from one that is slow
		// by the pings, which the connection answers.
		let (mut initialised, init_by) = (false, Instant::now() + policy.init);
		loop {
			tokio::select! {
				biased;
				() = sockets.closing.cancelled() =>
					break Some((1001, "The server is shutting down.".to_string())),
				Ok(()) = reloads.changed() => break Some((
					1012,
					"The schema was reloaded. Connect again to read the new one.".to_string(),
				)),
				() = behind.cancelled() => break Some((
					1013,
					format!(
						"A subscriber fell more than {BACKLOG} events behind. Connect again, and \
						 read what you need from a query."
					),
				)),
				() = flooded.cancelled() => break Some((
					4429,
					format!(
						"Too many operations: {} are running, the most a socket takes, and more kept \
						 coming.",
						policy.operations
					),
				)),
				() = tokio::time::sleep_until(init_by), if !initialised => break Some((
					4408,
					format!("No connection_init came within {:?}.", policy.init),
				)),
				_ = ping.tick() => {
					let heard = Duration::from_millis(heard.load(Ordering::Relaxed));
					if started.elapsed().saturating_sub(heard) >= policy.idle {
						break Some((
							4408,
							format!("Nothing came from the client for {:?}.", policy.idle),
						));
					}
					if sink.send(Message::Ping(Bytes::new())).await.is_err() {
						break None;
					}
				},
				message = protocol.next() => match message {
					Some(WsMessage::Text(text)) => {
						initialised = initialised || is_connection_ack(&text);
						if sink.send(Message::Text(text.into())).await.is_err() {
							break None;
						}
					},
					Some(WsMessage::Close(code, reason)) => break Some((code, reason)),
					None => break too_large.load(Ordering::Relaxed).then(|| (
						1009,
						"The message is larger than a request may be.".to_string(),
					)),
				},
			}
		}
	};

	if let Some((code, reason)) = close {
		// Escaped: a reason that is not the service's own holds what the client sent.
		debug!(code, reason = ?reason, "Closing a socket");
		let frame = CloseFrame { code, reason: close_reason(&reason).into() };
		if sink.send(Message::Close(Some(frame))).await.is_ok() {
			let _ = tokio::time::timeout(CLOSE_WAIT, async {
				while let Some(Ok(_)) = stream.next().await {}
			})
			.await;
		}
	}
	let _ = sink.close().await;
}

#[cfg(test)]
mod tests {

	use async_graphql::dynamic::{
		Field, FieldFuture, FieldValue, InputValue, Object, Subscription, SubscriptionField,
		SubscriptionFieldFuture, TypeRef,
	};
	use serde_json::json;
	use tokio::{net::TcpStream, sync::oneshot, task::JoinHandle};
	use tokio_tungstenite::{
		MaybeTlsStream, WebSocketStream,
		tungstenite::{self, client::IntoClientRequest},
	};

	use super::*;
	use crate::{
		accept,
		hot_reload::SchemaState,
		pipeline::ext::PipelineExtension,
		server::{AppState, build_router},
	};

	type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

	/// `Query { ok hang a { b { c v } } }` and `Subscription { ticks lag }`: `ok` answers, `hang`
	/// never does, `ticks` counts for ever and `lag` says that its subscriber fell behind.
	fn stub_schema() -> Schema {
		let int = || TypeRef::named(TypeRef::INT);
		let nested = Object::new("A")
			.field(Field::new("v", int(), |_| {
				FieldFuture::new(async { Ok(Some(FieldValue::value(1))) })
			}))
			.field(Field::new("b", TypeRef::named("A"), |_| {
				FieldFuture::new(async { Ok(Some(FieldValue::NULL)) })
			}));
		let query = Object::new("Query")
			.field(Field::new("ok", int(), |_| {
				FieldFuture::new(async { Ok(Some(FieldValue::value(1))) })
			}))
			.field(Field::new("hang", int(), |_| {
				FieldFuture::new(async {
					std::future::pending::<()>().await;
					Ok(None::<FieldValue>)
				})
			}))
			.field(Field::new("a", TypeRef::named("A"), |_| {
				FieldFuture::new(async { Ok(Some(FieldValue::NULL)) })
			}))
			.field(
				Field::new("echo", int(), |ctx| {
					FieldFuture::new(async move {
						let n = ctx.args.try_get("n")?.i64()?;
						Ok(Some(FieldValue::value(n)))
					})
				})
				.argument(InputValue::new("n", TypeRef::named_nn(TypeRef::INT))),
			);
		let ticks = SubscriptionField::new("ticks", int(), |_| {
			SubscriptionFieldFuture::new(async {
				let counter = futures_util::stream::unfold(0, |n| async move {
					tokio::time::sleep(Duration::from_millis(20)).await;
					Some((Ok(FieldValue::value(n)), n + 1))
				});
				Ok(counter)
			})
		});
		let lag = SubscriptionField::new("lag", int(), |ctx| {
			SubscriptionFieldFuture::new(async move {
				let socket = ctx.data::<Arc<Socket>>()?.clone();
				Ok(futures_util::stream::once(async move {
					socket.fell_behind(7);
					std::future::pending::<async_graphql::Result<FieldValue<'static>>>().await
				}))
			})
		});
		Schema::build("Query", None, Some("Subscription"))
			.register(query)
			.register(nested)
			.register(Subscription::new("Subscription").field(ticks).field(lag))
			.extension(PipelineExtension)
			.limit_recursive_depth(crate::validation::guard::MAX_RECURSION_DEPTH)
			.finish()
			.unwrap()
	}

	fn config(flags: &[&str]) -> Config {
		let args = ["omnihedron", "--name", "t", "--subscription"]
			.into_iter()
			.chain(flags.iter().copied());
		let crate::config::Cli::Serve(cfg) = crate::config::Cli::try_parse_from(args).unwrap()
		else {
			panic!("a server command line");
		};
		*cfg
	}

	/// The service on a port of its own, as `main` runs it, over `schema`.
	struct Server {
		addr: std::net::SocketAddr,
		state: AppState,
		stop: Option<oneshot::Sender<()>>,
		task: JoinHandle<()>,
	}

	impl Server {
		async fn start(
			schema: Schema,
			cfg: Config,
			pool: Arc<deadpool_postgres::Pool>,
			policy: Policy,
		) -> Self {
			let sockets = Sockets::with(&cfg, policy);
			Self::with_sockets(schema, cfg, pool, sockets).await
		}

		async fn with_sockets(
			schema: Schema,
			cfg: Config,
			pool: Arc<deadpool_postgres::Pool>,
			sockets: Sockets,
		) -> Self {
			let cfg = Arc::new(cfg);
			let state = AppState {
				schema: Arc::new(tokio::sync::RwLock::new(schema)),
				cfg: cfg.clone(),
				schema_pool: pool.clone(),
				pool,
				metrics_handle: None,
				schema_state: Arc::new(SchemaState::new("t".into(), 0)),
				shutting_down: Default::default(),
				in_flight: Default::default(),
				apq: Default::default(),
				database_check: Default::default(),
				sockets: Arc::new(sockets),
			};
			let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
			let addr = listener.local_addr().unwrap();
			let (stop, stopped) = oneshot::channel();
			let task = tokio::spawn(accept::serve(
				listener,
				build_router(state.clone()),
				async {
					let _ = stopped.await;
				},
				accept::Timeouts::DEFAULT,
			));
			Self { addr, state, stop: Some(stop), task }
		}

		/// A server over the stub schema with no database, and `flags`.
		async fn stub(flags: &[&str], policy: Policy) -> Self {
			let pool = Arc::new(crate::db::unreachable_pool(10));
			Self::start(stub_schema(), config(flags), pool, policy).await
		}

		/// A socket that has said `connection_init` and been acknowledged.
		async fn connect(&self) -> Result<Client, tungstenite::Error> {
			let mut request = format!("ws://{}/", self.addr).into_client_request()?;
			request
				.headers_mut()
				.insert("Sec-WebSocket-Protocol", "graphql-transport-ws".parse().unwrap());
			let (mut client, _) = tokio_tungstenite::connect_async(request).await?;
			send(&mut client, json!({ "type": "connection_init" })).await;
			assert_eq!(next(&mut client).await["type"], "connection_ack");
			Ok(client)
		}

		async fn stop(mut self) {
			let _ = self.stop.take().unwrap().send(());
			let _ = tokio::time::timeout(Duration::from_secs(10), self.task).await;
		}
	}

	async fn send(client: &mut Client, message: serde_json::Value) {
		client.send(tungstenite::Message::text(message.to_string())).await.unwrap();
	}

	/// The next message of the protocol, within ten seconds; pings are answered by the client and
	/// not shown.
	async fn next(client: &mut Client) -> serde_json::Value {
		loop {
			match frame(client).await {
				tungstenite::Message::Text(text) => return serde_json::from_str(&text).unwrap(),
				tungstenite::Message::Close(frame) => panic!("closed: {frame:?}"),
				_ => {},
			}
		}
	}

	async fn frame(client: &mut Client) -> tungstenite::Message {
		tokio::time::timeout(Duration::from_secs(10), client.next())
			.await
			.expect("a message within ten seconds")
			.expect("the socket is open")
			.expect("a message")
	}

	/// The code and reason of the close frame that ends the socket, within ten seconds.
	async fn closed(client: &mut Client) -> (u16, String) {
		loop {
			match tokio::time::timeout(Duration::from_secs(10), client.next())
				.await
				.expect("a close within ten seconds")
			{
				Some(Ok(tungstenite::Message::Close(Some(frame)))) =>
					return (u16::from(frame.code), frame.reason.to_string()),
				Some(Ok(tungstenite::Message::Close(None))) => panic!("a close with no code"),
				Some(Ok(_)) => {},
				other => panic!("the socket ended with no close frame: {other:?}"),
			}
		}
	}

	async fn subscribe(client: &mut Client, id: &str, query: &str) {
		let payload = json!({ "query": query });
		send(client, json!({ "type": "subscribe", "id": id, "payload": payload })).await;
	}

	/// Run `query` on the socket and read its one answer: the `next` message and the `complete`.
	async fn query(client: &mut Client, query: &str) -> serde_json::Value {
		subscribe(client, "q", query).await;
		let answer = next(client).await;
		assert_eq!(answer["type"], "next", "{answer}");
		assert_eq!(next(client).await["type"], "complete");
		answer["payload"].clone()
	}

	/// What the HTTP service says to the same document.
	async fn http(server: &Server, query: &str) -> serde_json::Value {
		use tower::ServiceExt;
		let request = axum::http::Request::builder()
			.method("POST")
			.uri("/")
			.header("content-type", "application/json")
			.body(axum::body::Body::from(json!({ "query": query }).to_string()))
			.unwrap();
		let response = build_router(server.state.clone()).oneshot(request).await.unwrap();
		let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
		serde_json::from_slice(&body).unwrap()
	}

	fn deeply(depth: usize) -> String {
		format!("{{ ok(x: {}{}) }}", "[".repeat(depth), "]".repeat(depth))
	}

	fn fragment_bomb() -> String {
		let mut query = String::from("{ ...F0 }");
		for i in 0..60 {
			query.push_str(&format!(" fragment F{i} on Query {{ ...F{} ...F{} }}", i + 1, i + 1));
		}
		query.push_str(" fragment F60 on Query { ...Nope }");
		query
	}

	/// What the HTTP path refuses, a socket refuses in the same words: the document is checked by
	/// the same code, and an operation of any kind is, which the TypeScript service's `graphql-ws`
	/// server does not do at all.
	#[tokio::test]
	async fn what_http_refuses_a_socket_refuses_the_same_way() {
		let flags = ["--query-depth-limit", "2", "--query-alias-limit", "1"];
		let mut cfg = config(&flags);
		cfg.production = true;
		let pool = Arc::new(crate::db::unreachable_pool(10));
		let server = Server::start(stub_schema(), cfg, pool, Policy::DEFAULT).await;
		let mut client = server.connect().await.unwrap();
		let refused = [
			("nesting", deeply(crate::validation::guard::MAX_NESTING + 1)),
			("fragments", fragment_bomb()),
			("depth", "{ a { b { b { v } } } }".to_string()),
			("aliases", "{ x: ok y: ok }".to_string()),
			("introspection", "{ __schema { queryType { name } } }".to_string()),
			("variables", "query($n: Int!) { echo(n: $n) }".to_string()),
			("syntax", "{ ok".to_string()),
		];
		for (what, document) in refused {
			let over_http = http(&server, &document).await;
			let over_socket = query(&mut client, &document).await;
			let (a, b) = (&over_http["errors"][0], &over_socket["errors"][0]);
			assert!(a["message"].is_string(), "{what}: HTTP did not refuse it: {over_http}");
			assert_eq!(a["message"], b["message"], "{what}: {over_http} / {over_socket}");
			assert_eq!(a["extensions"]["code"], b["extensions"]["code"], "{what}");
			assert!(over_socket["data"].is_null(), "{what}: {over_socket}");
		}
		// A query is answered, over the socket as over HTTP.
		let answer = query(&mut client, "{ ok }").await;
		assert_eq!(answer, json!({ "data": { "ok": 1 } }));
		drop(client);
		server.stop().await;
	}

	/// A query over a socket has the deadline of a request.
	#[tokio::test]
	async fn a_query_on_a_socket_has_the_deadline_of_a_request() {
		let server = Server::stub(&["--query-timeout", "100"], Policy::DEFAULT).await;
		let mut client = server.connect().await.unwrap();
		let started = tokio::time::Instant::now();
		let answer = query(&mut client, "{ hang }").await;
		let message = answer["errors"][0]["message"].as_str().unwrap();
		assert!(message.contains("did not finish within 300 ms"), "{answer}");
		assert!(started.elapsed() < Duration::from_secs(5));
		// The socket serves the next.
		assert_eq!(query(&mut client, "{ ok }").await["data"]["ok"], 1);
		drop(client);
		server.stop().await;
	}

	/// The size of a message is what a request body may be: one that size is read, and a longer
	/// one closes the socket with 1009.
	#[tokio::test]
	async fn a_message_over_the_limit_closes_the_socket_with_1009() {
		let server = Server::stub(&[], Policy::DEFAULT).await;
		let message = |padding: usize| {
			let payload = json!({ "query": format!("{{ ok }} #{}", "x".repeat(padding)) });
			json!({ "type": "subscribe", "id": "1", "payload": payload }).to_string()
		};
		let limit = crate::pipeline::request::BODY_LIMIT;
		let at_the_limit = message(limit - message(0).len());
		assert_eq!(at_the_limit.len(), limit);
		let mut client = server.connect().await.unwrap();
		client.send(tungstenite::Message::text(at_the_limit)).await.unwrap();
		assert_eq!(next(&mut client).await["payload"]["data"]["ok"], 1);

		let mut client = server.connect().await.unwrap();
		let _ = client
			.send(tungstenite::Message::text(message(limit - message(0).len() + 1)))
			.await;
		let (code, reason) = closed(&mut client).await;
		assert_eq!(code, 1009, "{reason}");
		drop(client);
		server.stop().await;
	}

	/// A socket holds so many operations at once, and an operation over that is refused with the
	/// bound named, not the socket.
	#[tokio::test]
	async fn a_socket_holds_a_bounded_number_of_operations() {
		let policy = Policy { operations: 3, ..Policy::DEFAULT };
		let server = Server::stub(&[], policy).await;
		let mut client = server.connect().await.unwrap();
		for id in ["1", "2", "3"] {
			subscribe(&mut client, id, "subscription { ticks }").await;
		}
		subscribe(&mut client, "4", "subscription { ticks }").await;
		// Events of the first three come in as they like; what is said of the fourth is the point.
		let refusal = loop {
			let message = next(&mut client).await;
			if message["id"] == "4" {
				break message;
			}
		};
		assert_eq!(refusal["type"], "next");
		let text = refusal["payload"]["errors"][0]["message"].as_str().unwrap();
		assert!(text.contains("3 operations running, the most it takes"), "{refusal}");
		// Completing one makes room, and the socket is still open.
		send(&mut client, json!({ "type": "complete", "id": "1" })).await;
		loop {
			let message = next(&mut client).await;
			if message["type"] == "complete" && message["id"] == "1" {
				break;
			}
		}
		subscribe(&mut client, "5", "subscription { ticks }").await;
		loop {
			let message = next(&mut client).await;
			if message["id"] == "5" {
				assert_eq!(message["type"], "next", "{message}");
				break;
			}
		}
		drop(client);
		server.stop().await;
	}

	/// A query on a socket is a request in flight, on the counter HTTP uses: over the bound it is
	/// refused with an error on the operation, and so is a request over HTTP, which a socket must
	/// not be a way round. A socket that is gone gives its places back.
	#[tokio::test]
	async fn a_query_on_a_socket_is_a_request_in_flight() {
		let policy = Policy { operations: 100, ..Policy::DEFAULT };
		let server = Server::stub(&["--max-connection", "1"], policy).await;
		let limit = server.state.cfg.max_in_flight();
		assert_eq!(limit, 50);
		let mut client = server.connect().await.unwrap();
		for id in 0..limit {
			subscribe(&mut client, &id.to_string(), "{ hang }").await;
		}
		while server.state.in_flight.load(Ordering::Relaxed) < limit {
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
		subscribe(&mut client, "over", "{ ok }").await;
		let refusal = loop {
			let message = next(&mut client).await;
			if message["id"] == "over" {
				break message;
			}
		};
		assert_eq!(refusal["type"], "next", "{refusal}");
		let text = refusal["payload"]["errors"][0]["message"].as_str().unwrap();
		assert!(text.contains("The server has 50 requests in flight"), "{refusal}");
		// The same count: HTTP is refused while the socket holds the places.
		let over_http = http(&server, "{ ok }").await;
		let text = over_http["errors"][0]["message"].as_str().unwrap();
		assert!(text.contains("The server has 50 requests in flight"), "{over_http}");
		// A subscription holds no place of its own among them.
		assert_eq!(server.state.in_flight.load(Ordering::Relaxed), limit);

		drop(client);
		for _ in 0..200 {
			if server.state.in_flight.load(Ordering::Relaxed) == 0 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		assert_eq!(server.state.in_flight.load(Ordering::Relaxed), 0);
		assert_eq!(http(&server, "{ ok }").await["data"]["ok"], 1);
		server.stop().await;
	}

	/// A client that goes on sending operations past the bound is closed, with 4429: each refusal
	/// is an answer the protocol queues, and the bound is on work and not on what is queued. One
	/// that is refused now and then and carries on is not.
	#[tokio::test]
	async fn a_client_that_keeps_sending_operations_past_the_bound_is_closed_with_4429() {
		let policy = Policy { operations: 3, ..Policy::DEFAULT };
		let server = Server::stub(&[], policy).await;
		let mut client = server.connect().await.unwrap();
		for id in ["1", "2", "3"] {
			subscribe(&mut client, id, "subscription { ticks }").await;
		}
		// Refused twice, and then room is made: the run of refusals ends.
		for id in ["a", "b"] {
			subscribe(&mut client, id, "subscription { ticks }").await;
		}
		send(&mut client, json!({ "type": "complete", "id": "1" })).await;
		subscribe(&mut client, "c", "subscription { ticks }").await;
		// Past the bound three times in a row, with no room made.
		for id in ["x", "y", "z"] {
			subscribe(&mut client, id, "subscription { ticks }").await;
		}
		let (code, reason) = closed(&mut client).await;
		assert_eq!(code, 4429, "{reason}");
		assert!(reason.contains("Too many operations"), "{reason}");
		server.stop().await;
	}

	/// A socket that does not say `connection_init` in time is closed, with 4408: it holds a place
	/// among the sockets, and the pings are answered by the connection and not by the client. One
	/// that does is not closed when the time is over.
	#[tokio::test]
	async fn a_socket_that_does_not_say_connection_init_is_closed_with_4408() {
		let policy = Policy { init: Duration::from_millis(300), ..Policy::DEFAULT };
		let server = Server::stub(&[], policy).await;
		let mut request = format!("ws://{}/", server.addr).into_client_request().unwrap();
		request
			.headers_mut()
			.insert("Sec-WebSocket-Protocol", "graphql-transport-ws".parse().unwrap());
		let (mut silent, _) = tokio_tungstenite::connect_async(request).await.unwrap();
		let mut speaking = server.connect().await.unwrap();
		tokio::time::sleep(Duration::from_millis(700)).await;
		let (code, reason) = closed(&mut silent).await;
		assert_eq!(code, 4408, "{reason}");
		assert!(reason.contains("connection_init"), "{reason}");
		assert_eq!(query(&mut speaking, "{ ok }").await["data"]["ok"], 1);
		drop(speaking);
		server.stop().await;
	}

	/// The protocol that is answered in the header is the one the socket speaks: a client that
	/// offers `graphql-ws` before `graphql-transport-ws` is told the second, which is the first of
	/// the server's list that it names, and is spoken to in it.
	#[tokio::test]
	async fn the_protocol_in_the_answer_is_the_one_spoken() {
		let server = Server::stub(&[], Policy::DEFAULT).await;
		let mut request = format!("ws://{}/", server.addr).into_client_request().unwrap();
		request
			.headers_mut()
			.insert("Sec-WebSocket-Protocol", "graphql-ws, graphql-transport-ws".parse().unwrap());
		let (mut client, response) = tokio_tungstenite::connect_async(request).await.unwrap();
		assert_eq!(response.headers()["sec-websocket-protocol"], "graphql-transport-ws");
		send(&mut client, json!({ "type": "connection_init" })).await;
		assert_eq!(next(&mut client).await["type"], "connection_ack");
		// `subscribe` is a message of this protocol only: the other says `start`.
		assert_eq!(query(&mut client, "{ ok }").await["data"]["ok"], 1);
		drop(client);
		server.stop().await;
	}

	/// A close frame holds a reason of 123 bytes at the most, and what the protocol says of a
	/// message it does not know is longer than that: the client is told the code, in a frame it can
	/// read.
	#[tokio::test]
	async fn a_close_reason_fits_a_close_frame() {
		let server = Server::stub(&[], Policy::DEFAULT).await;
		let mut client = server.connect().await.unwrap();
		send(&mut client, json!({ "type": "nonsense", "id": "1" })).await;
		let (code, reason) = closed(&mut client).await;
		assert_eq!(code, 1002, "{reason}");
		assert!(!reason.is_empty() && reason.len() <= 123, "{} bytes: {reason}", reason.len());
		assert_eq!(close_reason("é".repeat(100).as_str()).len(), 122, "a character is not cut");
		assert_eq!(close_reason("short"), "short");
		server.stop().await;
	}

	/// The warning is the socket's, once: the subscribers of a socket fall behind together.
	#[test]
	fn a_socket_that_falls_behind_is_warned_of_once() {
		let logs = crate::schema::testing::Logs::capture();
		let socket = Socket::default();
		for missed in [7, 9, 12] {
			socket.fell_behind(missed);
		}
		assert!(socket.is_behind());
		assert_eq!(logs.text().lines().count(), 1, "{}", logs.text());
	}

	/// The sockets are counted, a socket over the bound is a 503 that the client may retry, and a
	/// closed socket gives its place back.
	#[tokio::test]
	async fn the_number_of_sockets_is_bounded() {
		let cfg = config(&["--max-connection", "1"]);
		let mut sockets = Sockets::with(&cfg, Policy::DEFAULT);
		assert_eq!(sockets.limit(), cfg.max_in_flight(), "as many as there are requests in flight");
		sockets.limit = 2;
		let pool = Arc::new(crate::db::unreachable_pool(1));
		let server = Server::with_sockets(stub_schema(), cfg, pool, sockets).await;
		let (mut first, _second) =
			(server.connect().await.unwrap(), server.connect().await.unwrap());
		assert_eq!(server.state.sockets.open(), 2);
		let Err(tungstenite::Error::Http(refusal)) = server.connect().await else {
			panic!("a third socket was admitted");
		};
		assert_eq!(refusal.status(), 503);
		assert_eq!(refusal.headers()["retry-after"], "1");
		let body = String::from_utf8_lossy(refusal.body().as_deref().unwrap_or_default());
		assert!(body.contains("2 WebSockets open, the most it takes"), "{body}");

		// Closing one gives its place back.
		first.close(None).await.unwrap();
		while server.state.sockets.open() > 1 {
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		server.connect().await.unwrap();
		server.stop().await;
	}

	/// A client that is gone without a word is closed when nothing, a pong included, has come for
	/// the idle time. One that is there answers every ping, and is not closed for saying nothing.
	#[tokio::test]
	async fn a_socket_that_says_nothing_is_closed_and_one_that_answers_pings_is_not() {
		let policy = Policy {
			ping: Duration::from_millis(100),
			idle: Duration::from_millis(500),
			..Policy::DEFAULT
		};
		let server = Server::stub(&[], policy).await;
		// This client reads nothing, so it answers nothing: what the server sent is waiting.
		let mut silent = server.connect().await.unwrap();
		// This one reads, which is what answers the pings, and says nothing of its own.
		let mut present = server.connect().await.unwrap();
		let watching = tokio::spawn(async move {
			let reading = async { while present.next().await.is_some() {} };
			let _ = tokio::time::timeout(Duration::from_millis(1500), reading).await;
			let answer = query(&mut present, "{ ok }").await;
			(answer, present)
		});
		tokio::time::sleep(Duration::from_millis(1200)).await;
		let (code, reason) = closed(&mut silent).await;
		assert_eq!(code, 4408, "{reason}");
		assert!(reason.contains("Nothing came from the client"), "{reason}");
		let (answer, present) = watching.await.unwrap();
		assert_eq!(answer["data"]["ok"], 1);
		drop(present);
		server.stop().await;
	}

	/// A subscriber that fell behind closes its socket with a code that says why.
	#[tokio::test]
	async fn a_subscriber_that_falls_behind_closes_its_socket_with_1013() {
		let server = Server::stub(&[], Policy::DEFAULT).await;
		let mut client = server.connect().await.unwrap();
		subscribe(&mut client, "1", "subscription { lag }").await;
		let (code, reason) = closed(&mut client).await;
		assert_eq!(code, 1013, "{reason}");
		assert!(reason.contains("events behind"), "{reason}");
		server.stop().await;
	}

	/// Shutdown closes every socket with a close frame, and the count the shutdown waits for falls
	/// to nothing; a socket that comes after is refused.
	#[tokio::test]
	async fn shutdown_closes_sockets_with_a_close_frame() {
		let server = Server::stub(&[], Policy::DEFAULT).await;
		let mut clients = vec![server.connect().await.unwrap(), server.connect().await.unwrap()];
		subscribe(&mut clients[0], "1", "subscription { ticks }").await;
		assert_eq!(server.state.sockets.open(), 2);
		server.state.shutting_down.store(true, Ordering::SeqCst);
		server.state.sockets.close();
		for client in &mut clients {
			assert_eq!(closed(client).await.0, 1001);
		}
		drop(clients);
		while server.state.sockets.open() > 0 {
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		let Err(tungstenite::Error::Http(refusal)) = server.connect().await else {
			panic!("a socket was admitted while the server was shutting down");
		};
		assert_eq!(refusal.status(), 503);
		server.stop().await;
	}

	/// A socket is served the schema that was current when it connected, and a reload ends it so
	/// that its client connects again and gets the new one. The reference keeps the first schema
	/// it built for every socket for as long as it runs.
	#[tokio::test]
	async fn a_reload_closes_the_open_sockets_with_1012() {
		let server = Server::stub(&[], Policy::DEFAULT).await;
		let mut client = server.connect().await.unwrap();
		let mut other = server.connect().await.unwrap();
		server.state.schema_state.failed();
		assert_eq!(query(&mut client, "{ ok }").await["data"]["ok"], 1);
		server.state.schema_state.loaded(0, true);
		for socket in [&mut client, &mut other] {
			let (code, reason) = closed(socket).await;
			assert_eq!(code, 1012, "{reason}");
		}
		// A client that connects again is served.
		let mut again = server.connect().await.unwrap();
		assert_eq!(query(&mut again, "{ ok }").await["data"]["ok"], 1);
		drop(again);
		server.stop().await;
	}

	/// What a client of a protocol the service does not speak, or of none, is told.
	#[tokio::test]
	async fn a_client_of_no_known_protocol_is_refused() {
		let server = Server::stub(&[], Policy::DEFAULT).await;
		let mut request = format!("ws://{}/", server.addr).into_client_request().unwrap();
		request.headers_mut().insert("Sec-WebSocket-Protocol", "mqtt".parse().unwrap());
		let Err(tungstenite::Error::Http(refusal)) =
			tokio_tungstenite::connect_async(request).await
		else {
			panic!("a client of another protocol was admitted");
		};
		assert_eq!(refusal.status(), 400);
		server.stop().await;
	}

	// ── Against the database: the events themselves ─────────────────────────────────────────

	/// The tests below use the process's notifier, so they take turns: one that ends its
	/// connection must not end the subscriptions of another.
	static NOTIFIER: std::sync::LazyLock<tokio::sync::Mutex<()>> =
		std::sync::LazyLock::new(Default::default);

	/// `things` hold a column that the schema hides, `items` is a view of them whose `at` is the
	/// time each read of a row, which two reads do not share, and `slow` takes a moment to read
	/// each.
	const DDL: &str = "CREATE TABLE {s}.things (id text PRIMARY KEY, name text, secret text); \
		COMMENT ON COLUMN {s}.things.secret IS '@omit'; \
		INSERT INTO {s}.things VALUES ('a', 'alpha', 'x'), ('b', 'beta', 'y'), ('s0', 's', 'z'), \
		  ('s1', 's', 'z'), ('s2', 's', 'z'), ('s3', 's', 'z'), ('s4', 's', 'z'), ('s5', 's', 'z'); \
		CREATE VIEW {s}.items AS SELECT id, name, clock_timestamp()::text AS at FROM {s}.things; \
		CREATE VIEW {s}.slow AS SELECT id, pg_sleep(0.7)::text AS z FROM {s}.things; \
		CREATE VIEW {s}.broken AS SELECT id, (1 / (length(id) - length(id)))::text AS z FROM {s}.things; \
		CREATE TABLE {s}.private (id text PRIMARY KEY); COMMENT ON TABLE {s}.private IS '@omit';";

	use crate::schema::testing::Scratch;

	/// The notifier of the process lives as long as the process does, in the runtime of whatever
	/// started it. A test's runtime ends with the test, and would take the notifier with it.
	static NOTIFIER_RUNTIME: std::sync::LazyLock<tokio::runtime::Runtime> =
		std::sync::LazyLock::new(|| {
			tokio::runtime::Builder::new_multi_thread()
				.worker_threads(1)
				.enable_all()
				.build()
				.unwrap()
		});

	/// The service over a scratch schema with subscriptions, and what a test needs of it.
	async fn serving(scratch: &Scratch) -> Server {
		{
			let _in_its_runtime = NOTIFIER_RUNTIME.enter();
			crate::db::notifier::Notifier::global(&Arc::new(crate::db::pool::test_config(1)));
		}
		let (schema, cfg) = scratch.schema(&["--subscription"]).await;
		Server::start(schema, (*cfg).clone(), scratch.pool.clone(), Policy::DEFAULT).await
	}

	fn channel(scratch: &Scratch, table: &str) -> String {
		crate::db::hash::hash_name(&scratch.name, "notify_channel", table)
	}

	async fn notify(channel: &str, payload: &str) {
		crate::db::pool::test_admin()
			.await
			.query("SELECT pg_notify($1, $2)", &[&channel, &payload])
			.await
			.expect("a notification is sent");
	}

	/// Messages of `client` until one is a `next` of subscription `id`, within ten seconds.
	async fn event(client: &mut Client, id: &str) -> serde_json::Value {
		loop {
			let message = next(client).await;
			if message["id"] == id && message["type"] != "complete" {
				return message;
			}
		}
	}

	/// What each of `clients` has waiting, until nothing comes for a while.
	async fn drain(clients: &mut [&mut Client]) {
		for client in clients {
			while let Ok(Some(Ok(_))) =
				tokio::time::timeout(Duration::from_millis(400), client.next()).await
			{}
		}
	}

	/// One event, many subscribers: the notifier parses it once (see `db::notifier`), and the row
	/// of `_entity` is read once, whichever of them gets to it first, and all of them get that row.
	#[tokio::test]
	async fn an_event_reaches_two_subscribers_after_one_read_of_its_row() {
		let Some(scratch) = Scratch::create("wsevents", DDL, 4).await else { return };
		let _turn = NOTIFIER.lock().await;
		let server = serving(&scratch).await;
		let (mut one, mut two) = (server.connect().await.unwrap(), server.connect().await.unwrap());
		let watch = "subscription { items { id mutation_type _entity { id name at } } }";
		subscribe(&mut one, "1", watch).await;
		subscribe(&mut two, "1", watch).await;

		// The channel is listened to once the connection has run `LISTEN`, which nothing reports.
		let warming = tokio::spawn({
			let channel = channel(&scratch, "items");
			async move {
				loop {
					notify(&channel, r#"{"id":"a","mutation_type":"UPDATE"}"#).await;
					tokio::time::sleep(Duration::from_millis(100)).await;
				}
			}
		});
		event(&mut one, "1").await;
		event(&mut two, "1").await;
		warming.abort();
		drain(&mut [&mut one, &mut two]).await;

		notify(&channel(&scratch, "items"), r#"{"id":"b","mutation_type":"INSERT"}"#).await;
		let (first, second) = (event(&mut one, "1").await, event(&mut two, "1").await);
		let (first, second) =
			(&first["payload"]["data"]["items"], &second["payload"]["data"]["items"]);
		assert_eq!(first["id"], "b");
		assert_eq!(first["mutation_type"], "INSERT");
		assert_eq!(first["_entity"]["name"], "beta", "{first} / {second}");
		// Two reads of the row would have two times.
		assert!(first["_entity"]["at"].is_string(), "{first}");
		assert_eq!(first, second, "the two subscribers got different reads of the row");

		drop((one, two));
		server.stop().await;
		scratch.remove().await;
	}

	/// What a subscriber may see is what a query may: a column the schema hides is not in the type,
	/// and a table it hides has no subscription. What the client writes never chooses a channel:
	/// the only channel the service listens to for these requests is the table's.
	#[tokio::test]
	async fn a_subscription_shows_what_a_query_could_and_listens_where_the_schema_says() {
		let Some(scratch) = Scratch::create("wsvisible", DDL, 4).await else { return };
		let _turn = NOTIFIER.lock().await;
		let server = serving(&scratch).await;
		let mut client = server.connect().await.unwrap();

		let fields =
			query(&mut client, r#"{ __type(name: "Subscription") { fields { name } } }"#).await;
		let mut names: Vec<_> = fields["data"]["__type"]["fields"]
			.as_array()
			.unwrap()
			.iter()
			.map(|f| f["name"].as_str().unwrap().to_string())
			.collect();
		names.sort();
		assert_eq!(
			names,
			["brokens", "items", "slows", "things"],
			"a table tagged @omit has a subscription"
		);

		subscribe(&mut client, "1", "subscription { things { _entity { id name secret } } }").await;
		let refused = next(&mut client).await;
		let message = refused["payload"]["errors"][0]["message"].as_str().unwrap();
		assert!(message.contains("secret"), "{refused}");
		assert!(refused["payload"]["data"].is_null(), "{refused}");

		// Nothing in a request names a channel; what looks like one is a value or a field name.
		let notifier = crate::db::notifier::Notifier::global(&server.state.cfg);
		let before: std::collections::HashSet<_> = notifier.channels().into_iter().collect();
		let hostile = [
			r#"subscription { items(id: ["0xdeadbeef", "x\"; DROP TABLE things"], mutation: [INSERT]) { id } }"#,
			"subscription { \"0x0123456789abcdef\" { id } }",
			"subscription { items_0x0123456789abcdef { id } }",
		];
		for (i, document) in hostile.iter().enumerate() {
			subscribe(&mut client, &format!("h{i}"), document).await;
		}
		subscribe(&mut client, "h9", "subscription { things { id } }").await;
		// The answers to the refused ones, and then an event for each of the live ones.
		tokio::time::sleep(Duration::from_millis(500)).await;
		let after: std::collections::HashSet<_> = notifier.channels().into_iter().collect();
		let added: Vec<_> = after.difference(&before).cloned().collect();
		let mut expected = vec![channel(&scratch, "items"), channel(&scratch, "things")];
		expected.retain(|c| !before.contains(c));
		let mut added_sorted = added.clone();
		added_sorted.sort();
		expected.sort();
		assert_eq!(
			added_sorted, expected,
			"the service listens where the schema says, and only there"
		);
		drop(client);
		server.stop().await;
		scratch.remove().await;
	}

	/// The list of `id`s of a subscription is read against every event for as long as the socket
	/// lasts, and a message may be 100 kB: past 1,000 the subscription is refused, with the bound
	/// named; 1,000 are taken.
	#[tokio::test]
	async fn an_id_list_over_the_bound_is_refused() {
		let Some(scratch) = Scratch::create("wsids", DDL, 4).await else { return };
		let _turn = NOTIFIER.lock().await;
		let server = serving(&scratch).await;
		let mut client = server.connect().await.unwrap();
		let watching = |n: usize| {
			let ids: Vec<String> = (0..n).map(|i| format!("\"id{i}\"")).collect();
			format!("subscription {{ things(id: [{}]) {{ id }} }}", ids.join(", "))
		};
		subscribe(&mut client, "1", &watching(1001)).await;
		let refused = next(&mut client).await;
		let message = refused["payload"]["errors"][0]["message"].as_str().unwrap();
		assert!(
			message.contains("`id` takes at most 1000 values, and this one has 1001"),
			"{refused}"
		);

		assert_eq!(next(&mut client).await["type"], "complete");

		subscribe(&mut client, "2", &watching(1000)).await;
		let answered = tokio::time::timeout(Duration::from_millis(500), next(&mut client)).await;
		assert!(answered.is_err(), "1000 ids were refused: {answered:?}");
		drop(client);
		server.stop().await;
		scratch.remove().await;
	}

	/// A client that does not read what it is sent does not make the process hold it: what waits
	/// for it is the backlog of the channel, and a subscriber that falls behind that is closed with
	/// 1013, once the client reads again, and gets the close frame after what it was already sent.
	#[tokio::test]
	async fn a_client_that_reads_slowly_is_closed_and_not_buffered_for() {
		let Some(scratch) = Scratch::create("wsslow", DDL, 4).await else { return };
		let _turn = NOTIFIER.lock().await;
		scratch
			.execute("UPDATE {s}.things SET name = repeat('x', 60000) WHERE id = 'a'")
			.await;
		let server = serving(&scratch).await;
		let mut client = server.connect().await.unwrap();
		subscribe(
			&mut client,
			"1",
			"subscription { things(id: [\"a\"]) { id _entity { id name } } }",
		)
		.await;
		let channel = channel(&scratch, "things");
		let warming = tokio::spawn({
			let channel = channel.clone();
			async move {
				loop {
					notify(&channel, r#"{"id":"a","mutation_type":"UPDATE"}"#).await;
					tokio::time::sleep(Duration::from_millis(100)).await;
				}
			}
		});
		event(&mut client, "1").await;
		warming.abort();
		drain(&mut [&mut client]).await;

		// Far more than the backlog, for rows of 60 kB, to a client that reads none of them.
		let events = crate::db::notifier::BACKLOG * 3 / 2;
		crate::db::pool::test_admin()
			.await
			.execute(
				"SELECT pg_notify($1, format('{\"id\":\"a\",\"mutation_type\":\"UPDATE\",\"n\":%s}', i)) \
				 FROM generate_series(1, $2::int) AS i",
				&[&channel, &(events as i32)],
			)
			.await
			.unwrap();
		tokio::time::sleep(Duration::from_millis(1000)).await;

		let mut received = 0;
		let closed_with = loop {
			match tokio::time::timeout(Duration::from_secs(20), client.next())
				.await
				.expect("the socket ended")
			{
				Some(Ok(tungstenite::Message::Text(_))) => received += 1,
				Some(Ok(tungstenite::Message::Close(Some(frame)))) =>
					break (u16::from(frame.code), frame.reason.to_string()),
				Some(Ok(_)) => {},
				other => panic!("no close frame: {other:?}"),
			}
		};
		assert_eq!(closed_with.0, 1013, "{}", closed_with.1);
		assert!(received < events, "all {events} events were held for a client that read none");
		drop(client);
		server.stop().await;
		scratch.remove().await;
	}

	/// A row that cannot be read is an error on `_entity`, in the response of the event, which says
	/// where; and the subscription goes on to the next event.
	#[tokio::test]
	async fn an_event_whose_row_cannot_be_read_says_so_and_the_subscription_goes_on() {
		let Some(scratch) = Scratch::create("wsbroken", DDL, 4).await else { return };
		let _turn = NOTIFIER.lock().await;
		let server = serving(&scratch).await;
		let mut client = server.connect().await.unwrap();
		subscribe(&mut client, "1", "subscription { brokens { id _entity { id z } } }").await;
		let channel = channel(&scratch, "broken");
		let warming = tokio::spawn({
			let channel = channel.clone();
			async move {
				loop {
					notify(&channel, r#"{"id":"a","mutation_type":"UPDATE"}"#).await;
					tokio::time::sleep(Duration::from_millis(100)).await;
				}
			}
		});
		event(&mut client, "1").await;
		warming.abort();
		drain(&mut [&mut client]).await;

		for id in ["a", "b"] {
			notify(&channel, &format!(r#"{{"id":"{id}","mutation_type":"UPDATE"}}"#)).await;
			let message = next(&mut client).await;
			assert_eq!(message["type"], "next", "the subscription ended: {message}");
			let payload = &message["payload"];
			assert_eq!(payload["data"]["brokens"]["id"], id, "{message}");
			assert!(payload["data"]["brokens"]["_entity"].is_null(), "{message}");
			let error = &payload["errors"][0];
			assert!(error["message"].as_str().unwrap().contains("division by zero"), "{message}");
			assert_eq!(error["path"], json!(["brokens", "_entity"]), "{message}");
		}
		drop(client);
		server.stop().await;
		scratch.remove().await;
	}

	/// A burst of events does not take the connections that requests need: the statements of
	/// subscriptions wait at a gate of half the pool, and a request is answered while they do.
	#[tokio::test]
	async fn a_burst_of_events_leaves_the_pool_to_requests() {
		let Some(scratch) = Scratch::create("wsburst", DDL, 4).await else { return };
		let _turn = NOTIFIER.lock().await;
		let server = serving(&scratch).await;
		let mut clients = vec![];
		for i in 0..6 {
			let mut client = server.connect().await.unwrap();
			let watch = format!(
				r#"subscription {{ slows(id: ["warm", "s{i}"]) {{ id _entity {{ id z }} }} }}"#
			);
			subscribe(&mut client, "1", &watch).await;
			clients.push(client);
		}
		let warming = tokio::spawn({
			let channel = channel(&scratch, "slow");
			async move {
				loop {
					notify(&channel, r#"{"id":"warm","mutation_type":"UPDATE"}"#).await;
					tokio::time::sleep(Duration::from_millis(100)).await;
				}
			}
		});
		for client in &mut clients {
			event(client, "1").await;
		}
		warming.abort();
		for client in &mut clients {
			drain(&mut [client]).await;
		}

		// Six events, each for a row that takes 0.7 s to read, which the gate lets two at a time.
		let started = tokio::time::Instant::now();
		for i in 0..6 {
			notify(
				&channel(&scratch, "slow"),
				&format!(r#"{{"id":"s{i}","mutation_type":"UPDATE"}}"#),
			)
			.await;
		}
		let waiting: Vec<_> = clients
			.into_iter()
			.map(|mut client| {
				tokio::spawn(async move {
					let answer = event(&mut client, "1").await;
					(answer, client)
				})
			})
			.collect();
		tokio::time::sleep(Duration::from_millis(300)).await;
		let pool = server.state.pool.status();
		assert!(pool.size - pool.available <= 2 + 1, "subscriptions hold the pool: {pool:?}");
		let asked = tokio::time::Instant::now();
		let answer = http(&server, "{ things { totalCount } }").await;
		assert_eq!(answer["data"]["things"]["totalCount"], 8, "{answer}");
		assert!(
			asked.elapsed() < Duration::from_millis(500),
			"a request waited {:?} behind subscriptions",
			asked.elapsed()
		);
		let mut done = vec![];
		for waiting in waiting {
			done.push(waiting.await.unwrap());
		}
		assert!(started.elapsed() >= Duration::from_millis(1800), "{:?}", started.elapsed());
		assert!(
			done.iter()
				.all(|(answer, _)| answer["payload"]["data"]["slows"]["_entity"]["z"].is_string())
		);
		drop(done);
		server.stop().await;
		scratch.remove().await;
	}

	/// The connection that delivers events is lost and opened again: a subscription that was
	/// listening is told, as its last word, that events may have been missed, and the socket stays
	/// open for the client to subscribe again, which then gets the events that come after.
	#[tokio::test]
	async fn subscriptions_are_told_when_the_connection_that_delivers_events_is_lost() {
		let Some(scratch) = Scratch::create("wslost", DDL, 4).await else { return };
		let _turn = NOTIFIER.lock().await;
		let server = serving(&scratch).await;
		let mut client = server.connect().await.unwrap();
		let channel = channel(&scratch, "items");
		subscribe(&mut client, "1", "subscription { items { id } }").await;
		let warming = tokio::spawn({
			let channel = channel.clone();
			async move {
				loop {
					notify(&channel, r#"{"id":"a","mutation_type":"UPDATE"}"#).await;
					tokio::time::sleep(Duration::from_millis(100)).await;
				}
			}
		});
		// The first connection tells whoever is subscribed that it was opened.
		let mut seen = event(&mut client, "1").await;
		while seen["payload"]["errors"].is_array() {
			subscribe(&mut client, "1", "subscription { items { id } }").await;
			seen = event(&mut client, "1").await;
		}
		warming.abort();
		drain(&mut [&mut client]).await;

		let ended = crate::db::pool::test_admin()
			.await
			.query(
				"SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
				 WHERE query = 'LISTEN \"' || $1 || '\"'",
				&[&channel],
			)
			.await
			.unwrap();
		assert_eq!(ended.len(), 1, "the connection that listens was found");
		let told = event(&mut client, "1").await;
		let message = told["payload"]["errors"][0]["message"].as_str().unwrap();
		assert!(message.contains("Subscribe again"), "{told}");
		assert_eq!(next(&mut client).await["type"], "complete");

		// The client subscribes again, as it was told to, and the events come.
		let mut delivered = None;
		for round in 0..100 {
			let id = format!("r{round}");
			subscribe(&mut client, &id, "subscription { items { id } }").await;
			notify(&channel, r#"{"id":"after","mutation_type":"UPDATE"}"#).await;
			if let Ok(message) =
				tokio::time::timeout(Duration::from_millis(500), event(&mut client, &id)).await &&
				message["payload"]["errors"].is_null()
			{
				delivered = Some(message);
				break;
			}
		}
		let delivered = delivered.expect("no event after the connection was opened again");
		assert_eq!(delivered["payload"]["data"]["items"]["id"], "after");
		drop(client);
		server.stop().await;
		scratch.remove().await;
	}
}
