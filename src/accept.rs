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

//! Accepting connections, and the time they may take.
//!
//! `axum::serve` hands each connection to hyper with no timer, so a client could keep a connection
//! open for ever by sending a header a byte at a time, by sending nothing after a response, or by
//! never reading one, and shutdown waited for every one of them. This is that loop with the limits
//! of [`Timeouts`] on each connection, and a hard end to shutdown.
//!
//! The time a request's body may take to arrive is bounded where the body is read (`server.rs`),
//! and the number of requests in flight where they are counted.

use std::{
	future::Future,
	io,
	pin::{Pin, pin},
	task::{Context, Poll},
	time::Duration,
};

use axum::Router;
use hyper::server::conn::http1::Builder;
use hyper_util::{
	rt::{TokioIo, TokioTimer},
	service::TowerToHyperService,
};
use tokio::{
	io::{AsyncRead, AsyncWrite, ReadBuf},
	net::{TcpListener, TcpStream},
	sync::watch,
	task::JoinSet,
	time::Sleep,
};
use tracing::{debug, warn};

/// The time connections may take.
#[derive(Clone, Copy, Debug)]
pub struct Timeouts {
	/// How long a client has to send the header of a request. The time starts when the connection
	/// begins to wait for a request, so it also closes a connection that is idle after a response.
	/// It is longer than the 60 s that load balancers usually keep an idle connection, which then
	/// close their side first and never send a request into a connection that is closing.
	pub header: Duration,
	/// How long a response may make no progress: the client reads nothing, or too little.
	pub write: Duration,
	/// How long connections have to finish their last response once shutdown has begun, after
	/// which they are closed whatever they are doing.
	pub grace: Duration,
}

impl Timeouts {
	pub const DEFAULT: Timeouts = Timeouts {
		header: Duration::from_secs(75),
		write: Duration::from_secs(30),
		grace: Duration::from_secs(5),
	};
}

/// Serve `app` on `listener` until `shutdown` completes, then stop accepting, let the connections
/// finish what they are writing for [`Timeouts::grace`], and return with the rest closed.
///
/// `shutdown` is where requests in flight are waited for: when it completes the server stops
/// taking new requests, so it is the caller's own deadline that decides how long they get.
pub async fn serve(
	listener: TcpListener,
	app: Router,
	shutdown: impl Future<Output = ()>,
	timeouts: Timeouts,
) {
	let (closing, _) = watch::channel(false);
	let mut connections = JoinSet::new();
	let mut shutdown = pin!(shutdown);
	loop {
		let stream = tokio::select! {
			accepted = listener.accept() => match accepted {
				Ok((stream, _)) => stream,
				// A client that went away before it was accepted is not a reason to wait; running
				// out of file descriptors is, or the loop would spin until one is free.
				Err(error) if is_connection_error(&error) => continue,
				Err(error) => {
					warn!(%error, "Accepting a connection failed");
					tokio::time::sleep(Duration::from_secs(1)).await;
					continue;
				},
			},
			() = &mut shutdown => break,
		};
		connections.spawn(connection(stream, app.clone(), closing.subscribe(), timeouts));
		// Finished connections are collected as they come, not at the end.
		while connections.try_join_next().is_some() {}
	}

	drop(listener);
	// Idle connections close now, and the others when their response is written.
	let _ = closing.send(true);
	let open = connections.len();
	let drained = tokio::time::timeout(timeouts.grace, async {
		while connections.join_next().await.is_some() {}
	});
	match drained.await {
		Ok(()) => debug!(open, "Connections closed"),
		Err(_) => warn!(
			open = connections.len(),
			"Connections still open after the grace period were closed"
		),
	}
	// Dropping the set closes what is left.
}

/// A connection that was reset or closed before it was accepted.
fn is_connection_error(error: &io::Error) -> bool {
	matches!(
		error.kind(),
		io::ErrorKind::ConnectionRefused |
			io::ErrorKind::ConnectionAborted |
			io::ErrorKind::ConnectionReset
	)
}

/// One connection, from its first byte to its close.
async fn connection(
	stream: TcpStream,
	app: Router,
	mut closing: watch::Receiver<bool>,
	timeouts: Timeouts,
) {
	let _ = stream.set_nodelay(true);
	let io = TokioIo::new(WriteTimeout::new(stream, timeouts.write));

	// HTTP/1 only, as the TypeScript service. Telling HTTP/2 apart means reading the first bytes
	// of a connection before any timer runs, and an HTTP/2 connection has no time limit when it
	// is idle and holds a response for every stream a client opens and does not read.
	let mut builder = Builder::new();
	builder.timer(TokioTimer::new()).header_read_timeout(timeouts.header);
	let mut connection =
		pin!(builder.serve_connection(io, TowerToHyperService::new(app)).with_upgrades());
	loop {
		tokio::select! {
			result = connection.as_mut() => {
				if let Err(error) = result {
					debug!(%error, "A connection ended with an error");
				}
				return;
			},
			_ = closing.changed() => connection.as_mut().graceful_shutdown(),
		}
	}
}

/// A stream whose writes fail when they make no progress for `timeout`: a client that reads
/// nothing leaves the response unwritten, and its task and buffers with it.
struct WriteTimeout {
	stream: TcpStream,
	timeout: Duration,
	/// Running while a write is stuck; gone as soon as one makes progress.
	stalled: Option<Pin<Box<Sleep>>>,
}

impl WriteTimeout {
	fn new(stream: TcpStream, timeout: Duration) -> Self {
		Self { stream, timeout, stalled: None }
	}

	/// What a write that is not ready is: still waiting, or past its time.
	fn pending<T>(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<T>> {
		let timeout = self.timeout;
		let sleep = self.stalled.get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
		match sleep.as_mut().poll(cx) {
			Poll::Ready(()) => Poll::Ready(Err(io::Error::new(
				io::ErrorKind::TimedOut,
				"the client is not reading",
			))),
			Poll::Pending => Poll::Pending,
		}
	}

	/// Forward the answer of a write, forgetting a stall that has ended.
	fn written<T>(
		&mut self,
		cx: &mut Context<'_>,
		polled: Poll<io::Result<T>>,
	) -> Poll<io::Result<T>> {
		match polled {
			Poll::Pending => self.pending(cx),
			ready => {
				self.stalled = None;
				ready
			},
		}
	}
}

impl AsyncRead for WriteTimeout {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		Pin::new(&mut self.stream).poll_read(cx, buf)
	}
}

impl AsyncWrite for WriteTimeout {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<io::Result<usize>> {
		let polled = Pin::new(&mut self.stream).poll_write(cx, buf);
		self.written(cx, polled)
	}

	fn poll_write_vectored(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		bufs: &[io::IoSlice<'_>],
	) -> Poll<io::Result<usize>> {
		let polled = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
		self.written(cx, polled)
	}

	fn is_write_vectored(&self) -> bool {
		self.stream.is_write_vectored()
	}

	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		let polled = Pin::new(&mut self.stream).poll_flush(cx);
		self.written(cx, polled)
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		let polled = Pin::new(&mut self.stream).poll_shutdown(cx);
		self.written(cx, polled)
	}
}

#[cfg(test)]
mod tests {
	use std::time::Instant;

	use axum::{
		body::Body,
		routing::{any, get},
	};
	use tokio::{
		io::{AsyncReadExt, AsyncWriteExt},
		sync::oneshot,
	};

	use super::*;

	const SHORT: Timeouts = Timeouts {
		header: Duration::from_millis(300),
		write: Duration::from_millis(300),
		grace: Duration::from_millis(300),
	};

	fn router() -> Router {
		Router::new()
			.route("/", get(|| async { "ok" }))
			// 64 MiB: more than a connection to this machine buffers.
			.route("/big", get(|| async { Body::from(vec![b'x'; 64 * 1024 * 1024]) }))
			.route("/hang", any(|| std::future::pending::<&'static str>()))
	}

	/// A server on a port of its own, and what ends it.
	async fn start(
		timeouts: Timeouts,
	) -> (std::net::SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		let (stop, stopped) = oneshot::channel();
		let server = tokio::spawn(serve(
			listener,
			router(),
			async {
				let _ = stopped.await;
			},
			timeouts,
		));
		(addr, stop, server)
	}

	/// Whether the server ends the connection within `within`: it reads end of file or an error.
	async fn closed_within(stream: &mut TcpStream, within: Duration) -> bool {
		let mut buf = [0u8; 1024];
		let read = async {
			loop {
				match stream.read(&mut buf).await {
					Ok(0) | Err(_) => return,
					Ok(_) => {},
				}
			}
		};
		tokio::time::timeout(within, read).await.is_ok()
	}

	#[tokio::test]
	async fn a_request_is_served() {
		let (addr, stop, server) = start(SHORT).await;
		let mut stream = TcpStream::connect(addr).await.unwrap();
		stream
			.write_all(b"GET / HTTP/1.1\r\nhost: t\r\nconnection: close\r\n\r\n")
			.await
			.unwrap();
		let mut answer = String::new();
		stream.read_to_string(&mut answer).await.unwrap();
		assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("ok"), "{answer}");
		let _ = stop.send(());
		server.await.unwrap();
	}

	/// A header that does not arrive is not waited for for ever.
	#[tokio::test]
	async fn a_client_that_sends_its_header_slowly_is_cut_off() {
		let (addr, stop, server) = start(SHORT).await;
		let mut stream = TcpStream::connect(addr).await.unwrap();
		stream.write_all(b"GET / HTTP/1.1\r\nhost: t\r\n").await.unwrap();
		assert!(closed_within(&mut stream, Duration::from_secs(5)).await);
		let _ = stop.send(());
		server.await.unwrap();
	}

	/// Nor is a client that connects and says nothing, or that begins to speak HTTP/2, which is
	/// not served.
	#[tokio::test]
	async fn a_client_that_sends_no_request_is_cut_off() {
		let (addr, stop, server) = start(SHORT).await;
		let mut silent = TcpStream::connect(addr).await.unwrap();
		assert!(closed_within(&mut silent, Duration::from_secs(5)).await);
		let mut preface = TcpStream::connect(addr).await.unwrap();
		preface.write_all(b"PRI * HTTP/2.0\r\n").await.unwrap();
		assert!(closed_within(&mut preface, Duration::from_secs(5)).await);
		let _ = stop.send(());
		server.await.unwrap();
	}

	/// A connection that is idle after a response is closed too, and one that sends requests is
	/// not.
	#[tokio::test]
	async fn an_idle_connection_is_closed() {
		let (addr, stop, server) = start(SHORT).await;
		let mut stream = TcpStream::connect(addr).await.unwrap();
		let mut buf = [0u8; 256];
		for _ in 0..3 {
			stream.write_all(b"GET / HTTP/1.1\r\nhost: t\r\n\r\n").await.unwrap();
			let read = stream.read(&mut buf).await.unwrap();
			assert!(buf[..read].starts_with(b"HTTP/1.1 200"));
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
		assert!(closed_within(&mut stream, Duration::from_secs(5)).await);
		let _ = stop.send(());
		server.await.unwrap();
	}

	/// A response to a client that reads nothing is not held for ever: the connection is closed,
	/// and what the client reads afterwards is cut short.
	#[tokio::test]
	async fn a_client_that_does_not_read_its_response_is_cut_off() {
		let (addr, stop, server) = start(SHORT).await;
		let mut stream = TcpStream::connect(addr).await.unwrap();
		stream.write_all(b"GET /big HTTP/1.1\r\nhost: t\r\n\r\n").await.unwrap();
		tokio::time::sleep(Duration::from_secs(1)).await;
		let (mut total, mut buf) = (0usize, vec![0u8; 1 << 20]);
		let read = async {
			loop {
				match stream.read(&mut buf).await {
					Ok(0) | Err(_) => return,
					Ok(n) => total += n,
				}
			}
		};
		tokio::time::timeout(Duration::from_secs(20), read)
			.await
			.expect("the connection was closed");
		assert!(
			total < 64 * 1024 * 1024,
			"{total} bytes were written to a client that did not read"
		);
		let _ = stop.send(());
		server.await.unwrap();
	}

	/// Shutdown ends when the grace period does, with a request that never finishes still open.
	#[tokio::test]
	async fn shutdown_has_a_hard_end() {
		let (addr, stop, server) = start(SHORT).await;
		let mut stuck = TcpStream::connect(addr).await.unwrap();
		stuck.write_all(b"GET /hang HTTP/1.1\r\nhost: t\r\n\r\n").await.unwrap();
		tokio::time::sleep(Duration::from_millis(100)).await;
		let started = Instant::now();
		let _ = stop.send(());
		tokio::time::timeout(Duration::from_secs(5), server)
			.await
			.expect("shutdown waited for a request that never ends")
			.unwrap();
		assert!(started.elapsed() >= SHORT.grace, "{:?}", started.elapsed());
		// And nothing new is accepted.
		assert!(TcpStream::connect(addr).await.is_err());
		assert!(closed_within(&mut stuck, Duration::from_secs(2)).await);
	}
}
