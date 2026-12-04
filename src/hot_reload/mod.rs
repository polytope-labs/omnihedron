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

//! Hot schema reload via PostgreSQL `LISTEN`/`NOTIFY`.
//!
//! [`listen_for_changes`] opens a dedicated PostgreSQL connection that listens on the SubQuery
//! schema-change channel, and [`Reloader::start`] runs the background task that, when a
//! `schema_updated` notification arrives, reads the database again and swaps the new schema in
//! behind the [`crate::server::SharedSchema`] `RwLock`. A reload that fails leaves the schema in
//! place and is tried again; [`SchemaState`] tells `/health` and the metrics that the schema is
//! stale, and whether the connection that listens is there.
//!
//! A keep-alive `SELECT 1` is sent every `--sl-keep-alive-interval` ms
//! (default 180 s) to prevent the idle connection from being terminated.

pub mod listener;
pub mod state;

pub use listener::{Reloader, Timing, listen_for_changes, load_schema};
pub use state::{ListenerStatus, SchemaState};
