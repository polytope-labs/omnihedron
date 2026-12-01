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


//! The TypeScript service's GraphQL-over-HTTP behaviour, which is Apollo Server 3 behind NestJS
//! and Express, rebuilt around the GraphQL engine.
//!
//! - [`request`] — what Express's body parsers accept and how they fail
//! - [`apollo`]  — Apollo's `runHttpQuery`: methods, batching, persisted queries, error envelope
//! - [`ext`]     — the engine extension that applies the limits at the point Apollo does
//! - [`shape`]   — field order and nulls in a result, as graphql-js produces them

pub mod apollo;
pub mod ext;
pub mod request;
pub mod shape;
