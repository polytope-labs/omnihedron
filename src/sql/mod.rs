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

//! SQL construction utilities.
//!
//! - [`aggregates`] — the aggregate specs: SQL, result types, `groupBy` values and `having`
//! - [`builder`]    — the statements of a connection: rows, count and page-info flags
//! - [`filter`]     — translates GraphQL filter input objects into `WHERE` clause fragments
//! - [`height`]     — the historical value of a request
//! - [`ordering`]   — the `ORDER BY` terms and cursor prefix of a connection
//! - [`pagination`] — `first`/`last`/`offset`/`after`/`before` rules and cursor conditions
//! - [`search`]     — parses the `search` argument of full-text connections
//! - [`values`]     — row `SELECT` lists, row decoding and query parameters

pub mod aggregates;
pub mod builder;
pub mod filter;
pub mod height;
pub mod ordering;
pub mod pagination;
pub mod search;
pub mod values;
