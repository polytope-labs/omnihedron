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

//! A real schema over the test database, for the tests of what runs against it.

use std::sync::Arc;

use async_graphql::dynamic::Schema;
use deadpool_postgres::Pool;

use crate::{
	config::{Cli, Config},
	introspection::{Introspection, introspect},
	schema::build_schema,
};

/// The schema `name` of the test database as the service builds it, with `flags` (after
/// `--name` and `--max-connection`, which come from `name` and `pool`) and the configuration it was
/// built with. `None` when the database has no such schema, so the test is skipped; with `CI` set
/// it must be there.
pub async fn database_schema(
	pool: &Arc<Pool>,
	name: &str,
	flags: &[&str],
) -> Option<(Schema, Arc<Config>)> {
	let max = pool.status().max_size.to_string();
	let args = ["omnihedron", "--name", name, "--max-connection", &max]
		.into_iter()
		.chain(flags.iter().copied());
	let Cli::Serve(cfg) = Cli::try_parse_from(args).expect("flags") else {
		panic!("a server command line");
	};
	let cfg = Arc::new(*cfg);
	let Introspection { tables, enums, search_functions } =
		introspect(pool, name).await.expect("introspection");
	if tables.is_empty() {
		assert!(std::env::var("CI").is_err(), "the schema {name} is missing and CI is set");
		eprintln!("SKIP: no schema {name}");
		return None;
	}
	let schema =
		build_schema(&tables, &enums, pool.clone(), cfg.clone(), "blockHeight", &search_functions)
			.expect("schema");
	Some((schema, cfg))
}
