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

//! The GraphQL engine extension that makes the engine behave like the TypeScript pipeline.
//!
//! Apollo Server runs, in order: parse, validate, `didResolveOperation` plugins (query
//! complexity, depth and alias limits), then graphql-js `execute`, which coerces the variables
//! and runs the operation. The engine validates and executes in one call, so this extension
//! inserts the rest of the sequence at the right points:
//!
//! - after the engine's validation succeeds it applies the limits, then reports the errors that
//!   graphql-js would only find at execution (variable coercion, operation selection), so a request
//!   error is never reported ahead of a validation error;
//! - it records that execution started, which is what separates "HTTP 400, no `data`" (the request
//!   never ran) from "HTTP 200, `data` plus `errors`" (a field failed);
//! - it gives every resolver error its `path`, and turns the error of a nullable field into a
//!   `null` at the field's own position, as graphql-js does.

use std::{
	collections::HashMap,
	sync::{
		Arc, Mutex,
		atomic::{AtomicBool, AtomicUsize, Ordering},
	},
};

use async_graphql::{
	PathSegment, QueryPathSegment, Response, ServerError, ServerResult, ValidationResult, Value,
	extensions::{
		Extension, ExtensionContext, ExtensionFactory, NextExecute, NextResolve, NextValidation,
		ResolveInfo,
	},
	parser::types::{ExecutableDocument, Field},
};
use serde_json::{Map, Value as Json};

use crate::validation::{
	INTERNAL_SERVER_ERROR,
	aliases::validate_aliases,
	coded,
	complexity::query_complexity,
	depth::validate_depth,
	forbid_introspection,
	guard::{MAX_RESOLVED_VALUES, argument_nodes, variable_sizes},
	literals::check_int_literals,
};

/// Most errors of fields one response lists. A field that fails under every row of a list fails
/// once for each row, and lists nest: a hundred rows three levels deep are a million fields. The
/// first errors say what is wrong; a last one says how many more there were.
pub const MAX_FIELD_ERRORS: usize = 1_000;

/// `--query-complexity`, `--query-depth-limit` and `--query-alias-limit`.
#[derive(Debug, Clone, Copy, Default)]
pub struct Limits {
	pub complexity: Option<usize>,
	pub depth: Option<usize>,
	pub aliases: Option<usize>,
}

/// Everything the extension needs to know about the request it is serving. The HTTP layer
/// creates it, hands it to the engine as request data, and reads the outcome afterwards.
pub struct RequestState {
	pub doc: ExecutableDocument,
	/// The request's `operationName` when it is truthy, which is what the complexity plugin
	/// tests.
	pub operation_name: Option<String>,
	/// The request's variables as sent, for the complexity computation.
	pub variables: Map<String, Json>,
	pub limits: Limits,
	/// Whether `__schema` and `__type` may be queried; not when `NODE_ENV=production`.
	pub introspection: bool,
	/// Errors graphql-js finds at execution time, before any field runs. Reported once the
	/// limits have passed.
	pub execution_errors: Vec<ServerError>,
	/// Complexity of the request, once computed; sent as the `query-complexity` header.
	pub complexity: Mutex<Option<usize>>,
	/// Whether the limits passed, which is when Apollo registers a persisted query.
	pub hooks_passed: AtomicBool,
	/// Whether the engine got as far as executing the operation.
	pub executed: AtomicBool,
	/// Errors of nullable fields, whose `null` the engine already placed: the first
	/// [`MAX_FIELD_ERRORS`] of them.
	pub field_errors: Mutex<Vec<ServerError>>,
	/// How many more there were.
	pub unlisted_errors: AtomicUsize,
	/// What each variable is worth in argument values, read once.
	pub variable_sizes: std::sync::OnceLock<HashMap<String, usize>>,
	/// The argument values resolved so far, against [`MAX_RESOLVED_VALUES`].
	pub resolved_values: AtomicUsize,
}

impl RequestState {
	/// The errors of the nullable fields that were nulled since the last call: they are not in the
	/// engine's response, and whoever builds the answer from it puts them in. An answer ends
	/// here, so what is counted for one starts again: a subscription answers once for each event.
	pub fn take_field_errors(&self) -> Vec<ServerError> {
		self.resolved_values.store(0, Ordering::Relaxed);
		let mut errors = std::mem::take(&mut *self.field_errors.lock().expect("field errors lock"));
		let unlisted = self.unlisted_errors.swap(0, Ordering::Relaxed);
		if unlisted > 0 {
			errors.push(coded(
				format!(
					"{unlisted} more errors are not listed: a response lists the first {MAX_FIELD_ERRORS}."
				),
				None,
				INTERNAL_SERVER_ERROR,
			));
		}
		errors
	}

	/// Keep the error of a field that was nulled, if there is room for it.
	fn record(&self, error: ServerError) {
		let mut errors = self.field_errors.lock().expect("field errors lock");
		if errors.len() < MAX_FIELD_ERRORS {
			errors.push(error);
		} else {
			self.unlisted_errors.fetch_add(1, Ordering::Relaxed);
		}
	}

	/// Count the arguments of a field that is about to be resolved, once more for this row.
	///
	/// The engine has copied them already, so the bound is on what the fields that wait for their
	/// statements hold together: a field over it fails at once and gives its copy back.
	fn charge(&self, field: &Field) -> ServerResult<()> {
		if field.arguments.is_empty() {
			return Ok(());
		}
		let sizes = self.variable_sizes.get_or_init(|| variable_sizes(&self.doc, &self.variables));
		let values = argument_nodes(&field.arguments, sizes);
		let resolved = self.resolved_values.fetch_add(values, Ordering::Relaxed);
		if resolved.saturating_add(values) <= MAX_RESOLVED_VALUES {
			return Ok(());
		}
		let at = field.alias.as_ref().map_or(field.name.pos, |alias| alias.pos);
		Err(ServerError::new(
			format!(
				"The arguments of the request hold more than {MAX_RESOLVED_VALUES} values, those of a field counted once for every row it is read under."
			),
			Some(at),
		))
	}

	/// The `didResolveOperation` plugins and the start of `execute`, after validation passed.
	fn after_validation(&self, ctx: &ExtensionContext<'_>) -> Result<(), Vec<ServerError>> {
		let registry = &ctx.schema_env.registry;
		let complexity =
			query_complexity(registry, &self.doc, self.operation_name.as_deref(), &self.variables)
				.map_err(|e| vec![e])?;
		*self.complexity.lock().expect("complexity lock") = Some(complexity);
		if let Some(max) = self.limits.complexity &&
			complexity > max
		{
			return Err(vec![coded(
				format!(
					"Sorry, too complicated query! Current {complexity} is over {max} that is the max allowed complexity."
				),
				None,
				INTERNAL_SERVER_ERROR,
			)]);
		}
		if let Some(max) = self.limits.depth {
			validate_depth(&self.doc, max).map_err(|e| vec![e])?;
		}
		if let Some(max) = self.limits.aliases {
			validate_aliases(&self.doc, max).map_err(|e| vec![e])?;
		}
		self.hooks_passed.store(true, Ordering::Release);
		if self.execution_errors.is_empty() { Ok(()) } else { Err(self.execution_errors.clone()) }
	}
}

pub struct PipelineExtension;

impl ExtensionFactory for PipelineExtension {
	fn create(&self) -> Arc<dyn Extension> {
		Arc::new(Hooks)
	}
}

struct Hooks;

#[async_graphql::async_trait::async_trait]
impl Extension for Hooks {
	async fn validation(
		&self,
		ctx: &ExtensionContext<'_>,
		next: NextValidation<'_>,
	) -> Result<ValidationResult, Vec<ServerError>> {
		let result = next.run(ctx).await?;
		if let Some(state) = ctx.data_opt::<Arc<RequestState>>() {
			if !state.introspection {
				forbid_introspection(&state.doc).map_err(|e| vec![e])?;
			}
			check_int_literals(&ctx.schema_env.registry, &state.doc).map_err(|e| vec![e])?;
			state.after_validation(ctx)?;
		}
		Ok(result)
	}

	async fn execute(
		&self,
		ctx: &ExtensionContext<'_>,
		operation_name: Option<&str>,
		next: NextExecute<'_>,
	) -> Response {
		if let Some(state) = ctx.data_opt::<Arc<RequestState>>() {
			state.executed.store(true, Ordering::Release);
		}
		next.run(ctx, operation_name).await
	}

	async fn resolve(
		&self,
		ctx: &ExtensionContext<'_>,
		info: ResolveInfo<'_>,
		next: NextResolve<'_>,
	) -> ServerResult<Option<Value>> {
		let (node, nullable) = (info.path_node, !info.return_type.ends_with('!'));
		let Some(state) = ctx.data_opt::<Arc<RequestState>>() else {
			return next.run(ctx, info).await;
		};
		let resolved = match state.charge(info.field) {
			Ok(()) => next.run(ctx, info).await,
			Err(over) => Err(over),
		};
		match resolved {
			Err(mut error) => {
				if error.path.is_empty() {
					let mut path: Vec<PathSegment> = std::iter::once(node)
						.chain(node.parents())
						.map(|n| match n.segment {
							QueryPathSegment::Name(name) => PathSegment::Field(name.to_string()),
							QueryPathSegment::Index(i) => PathSegment::Index(i),
						})
						.collect();
					path.reverse();
					error.path = path;
				}
				if nullable {
					state.record(error);
					Ok(Some(Value::Null))
				} else {
					Err(error)
				}
			},
			ok => ok,
		}
	}
}
