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

use std::sync::Arc;

use crate::{
	config::Config,
	introspection::{
		model::{ColumnInfo, EnumInfo, TableInfo},
		types::{column_shape, pg_type_to_graphql},
	},
	resolvers,
	schema::{
		aggregates::{register_aggregate_types, register_grouped_aggregate_types},
		cursor::{encode_node_id, node_id_identifier},
		filters::{
			filter_type_for as scalar_filter_for, list_filter_type_for, register_scalar_filters,
		},
		inflector::{
			backward_relation_filter_name, backward_relation_name, column_enum_name,
			column_field_name, forward_relation_name, node_id_alias, singularize,
			table_to_connection_field, table_to_node_id_field, table_to_plural_type_name,
			table_to_type_name, to_screaming_snake,
		},
		metadata::register_metadata_types,
		subscriptions::register_subscriptions,
		value_types::register_value_types,
	},
	sql::{
		filter::{ArrayColumn, BackwardRelInfo, FilterContext, ForwardRelInfo, TableFilterInfo},
		values::{null_on_error, output_value},
	},
};
use async_graphql::{Value as GqlValue, dynamic::*};
use deadpool_postgres::Pool;
use std::collections::HashSet;
use tracing::warn;

/// Guards against duplicate field names on a single GraphQL object.
///
/// `async-graphql`'s `Object::field` / `InputObject::field` **panic** on a duplicate
/// name, which turns any schema quirk into a process abort at startup.  Those quirks
/// are outside our control: a SubQuery entity rename leaves the old table behind with
/// its `@foreignFieldName` smart tag still pointing at a live parent, two `@derivedFrom`
/// relations can inflect to the same name, and a table can shadow a built-in root field.
/// Skipping the later field with a warning keeps the rest of the API serving.
struct FieldNames {
	owner: String,
	seen: HashSet<String>,
}

impl FieldNames {
	fn new(owner: impl Into<String>) -> Self {
		Self { owner: owner.into(), seen: HashSet::new() }
	}

	/// Records `name`, returning `true` when it is new and `false` (with a warning) when
	/// it collides with a field already added to this object.
	fn claim(&mut self, name: &str) -> bool {
		if self.seen.insert(name.to_string()) {
			return true;
		}
		warn!(
			graphql_type = %self.owner,
			field = %name,
			"Duplicate GraphQL field name — skipping the later definition. Check for stale \
			 tables left behind by an entity rename, or two relations that inflect to the same \
			 name."
		);
		false
	}
}

/// Build the complete dynamic GraphQL schema from an introspected set of tables.
///
/// `historical_arg_name` controls whether historical tables expose a `blockHeight`
/// or `timestamp` argument. TS reads `historicalStateEnabled` from `_metadata`;
/// if `"timestamp"`, this should be `"timestamp"`, otherwise `"blockHeight"`.
pub fn build_schema(
	tables: &[TableInfo],
	enums: &[EnumInfo],
	pool: Arc<Pool>,
	cfg: Arc<Config>,
	historical_arg_name: &str,
	search_functions: &[crate::introspection::SearchFunction],
) -> anyhow::Result<Schema> {
	// ── Register scalars ─────────────────────────────────────────────────────
	let subscription_root = if cfg.subscription { Some("Subscription") } else { None };
	let mut builder = Schema::build("Query", None, subscription_root)
		.register(Scalar::new("BigInt"))
		.register(Scalar::new("BigFloat"))
		.register(Scalar::new("Cursor"))
		.register(Scalar::new("Date"))
		.register(Scalar::new("Datetime"))
		.register(Scalar::new("JSON"));

	// ── Shared types ─────────────────────────────────────────────────────────
	builder = register_scalar_filters(builder);
	builder = register_value_types(builder);
	builder = register_metadata_types(builder);
	builder = register_page_info(builder);
	builder = register_mutation_type_enum(builder);
	builder = register_null_order(builder);
	builder = register_node_interface(builder);

	// ── Enum types and their filter input types ───────────────────────────────
	for enum_info in enums {
		builder = register_enum_type(enum_info, builder);
	}

	// ── Per-entity types ─────────────────────────────────────────────────────
	// Relation metadata for every table, shared by all connection resolvers so a
	// filter can follow relations to any depth.
	let filter_ctx = Arc::new(build_filter_context(tables, &cfg.name, cfg.no_historical));
	// Resolvers that fetch a row look the table up here to build its `SELECT` list.
	builder = builder.data(filter_ctx.clone());

	for table in tables {
		builder =
			register_table_types(table, tables, enums, builder, cfg.clone(), filter_ctx.clone());
	}

	// ── Root Query type ───────────────────────────────────────────────────────
	// `node()` finds the table a nodeId belongs to by what the nodeId starts with.
	let node_tables = Arc::new(resolvers::single::NodeTables::new(filter_ctx.infos.values()));

	let mut query = Object::new("Query").implement("Node");
	let mut query_fields = FieldNames::new("Query");
	// Reserve the built-in root fields first: they are part of the PostGraphile contract,
	// so a table whose inflected name collides with one loses rather than aborting startup.
	for reserved in ["query", "nodeId", "_bigIntFilters", "node", "_metadata", "_metadatas"] {
		query_fields.claim(reserved);
	}
	for table in tables {
		let type_name = table_to_type_name(&table.name);
		let plural_type_name = table_to_plural_type_name(&table.name);
		let connection_field = table_to_connection_field(&table.name);
		let connection_type = format!("{plural_type_name}Connection");
		let filter_type = format!("{type_name}Filter");
		let orderby_enum = format!("{plural_type_name}OrderBy");
		let distinct_enum = format!("{}_distinct_enum", &table.name);
		let cfg_clone = cfg.clone();
		let is_historical = table.is_historical && !cfg.no_historical;
		let col_names: Vec<String> = table.columns.iter().map(|c| c.name.clone()).collect();

		// Build FK field → column map for selective SELECT (forward relations)
		let fk_field_to_col: std::collections::HashMap<String, String> = table
			.foreign_keys
			.iter()
			.map(|fk| (forward_relation_name(table, fk), fk.column.clone()))
			.collect();
		let fk_field_to_col = Arc::new(fk_field_to_col);

		// Connection (list) query
		let mut conn_field = Field::new(&connection_field, TypeRef::named_nn(&connection_type), {
			let table_name = table.name.clone();
			let cfg = cfg_clone.clone();
			let col_names = col_names.clone();
			let primary_keys = table.primary_keys.clone();
			let filter_ctx = filter_ctx.clone();
			let fk_map = fk_field_to_col.clone();
			move |ctx| {
				let table_name = table_name.clone();
				let cfg = cfg.clone();
				let col_names = col_names.clone();
				let primary_keys = primary_keys.clone();
				let filter_ctx = filter_ctx.clone();
				let fk_map = fk_map.clone();
				FieldFuture::new(async move {
					let maybe = resolvers::connection::resolve_connection_ctx(
						&ctx,
						&table_name,
						&cfg,
						is_historical,
						&col_names,
						&primary_keys,
						&filter_ctx,
						&fk_map,
					)
					.await?;
					Ok(maybe.map(FieldValue::owned_any))
				})
			}
		})
		.argument(InputValue::new("first", TypeRef::named(TypeRef::INT)))
		.argument(InputValue::new("last", TypeRef::named(TypeRef::INT)))
		.argument(InputValue::new("after", TypeRef::named("Cursor")))
		.argument(InputValue::new("before", TypeRef::named("Cursor")))
		.argument(InputValue::new("offset", TypeRef::named(TypeRef::INT)))
		.argument(InputValue::new("orderBy", TypeRef::named_nn_list(&orderby_enum)))
		.argument(InputValue::new("filter", TypeRef::named(&filter_type)))
		.argument(InputValue::new("distinct", TypeRef::named_nn_list(&distinct_enum)))
		.argument(InputValue::new("orderByNull", TypeRef::named("NullOrder")));

		if is_historical {
			for arg in historical_args(historical_arg_name) {
				conn_field = conn_field.argument(arg);
			}
		}

		if query_fields.claim(&connection_field) {
			query = query.field(conn_field);
		}

		let info = filter_ctx.infos[&table.name].clone();

		// Single-record queries: one per primary key and unique constraint, with one argument
		// per column of the key.
		for lookup in table.row_lookups() {
			if !query_fields.claim(&lookup.field) {
				continue;
			}
			let (info, columns, cfg) = (info.clone(), lookup.columns.clone(), cfg.clone());
			let mut single_fld =
				Field::new(&lookup.field, TypeRef::named(&type_name), move |ctx| {
					let (info, columns, cfg) = (info.clone(), columns.clone(), cfg.clone());
					FieldFuture::new(async move {
						// The field is nullable: a failure (an unreadable height) is `null` plus
						// an error with the field's path.
						let maybe = resolvers::single::resolve_lookup(
							&ctx,
							&info,
							&columns,
							&cfg,
							is_historical,
						)
						.await;
						Ok(null_on_error(&ctx, true, maybe)?.map(FieldValue::owned_any))
					})
				});
			for column in &lookup.columns {
				if let Some(col) = table.column(column) {
					single_fld = single_fld.argument(InputValue::new(
						column_field_name(column),
						TypeRef::named_nn(column_gql_type(col)),
					));
				}
			}

			// Historical tables expose the same blockHeight/timestamp argument as the
			// connection field so a specific version can be requested by key.
			if is_historical {
				// The name `@subql/query` takes has the open version as its default: only an
				// explicit `null` reads no version.
				for (i, arg) in historical_args(historical_arg_name).enumerate() {
					single_fld = single_fld.argument(if i == 0 {
						arg.default_value(GqlValue::String("9223372036854775807".to_string()))
					} else {
						arg
					});
				}
			}

			query = query.field(single_fld);
		}

		// {entity}ByNodeId query: only a table with a primary key has a nodeId.
		let by_node_id_field = table_to_node_id_field(&table.name);
		if !table.primary_keys.is_empty() && query_fields.claim(&by_node_id_field) {
			let (info, nodes, cfg) = (info.clone(), node_tables.clone(), cfg.clone());
			query = query.field(
				Field::new(&by_node_id_field, TypeRef::named(&type_name), move |ctx| {
					let (info, nodes, cfg) = (info.clone(), nodes.clone(), cfg.clone());
					FieldFuture::new(async move {
						let maybe =
							resolvers::single::resolve_by_node_id(&ctx, &nodes, &info, &cfg)
								.await?;
						Ok(maybe.map(FieldValue::owned_any))
					})
				})
				.argument(InputValue::new("nodeId", TypeRef::named_nn(TypeRef::ID)))
				// Accepted for symmetry with the connections; one row has nothing to be distinct
				// in.
				.argument(
					InputValue::new("distinct", TypeRef::named_list(&distinct_enum))
						.default_value(GqlValue::Null),
				),
			);
		}
	}

	// ── PostGraphile root compatibility fields ────────────────────────────────
	// `query: Query` — PostGraphile exposes the root Query as a self-referential
	// field for compatibility with some GraphQL clients.
	query = query.field(Field::new("query", TypeRef::named_nn("Query"), |_ctx| {
		FieldFuture::new(async move { Ok(Some(FieldValue::owned_any(serde_json::Value::Null))) })
	}));

	// `nodeId: ID!` — the root Query is a `Node` too, and its id is `query`.
	query = query.field(Field::new("nodeId", TypeRef::named_nn(TypeRef::ID), |_ctx| {
		FieldFuture::new(async move { Ok(Some(GqlValue::String("query".to_string()))) })
	}));

	// ── Anchor scalar filter types that have no column references ─────────────
	// async-graphql prunes registered input types that are not reachable from
	// the schema root.  PostGraphile always includes all scalar filter types;
	// reference BigIntFilter via an internal field argument so it survives.
	query = query.field(
		Field::new("_bigIntFilters", TypeRef::named(TypeRef::BOOLEAN), |_ctx| {
			FieldFuture::new(async move { Ok(None::<FieldValue>) })
		})
		.argument(InputValue::new("filter", TypeRef::named("BigIntFilter"))),
	);

	// ── node(nodeId: ID!): Node root query ───────────────────────────────────
	// Decodes the PostGraphile-compatible nodeId [table alias, ...primary key], fetches the row
	// by its primary key and returns it with the concrete type, so inline fragments
	// (`... on AssetTeleported { id }`) work. `query` is the root Query itself; a nodeId that
	// is malformed or finds nothing is `null`, not an error.
	{
		let cfg_node = cfg.clone();
		let node_tables = node_tables.clone();
		query = query.field(
			Field::new("node", TypeRef::named("Node"), move |ctx| {
				let cfg = cfg_node.clone();
				let node_tables = node_tables.clone();
				FieldFuture::new(async move {
					if ctx.args.get("nodeId").and_then(|v| v.string().ok()) == Some("query") {
						let root = FieldValue::owned_any(serde_json::Value::Null);
						return Ok(Some(FieldValue::with_type(root, "Query")));
					}
					let found = resolvers::single::resolve_node(&ctx, &node_tables, &cfg).await?;
					Ok(found.map(|(row, table)| {
						FieldValue::with_type(
							FieldValue::owned_any(row),
							table_to_type_name(&table.name),
						)
					}))
				})
			})
			.argument(InputValue::new("nodeId", TypeRef::named_nn(TypeRef::ID))),
		);
	}

	// ── _metadata queries ─────────────────────────────────────────────────────
	{
		let cfg_m = cfg.clone();
		query = query.field(
			Field::new("_metadata", TypeRef::named("_Metadata"), move |ctx| {
				let cfg = cfg_m.clone();
				FieldFuture::new(async move {
					// Both fields are nullable: a failure is `null` plus an error with a path.
					let maybe = resolvers::metadata::resolve_metadata(&ctx, &cfg).await;
					Ok(null_on_error(&ctx, true, maybe)?.map(FieldValue::owned_any))
				})
			})
			.argument(InputValue::new("chainId", TypeRef::named(TypeRef::STRING))),
		);

		let cfg_m2 = cfg.clone();
		query = query.field(
			Field::new("_metadatas", TypeRef::named("_Metadatas"), move |ctx| {
				let cfg = cfg_m2.clone();
				FieldFuture::new(async move {
					let maybe = resolvers::metadata::resolve_metadatas(&ctx, &cfg).await;
					Ok(null_on_error(&ctx, true, maybe)?.map(FieldValue::owned_any))
				})
			})
			.argument(InputValue::new("after", TypeRef::named("Cursor")))
			.argument(InputValue::new("before", TypeRef::named("Cursor"))),
		);
	}

	// ── Fulltext search queries ───────────────────────────────────────────────
	for search_fn in search_functions {
		// Find the table this search function returns.
		let table_info = tables.iter().find(|t| t.name == search_fn.returns_table);
		if table_info.is_none() {
			continue;
		}
		if !query_fields.claim(&search_fn.graphql_name) {
			continue;
		}

		let plural_type_name = table_to_plural_type_name(&search_fn.returns_table);
		let connection_type = format!("{plural_type_name}Connection");
		let pg_func = search_fn.pg_name.clone();
		let returns_table = search_fn.returns_table.clone();
		let cfg_s = cfg.clone();

		query = query.field(
			Field::new(&search_fn.graphql_name, TypeRef::named_nn(&connection_type), move |ctx| {
				let cfg = cfg_s.clone();
				let pg_func = pg_func.clone();
				let returns_table = returns_table.clone();
				FieldFuture::new(async move {
					let maybe =
						resolvers::search::resolve_search(&ctx, &pg_func, &returns_table, &cfg)
							.await?;
					Ok(maybe.map(FieldValue::owned_any))
				})
			})
			.argument(InputValue::new("search", TypeRef::named_nn(TypeRef::STRING)))
			.argument(InputValue::new("first", TypeRef::named(TypeRef::INT)))
			.argument(InputValue::new("offset", TypeRef::named(TypeRef::INT))),
		);
	}

	builder = builder.register(query);

	// ── Subscriptions (optional) ──────────────────────────────────────────────
	if cfg.subscription {
		builder = register_subscriptions(tables, pool.clone(), cfg.clone(), builder);
	}

	builder.finish().map_err(|e| anyhow::anyhow!("Schema build error: {e}"))
}

/// The arguments with which a historical table is read at a point in history: the name
/// `@subql/query` exposes (`timestamp` or `blockHeight`, see `historical_arg_name`) and, for
/// `timestamp`, also `blockHeight`, which this service took before. Resolvers accept either.
fn historical_args(name: &str) -> impl Iterator<Item = InputValue> {
	let names: &[&str] =
		if name == "timestamp" { &["timestamp", "blockHeight"] } else { &["blockHeight"] };
	names.iter().map(|name| InputValue::new(*name, TypeRef::named(TypeRef::STRING)))
}

// ── Helper: PageInfo ─────────────────────────────────────────────────────────

fn register_page_info(builder: SchemaBuilder) -> SchemaBuilder {
	builder.register(
		Object::new("PageInfo")
			.field(Field::new("startCursor", TypeRef::named("Cursor"), |ctx| {
				FieldFuture::new(async move {
					let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
					Ok(parent
						.get("startCursor")
						.and_then(|v| v.as_str().map(|s| GqlValue::String(s.to_string()))))
				})
			}))
			.field(Field::new("endCursor", TypeRef::named("Cursor"), |ctx| {
				FieldFuture::new(async move {
					let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
					Ok(parent
						.get("endCursor")
						.and_then(|v| v.as_str().map(|s| GqlValue::String(s.to_string()))))
				})
			}))
			.field(Field::new("hasNextPage", TypeRef::named_nn(TypeRef::BOOLEAN), |ctx| {
				FieldFuture::new(async move {
					let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
					let v = parent.get("hasNextPage").and_then(|v| v.as_bool()).unwrap_or(false);
					Ok(Some(GqlValue::Boolean(v)))
				})
			}))
			.field(Field::new("hasPreviousPage", TypeRef::named_nn(TypeRef::BOOLEAN), |ctx| {
				FieldFuture::new(async move {
					let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
					let v =
						parent.get("hasPreviousPage").and_then(|v| v.as_bool()).unwrap_or(false);
					Ok(Some(GqlValue::Boolean(v)))
				})
			})),
	)
}

fn register_mutation_type_enum(builder: SchemaBuilder) -> SchemaBuilder {
	builder.register(
		Enum::new("MutationType")
			.item(EnumItem::new("INSERT"))
			.item(EnumItem::new("UPDATE"))
			.item(EnumItem::new("DELETE")),
	)
}

fn register_null_order(builder: SchemaBuilder) -> SchemaBuilder {
	builder.register(
		Enum::new("NullOrder")
			.item(EnumItem::new("NULLS_FIRST"))
			.item(EnumItem::new("NULLS_LAST")),
	)
}

fn register_node_interface(builder: SchemaBuilder) -> SchemaBuilder {
	// PostGraphile's Node interface uses `id: ID!` where `id` is the base64 nodeId.
	// In omnihedron, this is exposed as `nodeId: ID!` on every entity type.
	builder.register(
		Interface::new("Node").field(InterfaceField::new("nodeId", TypeRef::named_nn(TypeRef::ID))),
	)
}

/// Register a dynamic enum type and its corresponding `{Name}Filter` input type.
fn register_enum_type(enum_info: &EnumInfo, mut builder: SchemaBuilder) -> SchemaBuilder {
	// ── Enum type ────────────────────────────────────────────────────────────
	let mut gql_enum = Enum::new(&enum_info.display_name);
	for value in &enum_info.values {
		gql_enum = gql_enum.item(EnumItem::new(value));
	}
	builder = builder.register(gql_enum);

	// ── Filter input type ────────────────────────────────────────────────────
	let filter_name = format!("{}Filter", enum_info.display_name);
	let enum_type_name = enum_info.display_name.clone();
	let filter_obj = InputObject::new(&filter_name)
		.field(InputValue::new("equalTo", TypeRef::named(&enum_type_name)))
		.field(InputValue::new("notEqualTo", TypeRef::named(&enum_type_name)))
		.field(InputValue::new("isNull", TypeRef::named(TypeRef::BOOLEAN)))
		.field(InputValue::new("in", TypeRef::named_nn_list(&enum_type_name)))
		.field(InputValue::new("notIn", TypeRef::named_nn_list(&enum_type_name)));
	builder = builder.register(filter_obj);

	builder
}

// ── Per-entity type registration ─────────────────────────────────────────────

fn register_table_types(
	table: &TableInfo,
	all_tables: &[TableInfo],
	enums: &[EnumInfo],
	mut builder: SchemaBuilder,
	cfg: Arc<Config>,
	filter_ctx: Arc<FilterContext>,
) -> SchemaBuilder {
	let type_name = table_to_type_name(&table.name);
	let plural_type_name = table_to_plural_type_name(&table.name);
	let filter_type_name = format!("{type_name}Filter");
	let orderby_enum_name = format!("{plural_type_name}OrderBy");
	let distinct_enum_name = format!("{}_distinct_enum", &table.name);
	let connection_type_name = format!("{plural_type_name}Connection");
	let edge_type_name = format!("{plural_type_name}Edge");

	// ── Entity type ────────────────────────────────────────────────────────
	// A table with a primary key has a `nodeId` and is a `Node`; one without has neither.
	let has_node_id = !table.primary_keys.is_empty();
	let mut entity_obj = if has_node_id {
		Object::new(&type_name).implement("Node")
	} else {
		Object::new(&type_name)
	};
	let mut entity_fields = FieldNames::new(&type_name);

	// nodeId: PostGraphile-compatible computed field.
	// Format: base64(["<table name, pluralised>", ...primary key values]) — matches PostGraphile.
	// The primary key columns are always fetched (see `filter_columns_by_request`).
	if has_node_id {
		let alias = node_id_alias(&table.name);
		let keys: Vec<(String, bool)> = table
			.primary_keys
			.iter()
			.map(|key| (key.clone(), table.column(key).is_some_and(|c| c.udt_name == "int8")))
			.collect();
		entity_fields.claim("nodeId");
		entity_obj =
			entity_obj.field(Field::new("nodeId", TypeRef::named_nn(TypeRef::ID), move |ctx| {
				let alias = alias.clone();
				let keys = keys.clone();
				FieldFuture::new(async move {
					let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
					let identifiers: Vec<serde_json::Value> = keys
						.iter()
						.map(|(key, is_bigint)| {
							let value = parent.get(key).unwrap_or(&serde_json::Value::Null);
							node_id_identifier(value, *is_bigint)
						})
						.collect();
					Ok(Some(GqlValue::String(encode_node_id(&alias, &identifiers))))
				})
			}));
	}

	for col in table.public_columns() {
		let (base_gql_type, _) = pg_type_to_graphql(&col.pg_type, &col.udt_name);
		let (element_udt, is_list) = column_shape(&col.pg_type, &col.udt_name);
		// For enum columns use the resolved display name (for an array, its element's); fall
		// back to scalar mapping.
		let enum_name = col.enum_display_name.clone().or_else(|| {
			is_list
				.then(|| enums.iter().find(|e| e.pg_type_name == element_udt))
				.flatten()
				.map(|e| e.display_name.clone())
		});
		let gql_type: String = enum_name.clone().unwrap_or_else(|| base_gql_type.to_string());
		let is_enum = enum_name.is_some();
		let field_name = column_field_name(&col.name);
		// An array is `[T]` with nullable elements, `[T]!` when the column is `NOT NULL`.
		let type_ref = match (is_list, col.is_nullable) {
			(false, true) => TypeRef::named(&gql_type),
			(false, false) => TypeRef::named_nn(&gql_type),
			(true, true) => TypeRef::named_list(&gql_type),
			(true, false) => TypeRef::named_list_nn(&gql_type),
		};
		let col_name = col.name.clone();
		let nullable = col.is_nullable;
		if !entity_fields.claim(&field_name) {
			continue;
		}
		let mut field = Field::new(field_name, type_ref, move |ctx| {
			let col = col_name.clone();
			let gql_type = gql_type.clone();
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				let value = match parent.get(&col) {
					Some(value) => output_value(&gql_type, is_enum, is_list, value),
					None => Ok(None),
				};
				null_on_error(&ctx, nullable, value)
			})
		});
		if let Some(reason) = &col.deprecation {
			field = field.deprecation(Some(reason.as_str()));
		}
		entity_obj = entity_obj.field(field);
	}

	// ── Forward relation fields (FK → single related record) ───────────────
	for fk in &table.foreign_keys {
		let related_type = table_to_type_name(&fk.foreign_table);
		let field_name = forward_relation_name(table, fk); // e.g. author (from author_id)
		if !entity_fields.claim(&field_name) {
			continue;
		}
		let fk_col = fk.column.clone();
		let foreign_table = fk.foreign_table.clone();
		// Determine whether the related table is historical so the resolver can
		// apply `_block_range` filtering when a blockHeight is inherited.
		let foreign_info = all_tables.iter().find(|t| t.name == fk.foreign_table);
		let foreign_is_historical =
			foreign_info.map(|t| t.is_historical).unwrap_or(false) && !cfg.no_historical;
		let foreign_columns: Vec<String> = foreign_info
			.map(|t| t.columns.iter().map(|c| c.name.clone()).collect())
			.unwrap_or_default();
		// Relation field → FK column on the related table, so a nested forward relation
		// still gets the column it resolves off.
		let foreign_fk_fields: Arc<std::collections::HashMap<String, String>> = Arc::new(
			foreign_info
				.map(|t| {
					t.foreign_keys
						.iter()
						.map(|fk| (forward_relation_name(t, fk), fk.column.clone()))
						.collect()
				})
				.unwrap_or_default(),
		);

		entity_obj =
			entity_obj.field(Field::new(field_name, TypeRef::named(&related_type), move |ctx| {
				let fk_col = fk_col.clone();
				let foreign_table = foreign_table.clone();
				let foreign_columns = foreign_columns.clone();
				let foreign_fk_fields = foreign_fk_fields.clone();
				FieldFuture::new(async move {
					let maybe = resolvers::relations::resolve_forward_relation(
						&ctx,
						&foreign_table,
						&fk_col,
						foreign_is_historical,
						&foreign_columns,
						&foreign_fk_fields,
					)
					.await?;
					Ok(maybe.map(FieldValue::owned_any))
				})
			}));
	}

	// ── Backward relation fields (child → parent connection or single) ────
	for other_table in all_tables {
		for fk in &other_table.foreign_keys {
			if fk.foreign_table == table.name {
				let child_type_name = table_to_type_name(&other_table.name);
				let child_plural_type_name = table_to_plural_type_name(&other_table.name);
				// One definition of the field name for both the single and the list form.
				let field_name = backward_relation_name(table, other_table, fk);
				let child_table = other_table.name.clone();
				let fk_col = fk.column.clone();
				let cfg_clone = cfg.clone();
				let child_is_historical = other_table.is_historical && !cfg.no_historical;

				// One-to-one: FK column has a unique constraint → single record field
				let is_unique = other_table.is_column_unique(&fk.column);

				if is_unique {
					if !entity_fields.claim(&field_name) {
						continue;
					}

					// Single record backward relation (one-to-one)
					entity_obj = entity_obj.field(Field::new(
						field_name,
						TypeRef::named(&child_type_name),
						move |ctx| {
							let child_table = child_table.clone();
							let fk_col = fk_col.clone();
							FieldFuture::new(async move {
								let maybe = resolvers::relations::resolve_backward_single(
									&ctx,
									&child_table,
									&fk_col,
									child_is_historical,
								)
								.await?;
								Ok(maybe.map(FieldValue::owned_any))
							})
						},
					));
				} else {
					if !entity_fields.claim(&field_name) {
						continue;
					}

					// Many backward relation (one-to-many) → connection
					let child_conn_type = format!("{child_plural_type_name}Connection");
					let child_filter_type = format!("{child_type_name}Filter");
					let child_orderby_enum = format!("{child_plural_type_name}OrderBy");
					let child_distinct_enum = format!("{}_distinct_enum", &other_table.name);
					let child_primary_keys = other_table.primary_keys.clone();
					let filter_ctx = filter_ctx.clone();

					entity_obj = entity_obj.field(
						Field::new(field_name, TypeRef::named_nn(&child_conn_type), move |ctx| {
							let child_table = child_table.clone();
							let fk_col = fk_col.clone();
							let cfg = cfg_clone.clone();
							let child_primary_keys = child_primary_keys.clone();
							let filter_ctx = filter_ctx.clone();
							FieldFuture::new(async move {
								let maybe = resolvers::relations::resolve_backward_relation(
									&ctx,
									&child_table,
									&fk_col,
									child_is_historical,
									&child_primary_keys,
									&cfg,
									&filter_ctx,
								)
								.await?;
								Ok(maybe.map(FieldValue::owned_any))
							})
						})
						.argument(InputValue::new("first", TypeRef::named(TypeRef::INT)))
						.argument(InputValue::new("last", TypeRef::named(TypeRef::INT)))
						.argument(InputValue::new("offset", TypeRef::named(TypeRef::INT)))
						.argument(InputValue::new("after", TypeRef::named("Cursor")))
						.argument(InputValue::new("before", TypeRef::named("Cursor")))
						.argument(InputValue::new(
							"orderBy",
							TypeRef::named_nn_list(&child_orderby_enum),
						))
						.argument(InputValue::new("filter", TypeRef::named(&child_filter_type)))
						.argument(InputValue::new(
							"distinct",
							TypeRef::named_nn_list(&child_distinct_enum),
						))
						.argument(InputValue::new("orderByNull", TypeRef::named("NullOrder"))),
					);
				}
			}
		}
	}

	// ── Many-to-many relation fields (via junction tables) ───────────────
	for junction in all_tables {
		if !junction.is_junction_table() {
			continue;
		}
		let fks = &junction.foreign_keys;
		// For each pair of FKs in the junction table, if one points to this table,
		// the other is the target. Register a shortcut field on this entity.
		// A self-referencing junction (both FKs point at this table) would otherwise
		// register the same field name twice — once per iteration — so only the first
		// FK gets a shortcut field.
		let self_referencing = fks[0].foreign_table == fks[1].foreign_table;
		for (i, fk) in fks.iter().enumerate() {
			if fk.foreign_table != table.name {
				continue;
			}
			if self_referencing && i == 1 {
				continue;
			}
			let other_fk = &fks[1 - i]; // the other FK
			let target_plural = table_to_plural_type_name(&other_fk.foreign_table);
			let target_conn = format!("{target_plural}Connection");
			let field_name = table_to_connection_field(&other_fk.foreign_table);
			if !entity_fields.claim(&field_name) {
				continue;
			}
			let junction_name = junction.name.clone();
			let fk_to_source = fk.column.clone();
			let fk_to_target = other_fk.column.clone();
			let target_table = other_fk.foreign_table.clone();
			let cfg_clone = cfg.clone();

			entity_obj = entity_obj.field(
				Field::new(&field_name, TypeRef::named_nn(&target_conn), move |ctx| {
					let junction = junction_name.clone();
					let fk_src = fk_to_source.clone();
					let fk_tgt = fk_to_target.clone();
					let target = target_table.clone();
					let cfg = cfg_clone.clone();
					FieldFuture::new(async move {
						let maybe = resolvers::relations::resolve_many_to_many(
							&ctx, &junction, &fk_src, &fk_tgt, &target, &cfg,
						)
						.await?;
						Ok(maybe.map(FieldValue::owned_any))
					})
				})
				.argument(InputValue::new("first", TypeRef::named(TypeRef::INT)))
				.argument(InputValue::new("last", TypeRef::named(TypeRef::INT)))
				.argument(InputValue::new("offset", TypeRef::named(TypeRef::INT))),
			);
		}
	}

	builder = builder.register(entity_obj);

	// ── Edge type ──────────────────────────────────────────────────────────
	let edge_obj = Object::new(&edge_type_name)
		.field(Field::new("cursor", TypeRef::named_nn("Cursor"), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				Ok(parent
					.get("cursor")
					.and_then(|v| v.as_str())
					.map(|s| GqlValue::String(s.to_string())))
			})
		}))
		.field(Field::new("node", TypeRef::named_nn(&type_name), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				Ok(parent.get("node").cloned().map(FieldValue::owned_any))
			})
		}));
	builder = builder.register(edge_obj);

	// ── Connection type ────────────────────────────────────────────────────
	// The connection resolver returns serde_json::Value; nested fields use
	// try_downcast_ref::<serde_json::Value>().  For list fields we use
	// FieldValue::list() so each element is individually accessible.
	let mut conn_obj = Object::new(&connection_type_name)
		.field(Field::new("nodes", TypeRef::named_nn_list_nn(&type_name), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				let nodes: Vec<serde_json::Value> =
					parent.get("nodes").and_then(|v| v.as_array()).cloned().unwrap_or_default();
				Ok(Some(FieldValue::list(nodes.into_iter().map(FieldValue::owned_any))))
			})
		}))
		.field(Field::new("edges", TypeRef::named_nn_list_nn(&edge_type_name), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				let edges: Vec<serde_json::Value> =
					parent.get("edges").and_then(|v| v.as_array()).cloned().unwrap_or_default();
				Ok(Some(FieldValue::list(edges.into_iter().map(FieldValue::owned_any))))
			})
		}))
		.field(Field::new("pageInfo", TypeRef::named_nn("PageInfo"), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				Ok(parent.get("pageInfo").cloned().map(FieldValue::owned_any))
			})
		}))
		.field(Field::new("totalCount", TypeRef::named_nn(TypeRef::INT), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				Ok(parent
					.get("totalCount")
					.and_then(|v| v.as_i64())
					.map(|n| GqlValue::Number(n.into())))
			})
		}));

	if cfg.aggregate {
		let (new_builder, agg_type_name, numeric_cols, all_cols) =
			register_aggregate_types(table, builder);
		builder = new_builder;

		// Clone before moving into closures so grouped aggregates can share them.
		let numeric_cols_gagg = numeric_cols.clone();
		let all_cols_gagg = all_cols.clone();

		conn_obj =
			conn_obj.field(Field::new("aggregates", TypeRef::named(&agg_type_name), move |ctx| {
				let num_cols = numeric_cols.clone();
				let all = all_cols.clone();
				FieldFuture::new(async move {
					let maybe =
						resolvers::aggregates::resolve_aggregates(&ctx, &num_cols, &all).await?;
					Ok(maybe.map(FieldValue::owned_any))
				})
			}));

		let (new_builder, agg_group_type_name, group_by_enum_name) =
			register_grouped_aggregate_types(table, builder);
		builder = new_builder;

		conn_obj = conn_obj.field(
			Field::new(
				"groupedAggregates",
				TypeRef::named_nn_list(&agg_group_type_name),
				move |ctx| {
					let num_cols = numeric_cols_gagg.clone();
					let all = all_cols_gagg.clone();
					FieldFuture::new(async move {
						let maybe = resolvers::aggregates::resolve_grouped_aggregates(
							&ctx, &num_cols, &all,
						)
						.await?;
						match maybe {
							Some(serde_json::Value::Array(groups)) => Ok(Some(FieldValue::list(
								groups.into_iter().map(FieldValue::owned_any),
							))),
							_ => Ok(Some(FieldValue::list(std::iter::empty::<FieldValue>()))),
						}
					})
				},
			)
			.argument(InputValue::new("groupBy", TypeRef::named_nn_list(&group_by_enum_name))),
		);
	}

	builder = builder.register(conn_obj);

	// ── Filter input type ──────────────────────────────────────────────────
	let mut filter_obj = InputObject::new(&filter_type_name)
		.field(InputValue::new("and", TypeRef::named_nn_list(&filter_type_name)))
		.field(InputValue::new("or", TypeRef::named_nn_list(&filter_type_name)))
		.field(InputValue::new("not", TypeRef::named(&filter_type_name)));
	let mut filter_fields = FieldNames::new(&filter_type_name);
	for reserved in ["and", "or", "not"] {
		filter_fields.claim(reserved);
	}

	for col in table.public_columns() {
		let field_name = column_field_name(&col.name);
		if !filter_fields.claim(&field_name) {
			continue;
		}
		let field_filter: String = if let Some(display_name) = &col.enum_display_name {
			format!("{display_name}Filter")
		} else if let Some(element_udt) = array_element_udt(col) {
			// Array column: use list filter based on element type.
			let (element_gql_type, _) = pg_type_to_graphql("", element_udt);
			list_filter_type_for(element_gql_type).to_string()
		} else {
			let (base_gql_type, _) = pg_type_to_graphql(&col.pg_type, &col.udt_name);
			scalar_filter_for(base_gql_type).to_string()
		};
		filter_obj = filter_obj.field(InputValue::new(field_name, TypeRef::named(field_filter)));
	}

	// ── Forward relation filters + Exists filters ─────────────────────────
	for fk in &table.foreign_keys {
		let foreign_type = table_to_type_name(&fk.foreign_table);
		let fk_field_name = forward_relation_name(table, fk);
		// Forward filter: e.g. `testAuthors: TestAuthorFilter`
		let foreign_filter = format!("{foreign_type}Filter");
		if filter_fields.claim(&fk_field_name) {
			filter_obj =
				filter_obj.field(InputValue::new(&fk_field_name, TypeRef::named(&foreign_filter)));
		}
		// Exists filter: e.g. `testAuthorsExists: Boolean`
		let exists_field = format!("{fk_field_name}Exists");
		if filter_fields.claim(&exists_field) {
			filter_obj =
				filter_obj.field(InputValue::new(&exists_field, TypeRef::named(TypeRef::BOOLEAN)));
		}
	}

	// ── Backward relation (ToMany) filters ────────────────────────────────
	for other_table in all_tables {
		for fk in &other_table.foreign_keys {
			if fk.foreign_table == table.name {
				let child_type = table_to_type_name(&other_table.name);
				let child_filter = format!("{child_type}Filter");
				let to_many_filter_name = format!("{type_name}ToMany{child_type}Filter");
				let rel_field_name = backward_relation_filter_name(table, other_table, fk);

				if !filter_fields.claim(&rel_field_name) {
					continue;
				}

				// Register the ToMany filter input type (some/none/every)
				let to_many_obj = InputObject::new(&to_many_filter_name)
					.field(InputValue::new("some", TypeRef::named(&child_filter)))
					.field(InputValue::new("none", TypeRef::named(&child_filter)))
					.field(InputValue::new("every", TypeRef::named(&child_filter)));
				builder = builder.register(to_many_obj);

				filter_obj = filter_obj
					.field(InputValue::new(&rel_field_name, TypeRef::named(&to_many_filter_name)));
			}
		}
	}

	builder = builder.register(filter_obj);

	// ── OrderBy enum ───────────────────────────────────────────────────────
	let mut orderby = Enum::new(&orderby_enum_name).item(EnumItem::new("NATURAL"));
	for col in table.public_columns() {
		let upper = column_enum_name(&col.name);
		orderby = orderby
			.item(EnumItem::new(format!("{upper}_ASC")))
			.item(EnumItem::new(format!("{upper}_DESC")));
	}

	// ── Aggregate orderBy enum values (PgOrderByAggregatesPlugin) ─────────
	// For each backward relation, add COUNT and per-numeric-column aggregate variants.
	for other_table in all_tables {
		for fk in &other_table.foreign_keys {
			if fk.foreign_table == table.name {
				let child_upper = to_screaming_snake(&other_table.name);
				let fk_upper = to_screaming_snake(&fk.column);
				let prefix = format!("{child_upper}_BY_{fk_upper}");

				// Count aggregate
				orderby = orderby
					.item(EnumItem::new(format!("{prefix}_COUNT_ASC")))
					.item(EnumItem::new(format!("{prefix}_COUNT_DESC")));

				// Per-numeric-column aggregates
				for col in other_table.public_columns() {
					let (_, is_numeric) = pg_type_to_graphql(&col.pg_type, &col.udt_name);
					if is_numeric {
						let col_upper = column_enum_name(&col.name);
						for agg in &["SUM", "AVERAGE", "MIN", "MAX"] {
							orderby = orderby
								.item(EnumItem::new(format!("{prefix}_{agg}_{col_upper}_ASC")))
								.item(EnumItem::new(format!("{prefix}_{agg}_{col_upper}_DESC")));
						}
					}
				}
			}
		}
	}

	// ── Forward relation scalar orderBy (pg-order-by-related) ────────────
	// For each FK on this table, add ordering by any public column on the
	// referenced parent table.  Uses double-underscore `__` separator to
	// distinguish from aggregate ordering (single underscore).
	// Pattern: {SINGULAR_FOREIGN_TABLE}_BY_{FK_COL}__{TARGET_COL}_ASC/DESC
	for fk in &table.foreign_keys {
		if let Some(foreign_table) = all_tables.iter().find(|t| t.name == fk.foreign_table) {
			let singular_upper = to_screaming_snake(&singularize(&foreign_table.name));
			let fk_upper = to_screaming_snake(&fk.column);
			for col in foreign_table.public_columns() {
				let col_upper = column_enum_name(&col.name);
				orderby = orderby
					.item(EnumItem::new(format!("{singular_upper}_BY_{fk_upper}__{col_upper}_ASC")))
					.item(EnumItem::new(format!(
						"{singular_upper}_BY_{fk_upper}__{col_upper}_DESC"
					)));
			}
		}
	}

	builder = builder.register(orderby);

	// ── Distinct enum ──────────────────────────────────────────────────────
	let mut distinct = Enum::new(&distinct_enum_name);
	for col in table.public_columns() {
		// The reference only upper-cases the column name here; unlike `orderBy` it does not
		// separate the words (`chainId` is `CHAINID`).
		distinct = distinct.item(EnumItem::new(to_screaming_snake(&col.name)));
	}
	builder = builder.register(distinct);

	builder
}

// ── Filter context builder ────────────────────────────────────────────────────

/// The element type (`udt_name` without its leading `_`) of an array column, or
/// `None` for any other column. Decides both the column's filter input type and
/// how the SQL builder treats it, so the two cannot disagree.
fn array_element_udt(col: &ColumnInfo) -> Option<&str> {
	if col.enum_display_name.is_some() {
		return None;
	}
	col.udt_name.strip_prefix('_')
}

/// Build the filter metadata of every table, keyed by table name.
fn build_filter_context(tables: &[TableInfo], schema: &str, no_historical: bool) -> FilterContext {
	FilterContext {
		tables: tables
			.iter()
			.map(|table| {
				(table.name.clone(), table_filter_info(table, tables, schema, no_historical))
			})
			.collect(),
		infos: tables
			.iter()
			.map(|table| (table.name.clone(), Arc::new(table.clone())))
			.collect(),
	}
}

/// Filter metadata for `table`: the fields of its filter input that are not
/// plain scalar columns.
fn table_filter_info(
	table: &TableInfo,
	all_tables: &[TableInfo],
	schema: &str,
	no_historical: bool,
) -> TableFilterInfo {
	let mut ctx = TableFilterInfo::default();

	// Array columns
	for col in table.public_columns() {
		if let Some(element_udt) = array_element_udt(col) {
			ctx.array_columns.insert(
				column_field_name(&col.name),
				ArrayColumn { json_elements: matches!(element_udt, "json" | "jsonb") },
			);
		}
	}

	// Forward relations + Exists
	for fk in &table.foreign_keys {
		let field_name = forward_relation_name(table, fk);
		let foreign_is_historical = all_tables
			.iter()
			.find(|t| t.name == fk.foreign_table)
			.map(|t| t.is_historical)
			.unwrap_or(false) &&
			!no_historical;
		ctx.forward_relations.insert(
			field_name.clone(),
			ForwardRelInfo {
				schema: schema.to_string(),
				foreign_table: fk.foreign_table.clone(),
				fk_column: fk.column.clone(),
				foreign_pk: "id".to_string(),
				is_historical: foreign_is_historical,
			},
		);
		ctx.exists_fields.insert(format!("{field_name}Exists"), fk.column.clone());
	}

	// Backward relations
	for other in all_tables {
		for fk in &other.foreign_keys {
			if fk.foreign_table == table.name {
				let rel_name = backward_relation_filter_name(table, other, fk);
				ctx.backward_relations.insert(
					rel_name,
					BackwardRelInfo {
						schema: schema.to_string(),
						child_table: other.name.clone(),
						fk_column: fk.column.clone(),
						is_historical: other.is_historical && !no_historical,
					},
				);
			}
		}
	}

	ctx
}

// ── Value helpers ─────────────────────────────────────────────────────────────

/// GraphQL type of a column: its enum, or else the scalar its database type maps to.
fn column_gql_type(col: &ColumnInfo) -> &str {
	col.enum_display_name
		.as_deref()
		.unwrap_or_else(|| pg_type_to_graphql(&col.pg_type, &col.udt_name).0)
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::introspection::model::{ColumnInfo, ForeignKey, SmartTags};
	use clap::Parser;

	fn col(name: &str) -> ColumnInfo {
		ColumnInfo {
			name: name.to_string(),
			pg_type: "text".to_string(),
			udt_name: "text".to_string(),
			is_nullable: false,
			ordinal_position: 1,
			..Default::default()
		}
	}

	fn table(name: &str, columns: Vec<ColumnInfo>, foreign_keys: Vec<ForeignKey>) -> TableInfo {
		TableInfo {
			name: name.to_string(),
			columns,
			primary_keys: vec!["id".to_string()],
			foreign_keys,
			unique_constraints: vec![],
			is_historical: false,
		}
	}

	fn fk(column: &str, foreign_table: &str, foreign_field_name: Option<&str>) -> ForeignKey {
		ForeignKey {
			constraint_name: format!("{column}_fkey"),
			column: column.to_string(),
			foreign_table: foreign_table.to_string(),
			foreign_column: "id".to_string(),
			smart_tags: SmartTags {
				foreign_field_name: foreign_field_name.map(str::to_string),
				..Default::default()
			},
		}
	}

	fn build(tables: &[TableInfo]) -> anyhow::Result<Schema> {
		let cfg = Arc::new(Config::parse_from(["omnihedron", "-n", "app"]));
		let db = crate::config::DbConfig::from_env().unwrap();
		// No connection is opened here — the pool is lazy.
		let pool = Arc::new(crate::db::create_pool(&db, &cfg, false).unwrap());
		build_schema(tables, &[], pool, cfg, "blockHeight", &[])
	}

	/// A SubQuery entity rename leaves the old table in place, still carrying the
	/// `@foreignFieldName` smart tag that targets a live parent.  Both child tables then
	/// want the same backward-relation field on the parent — this must warn and skip, not
	/// panic (`async-graphql`'s `Object::field` aborts the process on a duplicate name).
	#[test]
	fn duplicate_backward_relation_name_does_not_panic() {
		let tables = vec![
			table("liquidity_providers", vec![col("id")], vec![]),
			// Stale table left behind by the rename to ...V2.
			table(
				"liquidity_provider_balances",
				vec![col("id"), col("provider_id")],
				vec![fk("provider_id", "liquidity_providers", Some("balances"))],
			),
			table(
				"liquidity_provider_balance_v2s",
				vec![col("id"), col("provider_id")],
				vec![fk("provider_id", "liquidity_providers", Some("balances"))],
			),
		];

		let schema = build(&tables).expect("schema should build");
		let sdl = schema.sdl();
		let provider = sdl
			.split("type LiquidityProvider ")
			.nth(1)
			.and_then(|s| s.split('}').next())
			.unwrap_or_default();
		let balances_fields =
			provider.lines().filter(|l| l.trim_start().starts_with("balances(")).count();
		assert_eq!(balances_fields, 1, "one `balances` field: {provider}");
	}

	/// Both FKs of a junction table pointing at the same parent used to register the
	/// many-to-many shortcut field twice.
	#[test]
	fn self_referencing_junction_does_not_panic() {
		let tables = vec![
			table("balances", vec![col("id")], vec![]),
			table(
				"balance_transfers",
				vec![col("id"), col("from_id"), col("to_id")],
				vec![fk("from_id", "balances", None), fk("to_id", "balances", None)],
			),
		];
		build(&tables).expect("schema should build");
	}

	/// Two tables inflecting to the same root connection field must not abort startup.
	#[test]
	fn colliding_root_query_fields_do_not_panic() {
		let tables = vec![
			table("balance", vec![col("id")], vec![]),
			table("balances", vec![col("id")], vec![]),
		];
		build(&tables).expect("schema should build");
	}
}
