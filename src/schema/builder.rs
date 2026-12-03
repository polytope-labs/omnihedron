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
		model::{ColumnInfo, EnumInfo, ForeignKey, TableInfo},
		types::{column_shape, pg_type_to_graphql},
	},
	pipeline::shape::lookahead,
	resolvers,
	schema::{
		aggregates::{connection_fields, register_aggregate_types},
		cursor::{encode_node_id, node_id_identifier},
		filters::{
			build_filter_context, register_entity_filter, register_enum_filter,
			register_scalar_filters,
		},
		inflector::{
			backward_relation_connection_name, backward_relation_name, column_field_name,
			forward_relation_name, node_id_alias, table_to_connection_field,
			table_to_node_id_field, table_to_plural_type_name, table_to_single_field,
			table_to_type_name, to_camel_case, to_pascal_case,
		},
		metadata::register_metadata_types,
		ordering::{OrderContext, distinct_enum, distinct_values, order_map, order_values},
		subscriptions::register_subscriptions,
		value_types::register_value_types,
	},
	sql::{
		aggregates::{AggregateTable, Specs},
		filter::FilterContext,
		height::LATEST,
		ordering::OrderItem,
		values::{null_on_error, output_value},
	},
};
use async_graphql::{Value as GqlValue, dynamic::*};
use deadpool_postgres::Pool;
use std::collections::{HashMap, HashSet};
use tracing::warn;

/// Guards against duplicate field names on a single GraphQL object.
///
/// `async-graphql`'s `Object::field` / `InputObject::field` **panic** on a duplicate
/// name, which turns any schema quirk into a process abort at startup.  Those quirks
/// are outside our control: a SubQuery entity rename leaves the old table behind with
/// its `@foreignFieldName` smart tag still pointing at a live parent, two `@derivedFrom`
/// relations can inflect to the same name, and a table can shadow a built-in root field.
/// Skipping the later field with a warning keeps the rest of the API serving.
pub(super) struct FieldNames {
	owner: String,
	seen: HashSet<String>,
}

impl FieldNames {
	pub(super) fn new(owner: impl Into<String>) -> Self {
		Self { owner: owner.into(), seen: HashSet::new() }
	}

	/// Records `name`, returning `true` when it is new and `false` (with a warning) when
	/// it collides with a field already added to this object.
	pub(super) fn claim(&mut self, name: &str) -> bool {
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
		.register(Scalar::new("Cursor").validator(|value| matches!(value, GqlValue::String(_))))
		.register(Scalar::new("Date"))
		.register(Scalar::new("Datetime"))
		.register(Scalar::new("JSON"));

	// ── Shared types ─────────────────────────────────────────────────────────
	builder = register_scalar_filters(builder);
	builder = register_value_types(builder);
	builder = register_metadata_types(builder);
	builder = register_page_info(builder);
	if cfg.subscription {
		// Only the subscription fields use it, and the TypeScript schema has it only with them.
		builder = register_mutation_type_enum(builder);
	}
	builder = register_null_order(builder);
	builder = register_node_interface(builder);

	// ── Enum types and their filter input types ───────────────────────────────
	for enum_info in enums {
		builder = register_enum_type(enum_info, builder);
	}

	// ── Per-entity types ─────────────────────────────────────────────────────
	// Relation metadata for every table, shared by all connection resolvers so a
	// filter can follow relations to any depth.
	let filter_ctx =
		Arc::new(build_filter_context(tables, enums, &cfg.name, cfg.no_historical, cfg.aggregate));
	// Resolvers that fetch a row look the table up here to build its `SELECT` list.
	builder = builder.data(filter_ctx.clone());

	let metas = table_metas(tables, &cfg);
	for table in tables {
		builder = register_table_types(
			table,
			tables,
			enums,
			builder,
			cfg.clone(),
			filter_ctx.clone(),
			&metas,
			historical_arg_name,
		);
	}

	// ── Root Query type ───────────────────────────────────────────────────────
	// `node()` finds the table a nodeId belongs to by what the nodeId starts with.
	let infos: Vec<_> = tables.iter().map(|t| filter_ctx.infos[&t.name].clone()).collect();
	let node_tables = Arc::new(resolvers::single::NodeTables::new(&infos));

	let mut query = Object::new("Query").implement("Node");
	let mut query_fields = FieldNames::new("Query");
	// Reserve the built-in root fields first: they are part of the PostGraphile contract,
	// so a table whose inflected name collides with one loses rather than aborting startup.
	for reserved in ["query", "nodeId", "node", "_metadata", "_metadatas"] {
		query_fields.claim(reserved);
	}
	for table in tables {
		let type_name = table_to_type_name(&table.name);
		let plural_type_name = table_to_plural_type_name(&table.name);
		let connection_field = table_to_connection_field(&table.name);
		let connection_type = format!("{plural_type_name}Connection");
		let cfg_clone = cfg.clone();
		let is_historical = table.is_historical && !cfg.no_historical;
		let meta = metas[&table.name].clone();

		// Connection (list) query. Like every root field of PostGraphile it is nullable: a
		// failing list is `null` and its siblings still answer.
		let conn_field = Field::new(&connection_field, TypeRef::named(&connection_type), {
			let cfg = cfg_clone.clone();
			let filter_ctx = filter_ctx.clone();
			move |ctx| {
				let (cfg, filter_ctx, meta) = (cfg.clone(), filter_ctx.clone(), meta.clone());
				FieldFuture::new(async move {
					let source = resolvers::connection::ConnectionSource {
						table: &meta.table,
						is_historical,
						rows: resolvers::connection::RowSource::Table,
						fixed: vec![],
						inherited: None,
						orders: &meta.orders,
						relation_keys: &meta.relation_keys,
						edge_extras: vec![],
						extra_columns: vec![],
					};
					let value =
						resolvers::connection::resolve_connection(&ctx, source, &cfg, &filter_ctx)
							.await;
					Ok(null_on_error(&ctx, true, value.map(Some))?.map(FieldValue::owned_any))
				})
			}
		});
		let conn_field =
			connection_arguments(conn_field, &ConnectionArgs::of(table, &cfg, historical_arg_name));

		// A table that omits `all` has no root connection (`PgAllRows.js`).
		if !table.omit.all && query_fields.claim(&connection_field) {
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
				for arg in historical_args(historical_arg_name) {
					single_fld = single_fld.argument(arg);
				}
			}

			query = query.field(single_fld);
		}

		// {entity}ByNodeId query: only a table with a primary key has a nodeId.
		let by_node_id_field = table_to_node_id_field(&table.name);
		if !table.primary_keys.is_empty() && query_fields.claim(&by_node_id_field) {
			let (info, nodes, cfg) = (info.clone(), node_tables.clone(), cfg.clone());
			let mut by_node_id =
				Field::new(&by_node_id_field, TypeRef::named(&type_name), move |ctx| {
					let (info, nodes, cfg) = (info.clone(), nodes.clone(), cfg.clone());
					FieldFuture::new(async move {
						let maybe =
							resolvers::single::resolve_by_node_id(&ctx, &nodes, &info, &cfg)
								.await?;
						Ok(maybe.map(FieldValue::owned_any))
					})
				})
				.argument(InputValue::new("nodeId", TypeRef::named_nn(TypeRef::ID)));
			// Accepted for symmetry with the connections; one row has nothing to be distinct in.
			if let Some(distinct) = distinct_enum(table) {
				by_node_id = by_node_id.argument(distinct_argument(&distinct));
			}
			query = query.field(by_node_id);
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
	// A search function is a connection of its table (`PgSearchPlugin.ts` marks it
	// sortable): the arguments are those of the table's own connection, `search` aside.
	for search_fn in search_functions {
		let Some(table) = tables.iter().find(|t| t.name == search_fn.returns_table) else {
			continue;
		};
		let field_name = search_fn.graphql_name.clone();
		if !query_fields.claim(&field_name) {
			continue;
		}

		let is_historical = table.is_historical && !cfg.no_historical;
		let meta = metas[&table.name].clone();
		let search = Arc::new(resolvers::search::SearchField {
			function: search_fn.pg_name.clone(),
			table: meta.table.clone(),
			is_historical,
			orders: meta.orders.clone(),
			relation_keys: meta.relation_keys.clone(),
		});
		let cfg_s = cfg.clone();
		let filter_ctx = filter_ctx.clone();

		let args = ConnectionArgs {
			distinct: None,
			search: true,
			..ConnectionArgs::of(table, &cfg, historical_arg_name)
		};
		let field = Field::new(&field_name, TypeRef::named(&args.connection), move |ctx| {
			let (cfg, search, filter_ctx) = (cfg_s.clone(), search.clone(), filter_ctx.clone());
			FieldFuture::new(async move {
				let value =
					resolvers::search::resolve_search(&ctx, &search, &cfg, &filter_ctx).await;
				Ok(null_on_error(&ctx, true, value.map(Some))?.map(FieldValue::owned_any))
			})
		});
		query = query.field(connection_arguments(field, &args));
	}

	builder = builder.register(query);

	// ── Subscriptions (optional) ──────────────────────────────────────────────
	if cfg.subscription {
		builder = register_subscriptions(tables, pool.clone(), cfg.clone(), builder);
	}

	builder
		.extension(crate::pipeline::ext::PipelineExtension)
		.limit_recursive_depth(crate::validation::guard::MAX_RECURSION_DEPTH)
		.finish()
		.map_err(|e| anyhow::anyhow!("Schema build error: {e}"))
}

/// The arguments with which a historical table is read at a point in history: the name
/// `@subql/query` exposes (`timestamp` or `blockHeight`, see `historical_arg_name`) and, for
/// `timestamp`, also `blockHeight`, which this service took before. Resolvers accept either.
fn historical_args(name: &str) -> impl Iterator<Item = InputValue> {
	let names: &[&str] =
		if name == "timestamp" { &["timestamp", "blockHeight"] } else { &["blockHeight"] };
	// The argument of the reference defaults to the open end of every range; the extra one
	// does not, so that giving it takes precedence.
	names.iter().enumerate().map(|(i, name)| {
		let arg = InputValue::new(*name, TypeRef::named(TypeRef::STRING));
		if i == 0 { arg.default_value(GqlValue::String(LATEST.to_string())) } else { arg }
	})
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
	register_enum_filter(&enum_info.display_name, builder)
}

/// The field that reads the column `col` of the entity it is on, as PostGraphile types it.
///
/// A column named like a table also takes that table's `distinct` argument, which does nothing:
/// the plugin that adds the argument finds the enum by the name of the field's source, which for
/// a column is the column's name.
fn column_field(col: &ColumnInfo, enums: &[EnumInfo], tables: &[TableInfo]) -> (String, Field) {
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
	let mut field = Field::new(field_name.clone(), type_ref, move |ctx| {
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
	if let Some(distinct) = tables.iter().find(|t| t.name == col.name).and_then(distinct_enum) {
		field = field.argument(distinct_argument(&distinct));
	}
	(field_name, field)
}

// ── Per-entity type registration ─────────────────────────────────────────────

fn register_table_types(
	table: &TableInfo,
	all_tables: &[TableInfo],
	enums: &[EnumInfo],
	mut builder: SchemaBuilder,
	cfg: Arc<Config>,
	filter_ctx: Arc<FilterContext>,
	metas: &HashMap<String, Arc<TableMeta>>,
	historical_arg_name: &str,
) -> SchemaBuilder {
	let type_name = table_to_type_name(&table.name);
	let plural_type_name = table_to_plural_type_name(&table.name);
	let orderby_enum_name = format!("{plural_type_name}OrderBy");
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
			.map(|key| {
				(
					key.clone(),
					table.column_even_if_hidden(key).is_some_and(|c| c.udt_name == "int8"),
				)
			})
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

	for col in &table.columns {
		let (field_name, field) = column_field(col, enums, all_tables);
		if !entity_fields.claim(&field_name) {
			continue;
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
		let foreign_column = fk.foreign_column.clone();
		let foreign_table = fk.foreign_table.clone();
		// Determine whether the related table is historical so the resolver can
		// apply `_block_range` filtering when a blockHeight is inherited.
		let foreign_info = all_tables.iter().find(|t| t.name == fk.foreign_table);
		let foreign_is_historical =
			foreign_info.map(|t| t.is_historical).unwrap_or(false) && !cfg.no_historical;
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
				let foreign_column = foreign_column.clone();
				let foreign_table = foreign_table.clone();
				let foreign_fk_fields = foreign_fk_fields.clone();
				FieldFuture::new(async move {
					let maybe = resolvers::relations::resolve_forward_relation(
						&ctx,
						&foreign_table,
						&fk_col,
						&foreign_column,
						foreign_is_historical,
						&foreign_fk_fields,
					)
					.await?;
					Ok(maybe.map(FieldValue::owned_any))
				})
			}));
	}

	// ── Backward relation fields (child → parent connection or single) ────
	for other_table in all_tables {
		for fk in other_table.foreign_keys.iter().filter(|fk| fk.foreign_table == table.name) {
			let child_meta = metas[&other_table.name].clone();
			let child_is_historical = other_table.is_historical && !cfg.no_historical;
			let relation = Arc::new(resolvers::relations::BackwardRelation {
				child: child_meta.table.clone(),
				fk_column: fk.column.clone(),
				parent_column: fk.foreign_column.clone(),
				child_is_historical,
				orders: child_meta.orders.clone(),
				relation_keys: child_meta.relation_keys.clone(),
			});
			let field_name = backward_relation_name(table, other_table, fk);
			let child_args = ConnectionArgs::of(other_table, &cfg, historical_arg_name);

			// One-to-one: a unique foreign key is a single record field …
			let mut connection_name = field_name.clone();
			if other_table.is_column_unique(&fk.column) {
				connection_name = backward_relation_connection_name(table, other_table, fk);
				if entity_fields.claim(&field_name) {
					let relation = relation.clone();
					let mut single = Field::new(
						field_name.clone(),
						TypeRef::named(table_to_type_name(&other_table.name)),
						move |ctx| {
							let relation = relation.clone();
							FieldFuture::new(async move {
								let maybe = resolvers::relations::resolve_backward_single(
									&ctx,
									&relation.child.name,
									&relation.fk_column,
									&relation.parent_column,
									relation.child_is_historical,
								)
								.await
								.map_err(lookahead)?;
								Ok(maybe.map(FieldValue::owned_any))
							})
						},
					);
					if let Some(distinct) = distinct_enum(other_table) {
						single = single.argument(distinct_argument(&distinct));
					}
					entity_obj = entity_obj.field(single);
				}
			}

			// … and every foreign key gives a connection, deprecated next to a single field,
			// unless the table that holds the key or the key itself omits `many`.
			let many = !other_table.omit.many && !fk.smart_tags.omit.many;
			if many && entity_fields.claim(&connection_name) {
				let mut field =
					Field::new(&connection_name, TypeRef::named_nn(&child_args.connection), {
						let (cfg, filter_ctx) = (cfg.clone(), filter_ctx.clone());
						move |ctx| {
							let (cfg, relation, filter_ctx) =
								(cfg.clone(), relation.clone(), filter_ctx.clone());
							FieldFuture::new(async move {
								let value = resolvers::relations::resolve_backward_relation(
									&ctx,
									&relation,
									&cfg,
									&filter_ctx,
								)
								.await
								.map_err(lookahead)?;
								Ok(Some(FieldValue::owned_any(value)))
							})
						}
					});
				if connection_name != field_name {
					let reason = format!("Please use {field_name} instead");
					field = field.deprecation(Some(&reason));
				}
				entity_obj = entity_obj.field(connection_arguments(field, &child_args));
			}
		}
	}

	// ── Many-to-many relation fields (through a table with two foreign keys) ─
	for relation in many_to_many_relations(table, all_tables) {
		if !entity_fields.claim(&relation.field) {
			continue;
		}
		let field;
		(builder, field) = register_many_to_many(
			&relation,
			&type_name,
			builder,
			&cfg,
			&filter_ctx,
			metas,
			enums,
			all_tables,
			historical_arg_name,
		);
		entity_obj = entity_obj.field(field);
	}

	builder = builder.register(entity_obj);

	// ── Edge type ──────────────────────────────────────────────────────────
	let edge_obj = Object::new(&edge_type_name)
		.field(Field::new("cursor", TypeRef::named("Cursor"), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				Ok(parent
					.get("cursor")
					.and_then(|v| v.as_str())
					.map(|s| GqlValue::String(s.to_string())))
			})
		}))
		.field(Field::new("node", TypeRef::named(&type_name), |ctx| {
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
		.field(Field::new("nodes", TypeRef::named_list_nn(&type_name), |ctx| {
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

	// `--aggregate=false` empties the aggregate specs only: TS keeps both fields, with `keys`.
	let aggregates = Arc::new(AggregateTable::new(table, Specs::new(cfg.aggregate)));
	builder = register_aggregate_types(&aggregates, builder);
	for field in connection_fields(aggregates) {
		conn_obj = conn_obj.field(field);
	}

	builder = builder.register(conn_obj);

	// ── Filter input type ──────────────────────────────────────────────────
	builder = register_entity_filter(table, &filter_ctx, builder);

	// ── OrderBy enum ───────────────────────────────────────────────────────
	// The values are those the resolvers use: see `schema::ordering`. A table that omits `order`
	// has none, and no field takes it.
	if !table.omit.order {
		let mut orderby = Enum::new(&orderby_enum_name);
		for value in &metas[&table.name].enum_values {
			orderby = orderby.item(EnumItem::new(value));
		}
		builder = builder.register(orderby);
	}

	// ── Distinct enum ──────────────────────────────────────────────────────
	if let Some(name) = distinct_enum(table) {
		let mut distinct = Enum::new(name);
		for value in distinct_values(table) {
			distinct = distinct.item(EnumItem::new(value));
		}
		builder = builder.register(distinct);
	}

	builder
}

// ── Connection fields ─────────────────────────────────────────────────────────

/// What the connection fields that read a table need, fixed when the schema is built.
struct TableMeta {
	table: Arc<TableInfo>,
	/// What each value of the table's `orderBy` enum means.
	orders: Arc<HashMap<String, OrderItem>>,
	/// The values of the `orderBy` enum, in order.
	enum_values: Vec<String>,
	/// Relation field → the column of this table that the relation reads.
	relation_keys: Arc<HashMap<String, String>>,
}

fn table_metas(tables: &[TableInfo], cfg: &Config) -> HashMap<String, Arc<TableMeta>> {
	let ctx = OrderContext {
		schema: &cfg.name,
		all_tables: tables,
		aggregates: cfg.aggregate,
		no_historical: cfg.no_historical,
	};
	tables
		.iter()
		.map(|table| {
			let values = order_values(table, &ctx);
			let enum_values = values.iter().map(|v| v.name.clone()).collect();

			// The first relation of a name is the one that has the field, as on the entity type.
			let mut keys = HashMap::new();
			for fk in &table.foreign_keys {
				keys.entry(forward_relation_name(table, fk))
					.or_insert_with(|| fk.column.clone());
			}
			for other in tables {
				for fk in other.foreign_keys.iter().filter(|fk| fk.foreign_table == table.name) {
					keys.entry(backward_relation_name(table, other, fk))
						.or_insert_with(|| fk.foreign_column.clone());
				}
			}

			let meta = TableMeta {
				table: Arc::new(table.clone()),
				orders: Arc::new(order_map(values)),
				enum_values,
				relation_keys: Arc::new(keys),
			};
			(table.name.clone(), Arc::new(meta))
		})
		.collect()
}

/// The arguments of a connection field and the types they take.
struct ConnectionArgs {
	/// The connection type the field returns.
	connection: String,
	/// The `orderBy` enum; a table that omits `order` has none.
	order_by: Option<String>,
	/// The filter input; a table that omits `filter` has none.
	filter: Option<String>,
	/// The `distinct` enum; search connections have no such argument.
	distinct: Option<String>,
	/// The name of the historical argument, for fields over historical tables.
	historical: Option<String>,
	/// The field takes the text to search for.
	search: bool,
}

impl ConnectionArgs {
	/// The arguments of the connections of `table`, whatever the field that leads to them.
	fn of(table: &TableInfo, cfg: &Config, historical_arg_name: &str) -> Self {
		let plural = table_to_plural_type_name(&table.name);
		let is_historical = table.is_historical && !cfg.no_historical;
		ConnectionArgs {
			connection: format!("{plural}Connection"),
			order_by: (!table.omit.order).then(|| format!("{plural}OrderBy")),
			filter: (!table.omit.filter)
				.then(|| format!("{}Filter", table_to_type_name(&table.name))),
			distinct: distinct_enum(table),
			historical: is_historical.then(|| historical_arg_name.to_string()),
			search: false,
		}
	}
}

/// `distinct: [Enum] = null`.
fn distinct_argument(enum_name: &str) -> InputValue {
	InputValue::new("distinct", TypeRef::named_list(enum_name)).default_value(GqlValue::Null)
}

/// Add the arguments every connection takes, in the order PostGraphile lists them.
fn connection_arguments(mut field: Field, args: &ConnectionArgs) -> Field {
	let int = || TypeRef::named(TypeRef::INT);
	if args.search {
		field = field.argument(InputValue::new("search", TypeRef::named(TypeRef::STRING)));
	}
	field = field
		.argument(InputValue::new("first", int()))
		.argument(InputValue::new("last", int()))
		.argument(InputValue::new("offset", int()))
		.argument(InputValue::new("before", TypeRef::named("Cursor")))
		.argument(InputValue::new("after", TypeRef::named("Cursor")));
	if let Some(name) = &args.historical {
		for arg in historical_args(name) {
			field = field.argument(arg);
		}
	}
	if let Some(order_by) = &args.order_by {
		field = field
			.argument(InputValue::new("orderBy", TypeRef::named_nn_list(order_by)))
			.argument(InputValue::new("orderByNull", TypeRef::named("NullOrder")));
	}
	if let Some(filter) = &args.filter {
		field = field.argument(InputValue::new("filter", TypeRef::named(filter)));
	}
	if let Some(distinct) = &args.distinct {
		field = field.argument(distinct_argument(distinct));
	}
	field
}

/// A many-to-many relation (`@graphile-contrib/pg-many-to-many`): a table with two foreign
/// keys links the table that one of them references (the left) to the table the other one
/// references (the right).
struct ManyToManyRelation<'a> {
	/// The field on the left table.
	field: String,
	junction: &'a TableInfo,
	/// The key of the junction that references the left table.
	left: &'a ForeignKey,
	/// The key of the junction that references the right table.
	right_key: &'a ForeignKey,
	right: &'a TableInfo,
	/// Several junction rows may link the same two rows, so the edge reads them as a
	/// connection; otherwise it carries the columns of the one junction row.
	allows_multiple_edges: bool,
}

/// The many-to-many relations that start at `table`.
///
/// Every table with a foreign key to `table` is a junction towards each of its other foreign
/// keys, unless either key is unique (that would be a one-to-one relation).
fn many_to_many_relations<'a>(
	table: &TableInfo,
	all_tables: &'a [TableInfo],
) -> Vec<ManyToManyRelation<'a>> {
	let mut relations = Vec::new();
	for junction in all_tables.iter().filter(|j| !j.omit.many_to_many) {
		for (left_index, left) in junction.foreign_keys.iter().enumerate() {
			if left.foreign_table != table.name || left.smart_tags.omit.many_to_many {
				continue;
			}
			for (right_index, right_key) in junction.foreign_keys.iter().enumerate() {
				if right_index == left_index || right_key.smart_tags.omit.many_to_many {
					continue;
				}
				let Some(right) = all_tables
					.iter()
					.find(|t| t.name == right_key.foreign_table && !t.omit.many_to_many)
				else {
					continue;
				};
				let (l, r) = (left.column.as_str(), right_key.column.as_str());
				if junction.is_unique_constraint(&[l]) || junction.is_unique_constraint(&[r]) {
					continue;
				}
				let field = to_camel_case(&format!(
					"{}-by-{}-{}-and-{}",
					table_to_connection_field(&right.name),
					table_to_single_field(&junction.name),
					column_field_name(l),
					column_field_name(r),
				));
				let allows_multiple_edges = !(junction.is_unique_constraint(&[l, r]) ||
					junction.is_unique_constraint(&[r, l]));
				relations.push(ManyToManyRelation {
					field,
					junction,
					left,
					right_key,
					right,
					allows_multiple_edges,
				});
			}
		}
	}
	relations
}

/// Register the connection and edge types of a many-to-many relation and its field on the
/// left table's entity.
#[allow(clippy::too_many_arguments)]
fn register_many_to_many(
	relation: &ManyToManyRelation<'_>,
	left_type: &str,
	mut builder: SchemaBuilder,
	cfg: &Arc<Config>,
	filter_ctx: &Arc<FilterContext>,
	metas: &HashMap<String, Arc<TableMeta>>,
	enums: &[EnumInfo],
	all_tables: &[TableInfo],
	historical_arg_name: &str,
) -> (SchemaBuilder, Field) {
	let right_type = table_to_type_name(&relation.right.name);
	let edge_name = to_pascal_case(&format!("{left_type}-{}-many-to-many-edge", relation.field));
	let connection_name =
		to_pascal_case(&format!("{left_type}-{}-many-to-many-connection", relation.field));
	let right_meta = metas[&relation.right.name].clone();
	let junction_meta = metas[&relation.junction.name].clone();
	let right_args = ConnectionArgs::of(relation.right, cfg, historical_arg_name);

	// ── Edge ─────────────────────────────────────────────────────────────────
	let mut edge = Object::new(&edge_name)
		.field(Field::new("cursor", TypeRef::named("Cursor"), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				Ok(parent
					.get("cursor")
					.and_then(|v| v.as_str())
					.map(|s| GqlValue::String(s.into())))
			})
		}))
		.field(Field::new("node", TypeRef::named(&right_type), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				Ok(parent.get("node").cloned().map(FieldValue::owned_any))
			})
		}));

	if relation.allows_multiple_edges {
		// The junction rows between the two nodes.
		let junction_args = ConnectionArgs::of(relation.junction, cfg, historical_arg_name);
		let edge_relation = Arc::new(resolvers::relations::EdgeJunction {
			junction: junction_meta.table.clone(),
			to_right: relation.right_key.column.clone(),
			right_column: relation.right_key.foreign_column.clone(),
			to_left: relation.left.column.clone(),
			junction_is_historical: relation.junction.is_historical && !cfg.no_historical,
			orders: junction_meta.orders.clone(),
			relation_keys: junction_meta.relation_keys.clone(),
		});
		let name = backward_relation_connection_name(
			relation.right,
			relation.junction,
			relation.right_key,
		);
		let (cfg, filter_ctx) = (cfg.clone(), filter_ctx.clone());
		let field = Field::new(name, TypeRef::named_nn(&junction_args.connection), move |ctx| {
			let (cfg, relation, filter_ctx) =
				(cfg.clone(), edge_relation.clone(), filter_ctx.clone());
			FieldFuture::new(async move {
				let value =
					resolvers::relations::resolve_edge_junction(&ctx, &relation, &cfg, &filter_ctx)
						.await
						.map_err(lookahead)?;
				Ok(Some(FieldValue::owned_any(value)))
			})
		});
		edge = edge.field(connection_arguments(field, &junction_args));
	} else {
		// The columns of the one junction row, but its two keys.
		let keys = [relation.left.column.as_str(), relation.right_key.column.as_str()];
		let mut names = HashSet::new();
		for column in relation.junction.columns.iter().filter(|c| !keys.contains(&c.name.as_str()))
		{
			let (name, field) = column_field(column, enums, all_tables);
			if names.insert(name) {
				edge = edge.field(field);
			}
		}
	}
	builder = builder.register(edge);

	// ── Connection ───────────────────────────────────────────────────────────
	let mut connection = Object::new(&connection_name)
		.field(Field::new("nodes", TypeRef::named_list_nn(&right_type), |ctx| {
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				let nodes: Vec<serde_json::Value> =
					parent.get("nodes").and_then(|v| v.as_array()).cloned().unwrap_or_default();
				Ok(Some(FieldValue::list(nodes.into_iter().map(FieldValue::owned_any))))
			})
		}))
		.field(Field::new("edges", TypeRef::named_nn_list_nn(&edge_name), |ctx| {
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
	let aggregates = Arc::new(AggregateTable::new(relation.right, Specs::new(cfg.aggregate)));
	for field in connection_fields(aggregates) {
		connection = connection.field(field);
	}
	builder = builder.register(connection);

	// ── The field ────────────────────────────────────────────────────────────
	let many = Arc::new(resolvers::relations::ManyToMany {
		junction: junction_meta.table.clone(),
		parent_column: relation.left.foreign_column.clone(),
		to_left: relation.left.column.clone(),
		to_right: relation.right_key.column.clone(),
		right_column: relation.right_key.foreign_column.clone(),
		right: right_meta.table.clone(),
		right_is_historical: relation.right.is_historical && !cfg.no_historical,
		orders: right_meta.orders.clone(),
		relation_keys: right_meta.relation_keys.clone(),
		edge_columns: if relation.allows_multiple_edges {
			HashMap::new()
		} else {
			let keys = [relation.left.column.as_str(), relation.right_key.column.as_str()];
			relation
				.junction
				.columns
				.iter()
				.filter(|c| !keys.contains(&c.name.as_str()))
				.map(|c| (column_field_name(&c.name), c.name.clone()))
				.collect()
		},
	});
	let (cfg, filter_ctx) = (cfg.clone(), filter_ctx.clone());
	let field = Field::new(&relation.field, TypeRef::named_nn(&connection_name), move |ctx| {
		let (cfg, many, filter_ctx) = (cfg.clone(), many.clone(), filter_ctx.clone());
		FieldFuture::new(async move {
			let value = resolvers::relations::resolve_many_to_many(&ctx, &many, &cfg, &filter_ctx)
				.await
				.map_err(lookahead)?;
			Ok(Some(FieldValue::owned_any(value)))
		})
	});
	(builder, connection_arguments(field, &right_args))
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
		let mut table = TableInfo::new(name, columns);
		table.primary_keys = vec!["id".to_string()];
		table.foreign_keys = foreign_keys;
		table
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

	/// The lines of the body of `type {name}` (or `input`) in the SDL.
	fn members(sdl: &str, header: &str) -> Vec<String> {
		let rest = sdl.split(header).nth(1).unwrap_or_default();
		let block = rest.split("\n}").next().unwrap_or_default();
		block.lines().map(|l| l.trim().to_string()).filter(|l| !l.is_empty()).collect()
	}

	fn has(lines: &[String], prefix: &str) -> bool {
		lines.iter().any(|l| l.starts_with(prefix))
	}

	/// What each form of `@omit` takes away of a table, and nothing else (the table on
	/// `introspection::model::Omit`).
	#[test]
	fn the_omit_forms_of_a_table_shape_the_schema() {
		let parents = table("parents", vec![col("id"), col("n")], vec![]);
		let kids = |name: &str| {
			table(
				name,
				vec![col("id"), col("parent_id")],
				vec![fk("parent_id", "parents", Some(name))],
			)
		};
		let mut all = kids("no_all_kids");
		all.omit.all = true;
		let mut many = kids("no_many_kids");
		many.omit.many = true;
		let mut filter = kids("no_filter_kids");
		filter.omit.filter = true;
		let mut order = kids("no_order_kids");
		order.omit.order = true;
		let sdl = build(&[parents, kids("kids"), all, many, filter, order])
			.expect("schema should build")
			.sdl();

		let query = members(&sdl, "type Query implements Node {");
		// `all`: no root connection; the row is still there.
		assert!(has(&query, "kids(") && !has(&query, "noAllKids("), "{query:?}");
		assert!(has(&query, "noAllKid("), "{query:?}");

		let args = |field: &str| -> String {
			query
				.iter()
				.find(|l| l.starts_with(&format!("{field}(")))
				.cloned()
				.unwrap_or_default()
		};
		// `filter` and `order` take their arguments (`orderByNull` and `distinct` go with the
		// order).
		assert!(
			args("noFilterKids").contains("orderBy") && !args("noFilterKids").contains("filter:")
		);
		assert!(args("noOrderKids").contains("filter:"));
		for gone in ["orderBy", "orderByNull", "distinct"] {
			assert!(!args("noOrderKids").contains(gone), "{gone}: {}", args("noOrderKids"));
		}
		assert!(
			!sdl.contains("NoOrderKidsOrderBy") && !sdl.contains("no_order_kids_distinct_enum")
		);

		// `many`: the parent has no connection to the child, nor a filter on its to-many relation.
		let parent = members(&sdl, "type Parent ");
		// (The relation fields are named by the `@foreignFieldName` of the keys.)
		assert!(has(&parent, "kids(") && !has(&parent, "no_many_kids("), "{parent:?}");
		let parent_filter = members(&sdl, "input ParentFilter {");
		assert!(!has(&parent_filter, "no_many_kids"), "{parent_filter:?}");
		assert!(
			has(&parent_filter, "no_all_kids:") && has(&parent_filter, "no_order_kids:"),
			"{parent_filter:?}"
		);
		// `filter`: the relation to it is not filtered by, and still a field.
		assert!(!has(&parent_filter, "no_filter_kids"), "{parent_filter:?}");
		assert!(has(&parent, "no_filter_kids(") && has(&parent, "no_order_kids("), "{parent:?}");
	}

	/// A column that omits `filter` is not in the filter, one that omits `order` is not in the
	/// orderings, and both stay fields of the type.
	#[test]
	fn the_omit_forms_of_a_column_shape_the_schema() {
		let mut no_filter = col("no_filter");
		no_filter.omit.filter = true;
		let mut no_order = col("no_order");
		no_order.omit.order = true;
		let things = table("things", vec![col("id"), no_filter, no_order], vec![]);
		let sdl = build(&[things]).expect("schema should build").sdl();
		let entity = members(&sdl, "type Thing ");
		assert!(has(&entity, "noFilter:") && has(&entity, "noOrder:"), "{entity:?}");
		let filter = members(&sdl, "input ThingFilter {");
		assert!(!has(&filter, "noFilter:") && has(&filter, "noOrder:"), "{filter:?}");
		let order_by = members(&sdl, "enum ThingsOrderBy {");
		assert!(order_by.contains(&"NO_FILTER_ASC".to_string()), "{order_by:?}");
		assert!(!order_by.contains(&"NO_ORDER_ASC".to_string()), "{order_by:?}");
	}
}
