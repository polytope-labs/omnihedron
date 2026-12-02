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
		types::pg_type_to_graphql,
	},
	resolvers,
	schema::{
		aggregates::{register_aggregate_types, register_grouped_aggregate_types},
		cursor::encode_node_id,
		filters::{
			filter_type_for as scalar_filter_for, list_filter_type_for, register_scalar_filters,
		},
		inflector::{
			backward_relation_field, forward_relation_field, singularize,
			table_to_connection_field, table_to_plural_type_name, table_to_single_field,
			table_to_type_name, to_camel_case, to_screaming_snake,
		},
		metadata::register_metadata_types,
		subscriptions::register_subscriptions,
	},
	sql::filter::{ArrayColumn, BackwardRelInfo, FilterContext, ForwardRelInfo, TableFilterInfo},
};
use async_graphql::{Name, Value as GqlValue, dynamic::*};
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

	for table in tables {
		builder = register_table_types(table, tables, builder, cfg.clone(), filter_ctx.clone());
	}

	// ── Root Query type ───────────────────────────────────────────────────────
	// Build a table_name → (type_name, nodeId column) map for the node() resolver.
	// nodeId encodes [table_name, pk], so we decode table_name and map to the
	// GraphQL type name for FieldValue::with_type() and to the column the pk came
	// from. Only tables that implement the Node interface (i.e. have an `id`
	// column) belong here — node() returns Node.
	let table_to_type: std::collections::HashMap<String, (String, String)> = tables
		.iter()
		.filter(|t| t.public_columns().any(|c| c.name == "id"))
		.map(|t| (t.name.clone(), (table_to_type_name(&t.name), node_id_column(t))))
		.collect();
	let table_to_type = Arc::new(table_to_type);

	let mut query = Object::new("Query");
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
		let single_field = table_to_single_field(&table.name);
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
			.map(|fk| (forward_relation_field(&fk.column), fk.column.clone()))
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
			conn_field = conn_field
				.argument(InputValue::new(historical_arg_name, TypeRef::named(TypeRef::STRING)));
		}

		if query_fields.claim(&connection_field) {
			query = query.field(conn_field);
		}

		// Single-record query
		let table_name2 = table.name.clone();
		let cfg_clone2 = cfg.clone();
		if query_fields.claim(&single_field) {
			let mut single_fld =
				Field::new(&single_field, TypeRef::named(&type_name), move |ctx| {
					let table_name = table_name2.clone();
					let cfg = cfg_clone2.clone();
					FieldFuture::new(async move {
						let maybe = resolvers::single::resolve_single(
							&ctx,
							&table_name,
							&cfg,
							is_historical,
						)
						.await?;
						Ok(maybe.map(FieldValue::owned_any))
					})
				})
				.argument(InputValue::new("id", TypeRef::named_nn(TypeRef::ID)));

			// Historical tables expose the same blockHeight/timestamp argument as the
			// connection field so a specific version can be requested by id.
			if is_historical {
				single_fld = single_fld.argument(InputValue::new(
					historical_arg_name,
					TypeRef::named(TypeRef::STRING),
				));
			}

			query = query.field(single_fld);
		}

		// {entity}ByNodeId query
		let by_node_id_field = format!("{single_field}ByNodeId");
		let table_name3 = table.name.clone();
		let cfg_clone3 = cfg.clone();
		let node_id_col = node_id_column(table);
		if query_fields.claim(&by_node_id_field) {
			query = query.field(
				Field::new(&by_node_id_field, TypeRef::named(&type_name), move |ctx| {
					let table_name = table_name3.clone();
					let cfg = cfg_clone3.clone();
					let node_id_col = node_id_col.clone();
					FieldFuture::new(async move {
						let maybe = resolvers::single::resolve_by_node_id(
							&ctx,
							&table_name,
							&node_id_col,
							&cfg,
						)
						.await?;
						Ok(maybe.map(FieldValue::owned_any))
					})
				})
				.argument(InputValue::new("nodeId", TypeRef::named_nn(TypeRef::ID))),
			);
		}
	}

	// ── PostGraphile root compatibility fields ────────────────────────────────
	// `query: Query` — PostGraphile exposes the root Query as a self-referential
	// field for compatibility with some GraphQL clients.
	query = query.field(Field::new("query", TypeRef::named_nn("Query"), |_ctx| {
		FieldFuture::new(async move { Ok(Some(FieldValue::owned_any(serde_json::Value::Null))) })
	}));

	// `nodeId: ID` — PostGraphile exposes a root nodeId field (returns null at root).
	query = query.field(Field::new("nodeId", TypeRef::named(TypeRef::ID), |_ctx| {
		FieldFuture::new(async move { Ok(None::<FieldValue>) })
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
	// Decodes the PostGraphile-compatible nodeId [table_name, _id_uuid], maps
	// table_name → GraphQL TypeName, fetches by _id, and returns with the
	// concrete type so inline fragments (`... on AssetTeleported { id }`) work.
	{
		let cfg_node = cfg.clone();
		let table_to_type_node = table_to_type.clone();
		query = query.field(
			Field::new("node", TypeRef::named("Node"), move |ctx| {
				let cfg = cfg_node.clone();
				let table_to_type = table_to_type_node.clone();
				FieldFuture::new(async move {
					use crate::schema::cursor::decode_node_id;
					let node_id_str = ctx
						.args
						.get("nodeId")
						.and_then(|v| v.string().ok())
						.map(str::to_string)
						.ok_or_else(|| {
							async_graphql::Error::new("Missing required argument: nodeId")
						})?;
					let (table_name, pk_val) = decode_node_id(&node_id_str)
						.map_err(|e| async_graphql::Error::new(format!("Invalid nodeId: {e}")))?;
					let (type_name, pk_column) =
						table_to_type.get(&table_name).cloned().ok_or_else(|| {
							async_graphql::Error::new(format!("Unknown table: {table_name}"))
						})?;
					let pk_str = match &pk_val {
						serde_json::Value::String(s) => s.clone(),
						serde_json::Value::Number(n) => n.to_string(),
						other => other.to_string(),
					};
					let schema = &cfg.name;
					let sql = format!(
						r#"SELECT * FROM "{schema}"."{table_name}" AS t WHERE t."{pk_column}"::text = $1 LIMIT 1"#
					);
					let req_client =
						ctx.data::<std::sync::Arc<crate::db::RequestClient>>().map_err(|_| {
							async_graphql::Error::new("Missing RequestClient in context")
						})?;
					use tokio_postgres::types::ToSql;
					let params: Vec<Box<dyn ToSql + Sync + Send>> = vec![Box::new(pk_str)];
					let pg_refs: Vec<&(dyn ToSql + Sync)> =
						params.iter().map(|p| p.as_ref() as &(dyn ToSql + Sync)).collect();
					let rows = req_client.query(&sql, &pg_refs).await?;
					if rows.is_empty() {
						return Ok(None);
					}
					use crate::resolvers::connection::row_to_json;
					let row_val = row_to_json(&rows[0]);
					Ok(Some(FieldValue::with_type(FieldValue::owned_any(row_val), type_name)))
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
					let maybe = resolvers::metadata::resolve_metadata(&ctx, &cfg).await?;
					Ok(maybe.map(FieldValue::owned_any))
				})
			})
			.argument(InputValue::new("chainId", TypeRef::named(TypeRef::STRING))),
		);

		let cfg_m2 = cfg.clone();
		query = query.field(
			Field::new("_metadatas", TypeRef::named_nn("_Metadatas"), move |ctx| {
				let cfg = cfg_m2.clone();
				FieldFuture::new(async move {
					let maybe = resolvers::metadata::resolve_metadatas(&ctx, &cfg).await?;
					Ok(maybe.map(FieldValue::owned_any))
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
		let cfg_s = cfg.clone();

		query = query.field(
			Field::new(&search_fn.graphql_name, TypeRef::named_nn(&connection_type), move |ctx| {
				let cfg = cfg_s.clone();
				let pg_func = pg_func.clone();
				FieldFuture::new(async move {
					let maybe = resolvers::search::resolve_search(&ctx, &pg_func, &cfg).await?;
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

/// The column whose value a table's `nodeId` encodes.
///
/// PostGraphile's `nodeId` carries the row's primary key. On SubQuery's history
/// tables that key is the internal `_id` surrogate, which keeps each version of
/// an entity distinct. A schema written without SubQuery's history columns has no
/// `_id`, so the entity's own `id` — or its declared primary key, for a table
/// without one — stands in.
///
/// Every producer and consumer of a `nodeId` reads the column from here, so the
/// `nodeId` field, `{entity}ByNodeId` and `node()` cannot disagree about it.
fn node_id_column(table: &TableInfo) -> String {
	if table.columns.iter().any(|c| c.name == "_id") {
		"_id".to_string()
	} else if table.public_columns().any(|c| c.name == "id") {
		"id".to_string()
	} else {
		table.primary_keys.first().cloned().unwrap_or_else(|| "id".to_string())
	}
}

fn register_table_types(
	table: &TableInfo,
	all_tables: &[TableInfo],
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
	// Only implement the Node interface for entities that have an `id` column —
	// the interface requires `id: ID!` which tables like `_global` (no id column) lack.
	let has_id_col = table.public_columns().any(|c| c.name == "id");
	let mut entity_obj = if has_id_col {
		Object::new(&type_name).implement("Node")
	} else {
		Object::new(&type_name)
	};
	let mut entity_fields = FieldNames::new(&type_name);

	// nodeId: PostGraphile-compatible computed field.
	// Format: base64(["table_name", pk]) — matches PostGraphile exactly, where the
	// pk is `_id` on SubQuery's history tables (always fetched in the SELECT, see
	// filter_columns_by_request rule 2) and the entity's own key elsewhere.
	{
		let table_name_for_node = table.name.clone();
		let pk_column = node_id_column(table);
		entity_fields.claim("nodeId");
		entity_obj =
			entity_obj.field(Field::new("nodeId", TypeRef::named_nn(TypeRef::ID), move |ctx| {
				let table_name = table_name_for_node.clone();
				let pk_column = pk_column.clone();
				FieldFuture::new(async move {
					let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
					let pk_val = parent.get(&pk_column).cloned().unwrap_or(serde_json::Value::Null);
					let node_id = encode_node_id(&table_name, &pk_val);
					Ok(Some(GqlValue::String(node_id)))
				})
			}));
	}

	for col in table.public_columns() {
		let (base_gql_type, _) = pg_type_to_graphql(&col.pg_type, &col.udt_name);
		// For enum columns use the resolved display name; fall back to scalar mapping.
		let gql_type: &str = col.enum_display_name.as_deref().unwrap_or(base_gql_type);
		let is_enum = col.enum_display_name.is_some();
		let field_name = to_camel_case(&col.name);
		let type_ref =
			if col.is_nullable { TypeRef::named(gql_type) } else { TypeRef::named_nn(gql_type) };
		let col_name = col.name.clone();
		if !entity_fields.claim(&field_name) {
			continue;
		}
		entity_obj = entity_obj.field(Field::new(field_name, type_ref, move |ctx| {
			let col = col_name.clone();
			FieldFuture::new(async move {
				let parent = ctx.parent_value.try_downcast_ref::<serde_json::Value>()?;
				if is_enum {
					// async-graphql requires GqlValue::Enum for enum fields.
					Ok(parent
						.get(&col)
						.and_then(|v| v.as_str())
						.map(|s| GqlValue::Enum(Name::new(s))))
				} else {
					Ok(json_field_to_gql_value(parent, &col))
				}
			})
		}));
	}

	// ── Forward relation fields (FK → single related record) ───────────────
	for fk in &table.foreign_keys {
		let related_type = table_to_type_name(&fk.foreign_table);
		let field_name = forward_relation_field(&fk.column); // e.g. author (from author_id)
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
						.map(|fk| (forward_relation_field(&fk.column), fk.column.clone()))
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
				let default_field_name = backward_relation_field(&other_table.name, &fk.column);
				let child_table = other_table.name.clone();
				let fk_col = fk.column.clone();
				let cfg_clone = cfg.clone();
				let child_is_historical = other_table.is_historical && !cfg.no_historical;
				// Independent of `is_historical`, which only tracks `_block_range`:
				// a schema written without SubQuery's history columns has neither,
				// and ordering a relation query by a missing `_id` fails outright.
				let child_has_internal_id = other_table.columns.iter().any(|c| c.name == "_id");

				// One-to-one: FK column has a unique constraint or unique index → single
				// record field
				let is_unique = other_table.is_column_unique(&fk.column);

				if is_unique {
					// Use @singleForeignFieldName smart tag if available, else default
					let field_name = fk
						.smart_tags
						.single_foreign_field_name
						.clone()
						.unwrap_or(default_field_name);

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
									child_has_internal_id,
								)
								.await?;
								Ok(maybe.map(FieldValue::owned_any))
							})
						},
					));
				} else {
					// Use @foreignFieldName smart tag if available, else default
					let field_name =
						fk.smart_tags.foreign_field_name.clone().unwrap_or(default_field_name);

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
		let field_name = to_camel_case(&col.name);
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
		let fk_field_name = forward_relation_field(&fk.column);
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
				let default_rel_name = backward_relation_field(&other_table.name, &fk.column);
				let rel_field_name =
					fk.smart_tags.foreign_field_name.clone().unwrap_or(default_rel_name);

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
		let upper = to_screaming_snake(&col.name);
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
						let col_upper = to_screaming_snake(&col.name);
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
				let col_upper = to_screaming_snake(&col.name);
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
		let upper = to_screaming_snake(&col.name);
		distinct = distinct.item(EnumItem::new(upper));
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
				to_camel_case(&col.name),
				ArrayColumn { json_elements: matches!(element_udt, "json" | "jsonb") },
			);
		}
	}

	// Forward relations + Exists
	for fk in &table.foreign_keys {
		let field_name = forward_relation_field(&fk.column);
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
				let default_name = backward_relation_field(&other.name, &fk.column);
				let rel_name = fk.smart_tags.foreign_field_name.clone().unwrap_or(default_name);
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

fn json_field_to_gql_value(row: &serde_json::Value, field: &str) -> Option<GqlValue> {
	let v = row.get(field)?.clone();
	GqlValue::from_json(v).ok()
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
			enum_display_name: None,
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
				single_foreign_field_name: None,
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
