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

use std::collections::HashMap;

use super::{
	model::{ColumnInfo, EnumInfo, ForeignKey, TableInfo, is_internal_table},
	types::pg_type_to_graphql,
};
use crate::schema::inflector::pg_enum_type_to_gql_name;
use anyhow::Result;
use deadpool_postgres::Pool;
use tracing::debug;

/// List the tables and views of `schema` that the GraphQL schema exposes, each
/// with its comment: everything except SubQuery's internal tables.
///
/// This is the one definition of "the schema's tables". [`introspect_schema`]
/// builds from it and [`count_tables`] counts it, so a count taken later can be
/// compared with the number of tables the live schema was built from.
async fn list_tables(
	client: &deadpool_postgres::Object,
	schema: &str,
) -> Result<Vec<(String, Option<String>)>> {
	let rows = client
		.query(
			r#"
            SELECT t.table_name,
                   obj_description(c.oid, 'pg_class') AS table_comment
            FROM information_schema.tables t
            LEFT JOIN pg_catalog.pg_class c
              ON c.relname = t.table_name
              AND c.relnamespace = (
                SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = t.table_schema
              )
            WHERE t.table_schema = $1
              AND t.table_type IN ('BASE TABLE', 'VIEW')
            ORDER BY t.table_name
            "#,
			&[&schema],
		)
		.await?;

	Ok(rows
		.iter()
		.map(|r| (r.get::<_, String>("table_name"), r.get::<_, Option<String>>("table_comment")))
		.filter(|(name, _)| !is_internal_table(name))
		.collect())
}

/// Count the tables [`introspect_schema`] returns for `schema`, without
/// introspecting them.
pub async fn count_tables(client: &deadpool_postgres::Object, schema: &str) -> Result<usize> {
	Ok(list_tables(client, schema).await?.len())
}

/// Introspect every user-defined table in `schema` and return their full
/// metadata: columns, primary keys, foreign keys, and unique constraints.
pub async fn introspect_schema(pool: &Pool, schema: &str) -> Result<Vec<TableInfo>> {
	let client = pool.get().await?;

	// ── 0. Build enum map (pg_type_name → display_name) ─────────────────────
	let enums = introspect_enums(pool, schema).await?;
	let enum_map: HashMap<String, String> =
		enums.into_iter().map(|e| (e.pg_type_name, e.display_name)).collect();

	// ── 1. List tables (with table comments for historical smart tags) ───────
	let listed = list_tables(&client, schema).await?;
	let table_names: Vec<String> = listed.iter().map(|(name, _)| name.clone()).collect();

	// Build a map of table_name → table_comment for smart tag extraction.
	let table_comments: HashMap<String, String> = listed
		.into_iter()
		.filter_map(|(name, comment)| comment.map(|c| (name, c)))
		.collect();

	debug!(schema, table_count = table_names.len(), "Introspecting tables");

	for (table, comment) in &table_comments {
		tracing::trace!(table = %table, comment = %comment, "Table comment with smart tags");
	}

	let mut tables = Vec::with_capacity(table_names.len());

	for table_name in &table_names {
		let columns = fetch_columns(&client, schema, table_name, &enum_map).await?;
		let primary_keys = fetch_primary_keys(&client, schema, table_name).await?;
		let mut foreign_keys = fetch_foreign_keys(&client, schema, table_name).await?;
		let unique_constraints = fetch_unique_constraints(&client, schema, table_name).await?;
		let is_historical = columns.iter().any(|c| c.name == "_block_range");

		// For historical tables, SubQuery stores smart tags AND virtual FK
		// definitions in table comments (no actual FK constraints in the DB).
		// Parse these to create synthetic ForeignKey entries.
		if let Some(comment) = table_comments.get(table_name) {
			let virtual_fks = super::model::SmartTags::from_table_comment_full(comment);
			for vfk in virtual_fks {
				if let Some(fk) = foreign_keys.iter_mut().find(|fk| fk.column == vfk.fk_column) {
					// Real FK constraint exists — just apply the smart tags.
					if fk.smart_tags.foreign_field_name.is_none() {
						fk.smart_tags.foreign_field_name = vfk.tags.foreign_field_name;
					}
					if fk.smart_tags.single_foreign_field_name.is_none() {
						fk.smart_tags.single_foreign_field_name =
							vfk.tags.single_foreign_field_name;
					}
				} else if let Some(ref foreign_table) = vfk.foreign_table {
					// No real FK constraint — create a synthetic one from the comment.
					// This is the normal case for historical tables.
					foreign_keys.push(ForeignKey {
						constraint_name: format!("{}_{}_fkey_virtual", table_name, vfk.fk_column),
						column: vfk.fk_column,
						foreign_table: foreign_table.clone(),
						foreign_column: vfk.foreign_pk.unwrap_or_else(|| "id".to_string()),
						smart_tags: vfk.tags,
					});
				}
			}
		}

		// Drop duplicate FK entries on the same (column → table) pair. The
		// information_schema join above can multiply rows for composite or same-named
		// constraints, and a comment-declared virtual FK can restate a real one. Each
		// duplicate would register the same forward field on this type and the same
		// backward field on the parent — which `async-graphql` turns into a panic.
		{
			let mut seen = std::collections::HashSet::new();
			foreign_keys.retain(|fk| seen.insert((fk.column.clone(), fk.foreign_table.clone())));
		}

		tables.push(TableInfo {
			name: table_name.clone(),
			columns,
			primary_keys,
			foreign_keys,
			unique_constraints,
			is_historical,
		});
	}

	drop_dangling_foreign_keys(&mut tables);

	Ok(tables)
}

/// Removes foreign keys whose referenced table was not introspected.
///
/// SubQuery's comment-declared virtual FKs are plain text, so an entity rename or removal
/// can leave a child table's `@foreignKey (...) REFERENCES old_table (id)` pointing at a
/// table that no longer exists.  The schema builder would then emit a field typed as the
/// missing entity, and `async-graphql` rejects the whole schema with `Type "..." not found`.
fn drop_dangling_foreign_keys(tables: &mut [TableInfo]) {
	let known: std::collections::HashSet<String> = tables.iter().map(|t| t.name.clone()).collect();
	for table in tables.iter_mut() {
		table.foreign_keys.retain(|fk| {
			let exists = known.contains(&fk.foreign_table);
			if !exists {
				tracing::warn!(
					table = %table.name,
					column = %fk.column,
					foreign_table = %fk.foreign_table,
					"Foreign key references a table that does not exist in this schema — \
					 skipping the relation. Check for a stale @foreignKey smart tag left behind \
					 by an entity rename or removal."
				);
			}
			exists
		});
	}
}

/// Discover fulltext search functions created by SubQuery's `@fullText` directive.
///
/// These are PostgreSQL functions matching the pattern:
/// `search_{hash}(search text) RETURNS SETOF table`
/// with a `@name search_{table}` comment.
pub async fn introspect_search_functions(
	pool: &Pool,
	schema: &str,
) -> Result<Vec<super::model::SearchFunction>> {
	let client = pool.get().await?;

	let rows = client
		.query(
			r#"
            SELECT
                p.proname AS func_name,
                obj_description(p.oid, 'pg_proc') AS comment,
                c.relname AS return_table
            FROM pg_proc p
            JOIN pg_namespace n ON p.pronamespace = n.oid
            JOIN pg_type rt ON p.prorettype = rt.oid
            LEFT JOIN pg_class c ON rt.typrelid = c.oid
            WHERE n.nspname = $1
              AND p.proretset = true
              AND c.relname IS NOT NULL
              AND obj_description(p.oid, 'pg_proc') LIKE '@name search_%'
            "#,
			&[&schema],
		)
		.await?;

	let functions = rows
		.iter()
		.filter_map(|r| {
			let pg_name: String = r.get("func_name");
			let comment: Option<String> = r.get("comment");
			let returns_table: String = r.get("return_table");

			let graphql_name = comment.as_deref().and_then(|c| {
				c.lines().find_map(|line| {
					line.trim().strip_prefix("@name ").map(|n| n.trim().to_string())
				})
			})?;

			Some(super::model::SearchFunction { pg_name, graphql_name, returns_table })
		})
		.collect();

	Ok(functions)
}

/// Introspect all enum types defined in `schema`.
///
/// The display name is extracted from the `@enumName <Name>` tag stored in
/// `pg_description` for the type. If no such tag exists, the raw pg type name
/// is used as the display name.
pub async fn introspect_enums(pool: &Pool, schema: &str) -> Result<Vec<EnumInfo>> {
	let client = pool.get().await?;

	let rows = client
		.query(
			r#"
            SELECT
                t.typname AS type_name,
                obj_description(t.oid, 'pg_type') AS comment,
                array_agg(e.enumlabel ORDER BY e.enumsortorder) AS values
            FROM pg_type t
            JOIN pg_namespace n ON t.typnamespace = n.oid
            JOIN pg_enum e ON e.enumtypid = t.oid
            WHERE n.nspname = $1
              AND t.typtype = 'e'
            GROUP BY t.typname, t.oid
            "#,
			&[&schema],
		)
		.await?;

	let enums = rows
		.iter()
		.map(|r| {
			let pg_type_name: String = r.get("type_name");
			let comment: Option<String> = r.get("comment");
			let values: Vec<String> = r.get("values");

			let display_name = comment
				.as_deref()
				.and_then(extract_enum_name)
				.unwrap_or_else(|| pg_enum_type_to_gql_name(&pg_type_name));

			EnumInfo { pg_type_name, display_name, values }
		})
		.collect();

	Ok(enums)
}

/// Extract the display name from a `@enumName <Name>` tag in a pg comment string.
fn extract_enum_name(comment: &str) -> Option<String> {
	for part in comment.split_whitespace().collect::<Vec<_>>().windows(2) {
		if part[0] == "@enumName" {
			return Some(part[1].to_string());
		}
	}
	None
}

// ── Private helpers ──────────────────────────────────────────────────────────

async fn fetch_columns(
	client: &deadpool_postgres::Object,
	schema: &str,
	table: &str,
	enum_map: &HashMap<String, String>,
) -> Result<Vec<ColumnInfo>> {
	let rows = client
		.query(
			r#"
            SELECT column_name, data_type, udt_name, is_nullable, ordinal_position
            FROM information_schema.columns
            WHERE table_schema = $1 AND table_name = $2
            ORDER BY ordinal_position
            "#,
			&[&schema, &table],
		)
		.await?;

	Ok(rows
		.iter()
		.map(|r| {
			let pg_type: String = r.get("data_type");
			let udt_name: String = r.get("udt_name");

			// For USER-DEFINED columns (enums), resolve the display name.
			let enum_display_name =
				if pg_type == "USER-DEFINED" { enum_map.get(&udt_name).cloned() } else { None };

			let (_, _) = pg_type_to_graphql(&pg_type, &udt_name); // validate mapping exists
			ColumnInfo {
				name: r.get("column_name"),
				pg_type,
				udt_name,
				is_nullable: r.get::<_, &str>("is_nullable") == "YES",
				ordinal_position: r.get("ordinal_position"),
				enum_display_name,
			}
		})
		.collect())
}

async fn fetch_primary_keys(
	client: &deadpool_postgres::Object,
	schema: &str,
	table: &str,
) -> Result<Vec<String>> {
	let rows = client
		.query(
			r#"
            SELECT kcu.column_name
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
              ON tc.constraint_name = kcu.constraint_name
              AND tc.table_schema = kcu.table_schema
            WHERE tc.table_schema = $1
              AND tc.table_name = $2
              AND tc.constraint_type = 'PRIMARY KEY'
            ORDER BY kcu.ordinal_position
            "#,
			&[&schema, &table],
		)
		.await?;

	Ok(rows.iter().map(|r| r.get::<_, String>("column_name")).collect())
}

async fn fetch_foreign_keys(
	client: &deadpool_postgres::Object,
	schema: &str,
	table: &str,
) -> Result<Vec<ForeignKey>> {
	use super::model::SmartTags;
	let rows = client
		.query(
			r#"
            SELECT
              tc.constraint_name,
              kcu.column_name,
              ccu.table_name  AS foreign_table,
              ccu.column_name AS foreign_column,
              pg_catalog.obj_description(pgc.oid, 'pg_constraint') AS comment
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
              ON tc.constraint_name = kcu.constraint_name
              AND tc.table_schema = kcu.table_schema
            JOIN information_schema.constraint_column_usage ccu
              ON ccu.constraint_name = tc.constraint_name
              AND ccu.table_schema = tc.table_schema
            LEFT JOIN pg_catalog.pg_constraint pgc
              ON pgc.conname = tc.constraint_name
              AND pgc.connamespace = (
                SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = tc.table_schema
              )
            WHERE tc.constraint_type = 'FOREIGN KEY'
              AND tc.table_schema = $1
              AND tc.table_name = $2
            "#,
			&[&schema, &table],
		)
		.await?;

	Ok(rows
		.iter()
		.map(|r| {
			let comment: Option<String> = r.get("comment");
			let smart_tags = comment.as_deref().map(SmartTags::from_comment).unwrap_or_default();
			ForeignKey {
				constraint_name: r.get("constraint_name"),
				column: r.get("column_name"),
				foreign_table: r.get("foreign_table"),
				foreign_column: r.get("foreign_column"),
				smart_tags,
			}
		})
		.collect())
}

/// Fetch the single- and multi-column unique keys of `table`: both `UNIQUE`
/// constraints and bare `CREATE UNIQUE INDEX` indexes.
///
/// A unique index is not a constraint, so it never appears in
/// `information_schema.table_constraints` — but PostGraphile treats one exactly
/// like a unique constraint when it decides whether a backward relation is a
/// single record or a connection, so omnihedron has to see it too.
///
/// PostGraphile reaches that conclusion through `pg_index`:
/// `@subql/x-graphile-build-pg` marks a column `isUnique` when a live, non-exclusion, non-partial
/// index over that column alone is unique (`PgIntrospectionPlugin`), and `@subql/query`'s
/// `PgBackwardRelationPlugin` requires exactly that `isUnique` flag on every
/// foreign-key column before it emits a single-record field. The index query
/// below mirrors those filters:
///
/// * `indisunique` — unique indexes only.
/// * `indpred IS NULL` — a partial unique index does **not** count. PostGraphile drops partial
///   indexes from its introspection entirely, so a column unique only within the predicate's subset
///   stays a connection. Correct, too: the uniqueness it promises does not hold for the rest of the
///   table.
/// * `indexprs IS NULL` — an expression index does not count. PostGraphile resolves index columns
///   by `attnum`, and an expression's `indkey` entry is `0`, which matches no column, so the flag
///   is never set.
/// * `indnatts = 1` — one column, and no `INCLUDE` columns either (PostGraphile counts the whole
///   `indkey`, which covers both). This also implies `indnkeyatts = 1`, which is only available
///   from PostgreSQL 11.
/// * `indislive`, `NOT indisexclusion`, `NOT indcheckxmin` — an index being dropped, an exclusion
///   constraint's index, and an index this transaction may not yet use are all skipped, exactly as
///   the fork's `PgIntrospectionPlugin` drops them after introspecting.
/// * `NOT indisprimary` — primary keys are left out. PostGraphile does let a single-column primary
///   key mark its column unique; omnihedron deliberately keeps that out of scope here so this
///   change cannot turn an existing connection field into a single record on any table whose
///   primary key is also a foreign key.
///
/// `indisvalid` is deliberately not filtered, matching PostGraphile: an index left invalid by a
/// failed `CREATE INDEX CONCURRENTLY` still marks its column unique there.
async fn fetch_unique_constraints(
	client: &deadpool_postgres::Object,
	schema: &str,
	table: &str,
) -> Result<Vec<Vec<String>>> {
	let rows = client
		.query(
			r#"
            SELECT tc.constraint_name, kcu.column_name
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
              ON tc.constraint_name = kcu.constraint_name
              AND tc.table_schema = kcu.table_schema
            WHERE tc.table_schema = $1
              AND tc.table_name = $2
              AND tc.constraint_type = 'UNIQUE'
            ORDER BY tc.constraint_name, kcu.ordinal_position
            "#,
			&[&schema, &table],
		)
		.await?;

	// Group columns by constraint name
	let mut map: std::collections::BTreeMap<String, Vec<String>> =
		std::collections::BTreeMap::new();
	for r in &rows {
		map.entry(r.get::<_, String>("constraint_name"))
			.or_default()
			.push(r.get::<_, String>("column_name"));
	}

	let index_rows = client
		.query(
			r#"
            SELECT a.attname AS column_name
            FROM pg_catalog.pg_index i
            JOIN pg_catalog.pg_class c ON c.oid = i.indrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_attribute a
              ON a.attrelid = i.indrelid
              AND a.attnum = i.indkey[0]
            WHERE n.nspname = $1
              AND c.relname = $2
              AND i.indisunique
              AND NOT i.indisprimary
              AND NOT i.indisexclusion
              AND NOT i.indcheckxmin
              AND i.indislive
              AND i.indpred IS NULL
              AND i.indexprs IS NULL
              AND i.indnatts = 1
            ORDER BY a.attname
            "#,
			&[&schema, &table],
		)
		.await?;

	let index_columns: Vec<String> =
		index_rows.iter().map(|r| r.get::<_, String>("column_name")).collect();

	Ok(merge_unique_index_columns(map.into_values().collect(), index_columns))
}

/// Append each single-column unique index to the unique keys already collected
/// from constraints, skipping any column a constraint covers on its own.
///
/// A `UNIQUE` constraint owns a unique index of the same name, so every
/// constraint-backed column also comes back from the `pg_index` query above;
/// without this the same column would be listed twice.
fn merge_unique_index_columns(
	mut unique_keys: Vec<Vec<String>>,
	index_columns: Vec<String>,
) -> Vec<Vec<String>> {
	for col in index_columns {
		let already_covered = unique_keys.iter().any(|key| key.len() == 1 && key[0] == col);
		if !already_covered {
			unique_keys.push(vec![col]);
		}
	}
	unique_keys
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::introspection::model::SmartTags;

	fn table(name: &str, fks: &[(&str, &str)]) -> TableInfo {
		TableInfo {
			name: name.to_string(),
			columns: vec![],
			primary_keys: vec!["id".to_string()],
			foreign_keys: fks
				.iter()
				.map(|(col, foreign)| ForeignKey {
					constraint_name: format!("{name}_{col}_fkey_virtual"),
					column: col.to_string(),
					foreign_table: foreign.to_string(),
					foreign_column: "id".to_string(),
					smart_tags: SmartTags::default(),
				})
				.collect(),
			unique_constraints: vec![],
			is_historical: true,
		}
	}

	#[test]
	fn unique_index_columns_become_unique_keys() {
		// A bare `CREATE UNIQUE INDEX` on a column no constraint covers.
		let merged = merge_unique_index_columns(vec![], vec!["relayer_id".to_string()]);
		assert_eq!(merged, vec![vec!["relayer_id".to_string()]]);
		assert!(
			TableInfo { unique_constraints: merged, ..table("relayer_activities", &[]) }
				.is_column_unique("relayer_id")
		);
	}

	#[test]
	fn constraint_backed_index_is_not_listed_twice() {
		// A `UNIQUE` constraint owns an index of the same name, so the column comes
		// back from both queries; it must still be one single-column unique key.
		let merged = merge_unique_index_columns(
			vec![vec!["author_id".to_string()]],
			vec!["author_id".to_string()],
		);
		assert_eq!(merged, vec![vec!["author_id".to_string()]]);
	}

	#[test]
	fn composite_unique_constraint_does_not_shadow_a_unique_index() {
		// A composite key promises nothing about either column on its own, so a
		// single-column unique index over one of them is still worth recording.
		let merged = merge_unique_index_columns(
			vec![vec!["a".to_string(), "b".to_string()]],
			vec!["a".to_string()],
		);
		assert_eq!(merged, vec![vec!["a".to_string(), "b".to_string()], vec!["a".to_string()]]);
	}

	#[test]
	fn drops_foreign_keys_to_missing_tables() {
		// A stale child table whose smart-tag FK still names a parent that was dropped
		// (e.g. `liquidity_provider_balances` → `liquidity_providers` after an entity removal).
		let mut tables = vec![
			table("liquidity_provider_balances", &[("provider_id", "liquidity_providers")]),
			table("response_v2s", &[("request_id", "request_v2s")]),
			table("request_v2s", &[]),
		];
		drop_dangling_foreign_keys(&mut tables);
		assert!(tables[0].foreign_keys.is_empty());
		assert_eq!(tables[1].foreign_keys.len(), 1);
		assert_eq!(tables[1].foreign_keys[0].foreign_table, "request_v2s");
	}
}
