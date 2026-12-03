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

use std::collections::{HashMap, HashSet};

use super::model::{
	ColumnInfo, EnumInfo, ForeignKey, Omit, SearchFunction, SmartTags, TableInfo, TableKeyTags,
	Tags, UniqueConstraint, is_internal_table,
};
use crate::schema::inflector::{pg_enum_type_to_gql_name, search_field_name};
use anyhow::Result;
use deadpool_postgres::Pool;
use tracing::{debug, warn};

// Everything here reads `pg_catalog`, as PostGraphile does. `information_schema` only shows what
// the connected role may use beyond `SELECT`: constraints of a table the role can merely read are
// invisible there, and with them every relation.

/// The tables, views, materialized views, foreign tables and partitioned tables of the schema
/// (`$1`) that PostGraphile considers: permanent, not partitions of another table, not owned by an
/// extension, and not named with a leading `__`.
const CLASSES: &str = r#"
    class AS (
      SELECT c.oid, c.relname
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1
        AND c.relpersistence = 'p'
        AND c.relname NOT LIKE E'\\_\\_%'
        AND c.relkind IN ('r', 'v', 'm', 'f', 'p')
        AND NOT c.relispartition
        AND NOT EXISTS (
          SELECT 1 FROM pg_catalog.pg_depend d
          WHERE d.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass
            AND d.deptype = 'e'
            AND d.classid = 'pg_catalog.pg_class'::pg_catalog.regclass
            AND d.objid = c.oid
        )
    )
"#;

/// A table the GraphQL schema exposes, with its comment.
struct ListedTable {
	name: String,
	tags: Tags,
	omit: Omit,
	comment: Option<String>,
}

/// List the tables of `schema` that the GraphQL schema exposes: everything except SubQuery's
/// internal tables, tables tagged `@omit`, `@enum` tables and tables the role cannot `SELECT`.
///
/// A materialized view, a foreign table and a partitioned table are exposed as a table is, as in
/// the reference service. A table the role cannot read is not: the reference publishes its
/// structure and then fails every query with `permission denied`, which is a schema that offers
/// what it cannot serve.
///
/// This is the one definition of "the schema's tables". [`introspect_schema`]
/// builds from it and [`count_tables`] counts it, so a count taken later can be
/// compared with the number of tables the live schema was built from.
///
/// `log` says whether to warn about what is left out or odd about it: the build does, a health
/// check that counts the tables does not.
async fn list_tables(
	client: &tokio_postgres::Client,
	schema: &str,
	log: bool,
) -> Result<Vec<ListedTable>> {
	let rows = client
		.query(
			&format!(
				"WITH {CLASSES} SELECT class.relname, obj_description(class.oid, 'pg_class') AS comment, \
				 has_table_privilege(class.oid, 'SELECT') AS readable \
				 FROM class ORDER BY class.relname"
			),
			&[&schema],
		)
		.await?;

	let mut listed = Vec::new();
	for r in &rows {
		let comment: Option<String> = r.get("comment");
		let name: String = r.get("relname");
		let tags = comment.as_deref().map(Tags::parse).unwrap_or_default();
		let omit =
			if log { Omit::of(&tags, format_args!("table {name}")) } else { Omit::parse(&tags) };
		if is_internal_table(&name) || omit.read || tags.has("enum") {
			continue;
		}
		if !r.get::<_, bool>("readable") {
			if log {
				warn!(table = %name, "The database role cannot SELECT from the table — it is not exposed");
			}
			continue;
		}
		listed.push(ListedTable { name, tags, omit, comment });
	}
	Ok(listed)
}

/// Count the tables [`introspect_schema`] returns for `schema`, without
/// introspecting them.
pub async fn count_tables(client: &tokio_postgres::Client, schema: &str) -> Result<usize> {
	Ok(list_tables(client, schema, false).await?.len())
}

/// What a GraphQL schema is built from.
pub struct Introspection {
	pub tables: Vec<TableInfo>,
	pub enums: Vec<EnumInfo>,
	pub search_functions: Vec<SearchFunction>,
}

/// Introspect `schema` on one connection of `pool`. Taking a second one while the first is held
/// would leave a pool of one connection waiting for itself, and the three reads should see the same
/// connection's database anyway.
pub async fn introspect(pool: &Pool, schema: &str) -> Result<Introspection> {
	let client = pool.get().await?;
	let enums = introspect_enums(&client, schema).await?;
	let tables = introspect_schema(&client, schema, &enums).await?;
	let search_functions = introspect_search_functions(&client, schema).await?;
	Ok(Introspection { tables, enums, search_functions })
}

/// Introspect every user-defined table in `schema` and return their full
/// metadata: columns, primary keys, foreign keys, and unique constraints.
async fn introspect_schema(
	client: &tokio_postgres::Client,
	schema: &str,
	enums: &[EnumInfo],
) -> Result<Vec<TableInfo>> {
	// ── 0. Build enum map (pg_type_name → display_name) ─────────────────────
	let enum_map: HashMap<String, String> =
		enums.iter().map(|e| (e.pg_type_name.clone(), e.display_name.clone())).collect();

	// ── 1. List tables (with table comments for smart tags) ─────────────────
	let listed = list_tables(client, schema, true).await?;
	debug!(schema, table_count = listed.len(), "Introspecting tables");
	for table in listed.iter().filter(|t| t.tags.has("name")) {
		warn!(
			table = %table.name,
			"@name on a table is not supported — its GraphQL names are made from the database \
			 name, so they differ from the reference service's"
		);
	}

	let mut columns = fetch_columns(client, schema, &enum_map).await?;
	let mut constraints = fetch_constraints(client, schema).await?;
	let unique_columns = fetch_unique_columns(client, schema).await?;

	let mut tables: Vec<TableInfo> = Vec::with_capacity(listed.len());
	for table in &listed {
		let mut cols = columns.remove(&table.name).unwrap_or_default();
		let table_constraints = constraints.remove(&table.name).unwrap_or_default();
		let keys = table.comment.as_deref().map_or_else(TableKeyTags::default, |comment| {
			TableKeyTags::parse(comment, schema, &table.name)
		});

		for col in &mut cols {
			col.is_unique = unique_columns.contains(&(table.name.clone(), col.name.clone()));
		}

		let mut primary_keys = Vec::new();
		let mut unique_constraints: Vec<UniqueConstraint> = Vec::new();
		let mut foreign_keys: Vec<ForeignKey> = Vec::new();
		for mut constraint in table_constraints {
			match constraint.kind {
				ConstraintKind::Primary if primary_keys.is_empty() =>
					primary_keys = constraint.columns,
				ConstraintKind::Primary => {},
				ConstraintKind::Unique =>
					unique_constraints.push(UniqueConstraint { columns: constraint.columns }),
				ConstraintKind::Foreign { foreign_table, foreign_columns } => {
					if constraint.columns.len() != 1 || foreign_columns.len() != 1 {
						warn!(
							table = %table.name,
							constraint = %constraint.name,
							"Composite foreign key — skipping the relation: relations join on \
							 one column"
						);
						continue;
					}
					foreign_keys.push(ForeignKey {
						constraint_name: constraint.name,
						column: constraint.columns.remove(0),
						foreign_table,
						foreign_column: foreign_columns[0].clone(),
						smart_tags: constraint.tags,
					});
				},
			}
		}

		// A view has no constraints: its comment declares the keys, and so can a table's.
		if primary_keys.is_empty() {
			if let Some(key) = keys.primary_key.clone() {
				for column in &key {
					if let Some(col) = cols.iter_mut().find(|c| &c.name == column) {
						col.is_nullable = false;
					}
				}
				primary_keys = key;
			}
		}
		for key in keys.unique {
			if !unique_constraints.iter().any(|u| u.columns == key) {
				unique_constraints.push(UniqueConstraint { columns: key });
			}
		}

		// SubQuery declares the relations of historical tables in the table comment (such a
		// table has no foreign key constraint).
		for declared in keys.foreign_keys.into_iter().filter(|fk| !fk.tags.omit.read) {
			if let Some(fk) = foreign_keys.iter_mut().find(|fk| fk.column == declared.column) {
				// A real constraint exists — the comment only adds its tags.
				fk.smart_tags.field_name =
					fk.smart_tags.field_name.take().or(declared.tags.field_name);
				fk.smart_tags.foreign_field_name =
					fk.smart_tags.foreign_field_name.take().or(declared.tags.foreign_field_name);
				fk.smart_tags.foreign_single_field_name = fk
					.smart_tags
					.foreign_single_field_name
					.take()
					.or(declared.tags.foreign_single_field_name);
				// What the comment omits, the constraint omits too.
				fk.smart_tags.omit = Omit {
					many: fk.smart_tags.omit.many || declared.tags.omit.many,
					filter: fk.smart_tags.omit.filter || declared.tags.omit.filter,
					..fk.smart_tags.omit
				};
			} else {
				foreign_keys.push(ForeignKey {
					constraint_name: format!("{}_{}_fkey_virtual", table.name, declared.column),
					column: declared.column,
					foreign_table: declared.foreign_table,
					// Resolved below, once every table's primary key is known.
					foreign_column: declared.foreign_column.unwrap_or_default(),
					smart_tags: declared.tags,
				});
			}
		}

		// Drop duplicate FK entries on the same (column → table) pair. A comment-declared
		// foreign key can restate a real one, and each duplicate would register the same
		// forward field on this type and the same backward field on the parent — which
		// `async-graphql` turns into a panic.
		{
			let mut seen = HashSet::new();
			foreign_keys.retain(|fk| seen.insert((fk.column.clone(), fk.foreign_table.clone())));
		}

		let mut info = TableInfo::new(&table.name, cols);
		info.primary_keys = primary_keys;
		info.foreign_keys = foreign_keys;
		info.unique_constraints = unique_constraints;
		info.omit = table.omit;
		tables.push(info);
	}

	resolve_declared_foreign_columns(&mut tables);
	drop_unusable_foreign_keys(&mut tables);

	Ok(tables)
}

/// A comment-declared foreign key without columns references the primary key of its table.
fn resolve_declared_foreign_columns(tables: &mut [TableInfo]) {
	let primary_keys: HashMap<String, Vec<String>> =
		tables.iter().map(|t| (t.name.clone(), t.primary_keys.clone())).collect();
	for table in tables.iter_mut() {
		for fk in table.foreign_keys.iter_mut().filter(|fk| fk.foreign_column.is_empty()) {
			if let Some([key]) = primary_keys.get(&fk.foreign_table).map(Vec::as_slice) {
				fk.foreign_column = key.clone();
			}
		}
	}
}

/// Removes foreign keys the schema cannot express as a relation: those whose columns do not
/// exist or are hidden, and those whose referenced table was not introspected.
///
/// SubQuery's comment-declared virtual FKs are plain text, so an entity rename or removal
/// can leave a child table's `@foreignKey (...) REFERENCES old_table (id)` pointing at a
/// table that no longer exists.  The schema builder would then emit a field typed as the
/// missing entity, and `async-graphql` rejects the whole schema with `Type "..." not found`.
fn drop_unusable_foreign_keys(tables: &mut [TableInfo]) {
	let known: HashMap<String, TableInfo> =
		tables.iter().map(|t| (t.name.clone(), t.clone())).collect();
	let usable = |table: &TableInfo, column: &str| table.column(column).is_some();
	for table in tables.iter_mut() {
		let own = table.clone();
		table.foreign_keys.retain(|fk| {
			let Some(foreign) = known.get(&fk.foreign_table) else {
				warn!(
					table = %own.name,
					column = %fk.column,
					foreign_table = %fk.foreign_table,
					"Foreign key references a table that is not exposed (it does not exist in \
					 this schema, is omitted, or cannot be read) — skipping the relation. Check \
					 for a stale @foreignKey smart tag left behind by an entity rename or \
					 removal."
				);
				return false;
			};
			let usable = usable(&own, &fk.column) && usable(foreign, &fk.foreign_column);
			if !usable {
				warn!(
					table = %own.name,
					column = %fk.column,
					foreign_table = %fk.foreign_table,
					foreign_column = %fk.foreign_column,
					"Foreign key uses a column that does not exist or is omitted — skipping the \
					 relation."
				);
			}
			usable
		});
	}
}

/// Discover fulltext search functions created by SubQuery's `@fullText` directive.
///
/// These are PostgreSQL functions matching the pattern:
/// `search_{hash}(search text) RETURNS SETOF table`
/// with a `@name search_{table}` comment. Like PostGraphile, which only serves stable functions as
/// queries, a function is left out when it is volatile (it may write), takes anything but one text
/// argument (the one thing the search field passes), returns the table of another schema, or
/// omits `execute`.
async fn introspect_search_functions(
	client: &tokio_postgres::Client,
	schema: &str,
) -> Result<Vec<SearchFunction>> {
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
              AND p.provolatile <> 'v'
              AND p.pronargs = 1
              AND p.proargtypes[0] IN ('text'::regtype, 'varchar'::regtype)
              AND c.relname IS NOT NULL
              AND c.relnamespace = p.pronamespace
              AND obj_description(p.oid, 'pg_proc') LIKE '@name search_%'
            ORDER BY p.proname, pg_get_function_identity_arguments(p.oid)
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

			// The function is exposed under the camel-cased `@name`.
			let tags = Tags::parse(comment.as_deref()?);
			if Omit::of(&tags, format_args!("function {pg_name}")).execute {
				return None;
			}
			let graphql_name = search_field_name(tags.value("name")?.trim());

			Some(SearchFunction { pg_name, graphql_name, returns_table })
		})
		.collect();

	Ok(functions)
}

/// Introspect all enum types defined in `schema`.
///
/// The display name is extracted from the `@enumName <Name>` tag stored in
/// `pg_description` for the type. If no such tag exists, the raw pg type name
/// is used as the display name.
async fn introspect_enums(client: &tokio_postgres::Client, schema: &str) -> Result<Vec<EnumInfo>> {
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

			// `@enumName` names the type outright; `@name` replaces the database name that the
			// type name is made from.
			let tags = comment.as_deref().map(Tags::parse).unwrap_or_default();
			let display_name = match tags.value("enumName") {
				Some(name) => name.trim().to_string(),
				None => pg_enum_type_to_gql_name(tags.value("name").unwrap_or(&pg_type_name)),
			};

			EnumInfo { pg_type_name, display_name, values }
		})
		.collect();

	Ok(enums)
}

// ── Private helpers ──────────────────────────────────────────────────────────

/// Every column of every exposed table, by table name, in column order.
///
/// `data_type` and `udt_name` are what `information_schema.columns` would say, which is what
/// [`super::types::pg_type_to_graphql`] maps; unlike it, materialized views and tables the role
/// has no other privilege on are included.
async fn fetch_columns(
	client: &tokio_postgres::Client,
	schema: &str,
	enum_map: &HashMap<String, String>,
) -> Result<HashMap<String, Vec<ColumnInfo>>> {
	let rows = client
		.query(
			&format!(
				r#"
            WITH {CLASSES}
            SELECT class.relname AS table_name,
                   a.attname AS column_name,
                   a.attnum::int4 AS position,
                   CASE WHEN t.typtype = 'd' THEN
                          CASE WHEN bt.typelem <> 0 AND bt.typlen = -1 THEN 'ARRAY'
                               WHEN nbt.nspname = 'pg_catalog' THEN format_type(t.typbasetype, NULL)
                               ELSE 'USER-DEFINED' END
                        ELSE
                          CASE WHEN t.typelem <> 0 AND t.typlen = -1 THEN 'ARRAY'
                               WHEN nt.nspname = 'pg_catalog' THEN format_type(a.atttypid, NULL)
                               ELSE 'USER-DEFINED' END
                   END AS data_type,
                   COALESCE(bt.typname, t.typname) AS udt_name,
                   (t.typtype = 'd') AS is_domain,
                   t.typname AS type_name,
                   format_type(a.atttypid, NULL) AS sql_type,
                   (a.attnotnull OR (t.typtype = 'd' AND t.typnotnull)) AS not_null,
                   col_description(a.attrelid, a.attnum) AS comment
            FROM class
            JOIN pg_catalog.pg_attribute a ON a.attrelid = class.oid
            JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
            JOIN pg_catalog.pg_namespace nt ON nt.oid = t.typnamespace
            LEFT JOIN (pg_catalog.pg_type bt JOIN pg_catalog.pg_namespace nbt ON nbt.oid = bt.typnamespace)
              ON t.typtype = 'd' AND t.typbasetype = bt.oid
            WHERE a.attnum > 0
              AND NOT a.attisdropped
              AND a.attname NOT LIKE E'\\_\\_%'
            ORDER BY class.relname, a.attnum
            "#
			),
			&[&schema],
		)
		.await?;

	let mut by_table: HashMap<String, Vec<ColumnInfo>> = HashMap::new();
	for r in &rows {
		let pg_type: String = r.get("data_type");
		let udt_name: String = r.get("udt_name");
		let comment: Option<String> = r.get("comment");
		let tags = comment.as_deref().map(Tags::parse).unwrap_or_default();
		let table_name: String = r.get("table_name");
		let column_name: String = r.get("column_name");
		if tags.has("name") {
			warn!(
				table = %table_name,
				column = %column_name,
				"@name on a column is not supported — its GraphQL names are made from the \
				 database name, so they differ from the reference service's"
			);
		}
		if r.get::<_, bool>("is_domain") {
			warn!(
				table = %table_name,
				column = %column_name,
				domain = %r.get::<_, String>("type_name"),
				"Domain type — exposed as the type it is based on; the reference service names a \
				 scalar after the domain"
			);
		}

		// For USER-DEFINED columns (enums), resolve the display name.
		let enum_display_name =
			if pg_type == "USER-DEFINED" { enum_map.get(&udt_name).cloned() } else { None };
		let deprecation = {
			let reasons: Vec<&str> = tags.values("deprecated").collect();
			(tags.has("deprecated")).then(|| reasons.join("\n"))
		};
		let omit = Omit::of(&tags, format_args!("column {table_name}.{column_name}"));
		by_table.entry(table_name).or_default().push(ColumnInfo {
			name: column_name,
			pg_type,
			udt_name,
			sql_type: r.get("sql_type"),
			is_nullable: !r.get::<_, bool>("not_null") && !tags.has("notNull"),
			ordinal_position: r.get("position"),
			enum_display_name,
			is_unique: false,
			omit,
			deprecation,
		});
	}
	Ok(by_table)
}

enum ConstraintKind {
	Primary,
	Unique,
	Foreign { foreign_table: String, foreign_columns: Vec<String> },
}

struct Constraint {
	name: String,
	kind: ConstraintKind,
	columns: Vec<String>,
	/// Only a foreign key has tags that matter.
	tags: SmartTags,
}

/// The primary key, unique and foreign key constraints of every exposed table, by table name.
///
/// Like PostGraphile, constraints that cover the same columns (of the same foreign table) are
/// one: the first by name is kept. Foreign keys to a table that is not exposed, and constraints
/// tagged `@omit`, are left out.
async fn fetch_constraints(
	client: &tokio_postgres::Client,
	schema: &str,
) -> Result<HashMap<String, Vec<Constraint>>> {
	let rows = client
		.query(
			&format!(
				r#"
            WITH {CLASSES}
            SELECT DISTINCT ON (con.conrelid, con.conkey, con.confrelid, con.confkey)
                   class.relname AS table_name,
                   con.conname AS name,
                   con.contype::text AS kind,
                   foreign_class.relname AS foreign_table,
                   obj_description(con.oid, 'pg_constraint') AS comment,
                   ARRAY(SELECT att.attname::text
                         FROM unnest(con.conkey) WITH ORDINALITY AS k(num, ord)
                         JOIN pg_catalog.pg_attribute att
                           ON att.attrelid = con.conrelid AND att.attnum = k.num
                         ORDER BY k.ord) AS columns,
                   ARRAY(SELECT att.attname::text
                         FROM unnest(con.confkey) WITH ORDINALITY AS k(num, ord)
                         JOIN pg_catalog.pg_attribute att
                           ON att.attrelid = con.confrelid AND att.attnum = k.num
                         ORDER BY k.ord) AS foreign_columns
            FROM pg_catalog.pg_constraint con
            JOIN class ON class.oid = con.conrelid
            LEFT JOIN class foreign_class ON foreign_class.oid = con.confrelid
            WHERE con.contype IN ('f', 'p', 'u')
              AND (con.contype <> 'f' OR foreign_class.oid IS NOT NULL)
            ORDER BY con.conrelid, con.conkey, con.confrelid, con.confkey, con.conname
            "#
			),
			&[&schema],
		)
		.await?;

	let mut by_table: HashMap<String, Vec<Constraint>> = HashMap::new();
	for r in &rows {
		let comment: Option<String> = r.get("comment");
		let name: String = r.get("name");
		let smart_tags = comment
			.as_deref()
			.map(|comment| SmartTags::from_comment(comment, &name))
			.unwrap_or_default();
		if smart_tags.omit.read {
			continue;
		}
		let kind = match r.get::<_, String>("kind").as_str() {
			"p" => ConstraintKind::Primary,
			"u" => ConstraintKind::Unique,
			_ => ConstraintKind::Foreign {
				foreign_table: r.get("foreign_table"),
				foreign_columns: r.get("foreign_columns"),
			},
		};
		by_table.entry(r.get("table_name")).or_default().push(Constraint {
			name,
			kind,
			columns: r.get("columns"),
			tags: smart_tags,
		});
	}
	Ok(by_table)
}

/// The (table, column) pairs that a unique index covers on its own: the primary key of one
/// column, a unique constraint of one column, or a plain `CREATE UNIQUE INDEX`. Partial indexes,
/// and indexes that are not usable yet, do not count — PostGraphile skips them too.
async fn fetch_unique_columns(
	client: &tokio_postgres::Client,
	schema: &str,
) -> Result<HashSet<(String, String)>> {
	let rows = client
		.query(
			&format!(
				r#"
            WITH {CLASSES}
            SELECT DISTINCT class.relname AS table_name, att.attname AS column_name
            FROM class
            JOIN pg_catalog.pg_index idx ON idx.indrelid = class.oid
            JOIN pg_catalog.pg_attribute att
              ON att.attrelid = idx.indrelid AND att.attnum = idx.indkey[0]
            WHERE idx.indisunique
              AND idx.indnatts = 1
              AND idx.indislive
              AND NOT idx.indisexclusion
              AND NOT idx.indcheckxmin
              AND idx.indpred IS NULL
            "#
			),
			&[&schema],
		)
		.await?;

	Ok(rows.iter().map(|r| (r.get("table_name"), r.get("column_name"))).collect())
}

#[cfg(test)]
mod tests {
	use super::*;

	fn table(name: &str, fks: &[(&str, &str)]) -> TableInfo {
		let column = |name: &str| ColumnInfo { name: name.to_string(), ..Default::default() };
		let mut table = TableInfo::new(
			name,
			std::iter::once(column("id"))
				.chain(fks.iter().map(|(col, _)| column(col)))
				.collect(),
		);
		table.primary_keys = vec!["id".to_string()];
		table.foreign_keys = fks
			.iter()
			.map(|(col, foreign)| ForeignKey {
				constraint_name: format!("{name}_{col}_fkey_virtual"),
				column: col.to_string(),
				foreign_table: foreign.to_string(),
				foreign_column: "id".to_string(),
				smart_tags: SmartTags::default(),
			})
			.collect();
		table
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
		drop_unusable_foreign_keys(&mut tables);
		assert!(tables[0].foreign_keys.is_empty());
		assert_eq!(tables[1].foreign_keys.len(), 1);
		assert_eq!(tables[1].foreign_keys[0].foreign_table, "request_v2s");
	}

	/// A key through a column the schema hides is no relation: neither side could name the column.
	#[test]
	fn drops_foreign_keys_on_omitted_columns() {
		let omitted = |mut column: ColumnInfo| {
			column.omit.read = true;
			column
		};
		let mut children = table("children", &[("parent_id", "parents")]);
		let foreign_keys = children.foreign_keys.clone();
		let columns = children
			.columns
			.iter()
			.cloned()
			.map(|c| if c.name == "parent_id" { omitted(c) } else { c });
		children = TableInfo::new("children", columns.collect());
		children.foreign_keys = foreign_keys;
		let mut tables = vec![children, table("parents", &[])];
		drop_unusable_foreign_keys(&mut tables);
		assert!(tables[0].foreign_keys.is_empty());

		// The same on the referenced side.
		let mut parents = table("parents", &[]);
		parents = TableInfo::new(
			"parents",
			parents.columns.iter().cloned().map(|c| omitted(c)).collect(),
		);
		let mut tables = vec![table("children", &[("parent_id", "parents")]), parents];
		drop_unusable_foreign_keys(&mut tables);
		assert!(tables[0].foreign_keys.is_empty());
	}

	#[test]
	fn declared_foreign_key_without_columns_references_the_primary_key() {
		let mut tables =
			vec![table("children", &[("parent_id", "parents")]), table("parents", &[])];
		tables[0].foreign_keys[0].foreign_column = String::new();
		tables[1].primary_keys = vec!["code".to_string()];
		resolve_declared_foreign_columns(&mut tables);
		assert_eq!(tables[0].foreign_keys[0].foreign_column, "code");
	}

	use crate::schema::testing::Scratch;

	/// Which tables a scratch schema exposes, by name.
	fn names(read: &Introspection) -> Vec<&str> {
		read.tables.iter().map(|t| t.name.as_str()).collect()
	}

	/// Materialized views and partitioned tables are exposed as tables are, as in the reference
	/// service; a partition is not (its parent is). The tables come in the order of their names.
	#[tokio::test]
	async fn the_relations_the_reference_exposes_are_exposed() {
		let ddl = "CREATE TABLE {s}.plain (id text PRIMARY KEY, n int); \
			CREATE VIEW {s}.a_view AS SELECT id, n FROM {s}.plain; \
			CREATE MATERIALIZED VIEW {s}.a_matview AS SELECT id, n FROM {s}.plain; \
			CREATE TABLE {s}.parted (id int, v int) PARTITION BY RANGE (id); \
			CREATE TABLE {s}.parted_1 PARTITION OF {s}.parted FOR VALUES FROM (0) TO (10); \
			CREATE UNLOGGED TABLE {s}.unlogged (id int); \
			CREATE TABLE {s}.__hidden (id int);";
		let Some(scratch) = Scratch::create("kinds", ddl, 1).await else { return };
		let read = scratch.introspect().await;
		scratch.remove().await;
		assert_eq!(names(&read), ["a_matview", "a_view", "parted", "plain"]);
	}

	/// A table the role cannot read is not exposed: the reference publishes its structure and then
	/// fails every query on it.
	#[tokio::test]
	async fn a_table_the_role_cannot_read_is_not_exposed() {
		let ddl = "CREATE TABLE {s}.open (id text PRIMARY KEY); \
			CREATE TABLE {s}.closed (id text PRIMARY KEY, open_id text REFERENCES {s}.open (id)); \
			CREATE TABLE {s}.child (id text PRIMARY KEY, closed_id text REFERENCES {s}.closed (id), \
			  open_id text REFERENCES {s}.open (id));";
		let Some(scratch) = Scratch::create("grants", ddl, 1).await else { return };
		let role = format!("omni_reader_{}", std::process::id());
		scratch
			.execute(&format!(
				"DROP ROLE IF EXISTS {role}; CREATE ROLE {role} LOGIN PASSWORD 'pw'; \
				 GRANT USAGE ON SCHEMA {{s}} TO {role}; \
				 GRANT SELECT ON {{s}}.open, {{s}}.child TO {role};"
			))
			.await;
		let db = crate::config::DbConfig {
			user: role.clone(),
			password: "pw".into(),
			..crate::db::pool::test_database()
		};
		let cfg = crate::db::pool::test_config(1);
		let pool = crate::db::create_pool(&db, &cfg, false).unwrap();
		let read = introspect(&pool, &scratch.name).await.unwrap();
		let all = scratch.introspect().await;
		drop(pool);
		scratch.remove().await;
		crate::db::pool::test_admin()
			.await
			.batch_execute(&format!("DROP ROLE {role}"))
			.await
			.unwrap();

		assert_eq!(names(&all), ["child", "closed", "open"]);
		assert_eq!(names(&read), ["child", "open"]);
		// A relation to the table it cannot read is gone with it.
		let child = read.tables.iter().find(|t| t.name == "child").unwrap();
		let keys: Vec<_> = child.foreign_keys.iter().map(|fk| fk.foreign_table.as_str()).collect();
		assert_eq!(keys, ["open"]);
	}

	/// Only a function the reference serves as a query, and the search field can call, is a search
	/// function: stable, one text argument, a table of its own schema, not omitted.
	#[tokio::test]
	async fn only_a_function_that_can_be_a_search_field_is_one() {
		let ddl = "CREATE TABLE {s}.books (id text PRIMARY KEY, title text); \
			CREATE FUNCTION {s}.search_good(search text) RETURNS SETOF {s}.books \
			  LANGUAGE sql STABLE AS $$ SELECT * FROM {s}.books $$; \
			COMMENT ON FUNCTION {s}.search_good(text) IS '@name search_books'; \
			CREATE FUNCTION {s}.search_volatile(search text) RETURNS SETOF {s}.books \
			  LANGUAGE sql VOLATILE AS $$ SELECT * FROM {s}.books $$; \
			COMMENT ON FUNCTION {s}.search_volatile(text) IS '@name search_volatile'; \
			CREATE FUNCTION {s}.search_two(search text, more int) RETURNS SETOF {s}.books \
			  LANGUAGE sql STABLE AS $$ SELECT * FROM {s}.books $$; \
			COMMENT ON FUNCTION {s}.search_two(text, int) IS '@name search_two'; \
			CREATE FUNCTION {s}.search_number(search int) RETURNS SETOF {s}.books \
			  LANGUAGE sql STABLE AS $$ SELECT * FROM {s}.books $$; \
			COMMENT ON FUNCTION {s}.search_number(int) IS '@name search_number'; \
			CREATE FUNCTION {s}.search_omitted(search text) RETURNS SETOF {s}.books \
			  LANGUAGE sql STABLE AS $$ SELECT * FROM {s}.books $$; \
			COMMENT ON FUNCTION {s}.search_omitted(text) IS E'@name search_omitted\\n@omit'; \
			CREATE FUNCTION {s}.search_plain(search text) RETURNS SETOF {s}.books \
			  LANGUAGE sql STABLE AS $$ SELECT * FROM {s}.books $$;";
		let Some(scratch) = Scratch::create("search", ddl, 1).await else { return };
		let read = scratch.introspect().await;
		scratch.remove().await;
		let found: Vec<_> = read.search_functions.iter().map(|f| f.pg_name.as_str()).collect();
		assert_eq!(found, ["search_good"]);
		assert_eq!(read.search_functions[0].graphql_name, "searchBooks");
		assert_eq!(read.search_functions[0].returns_table, "books");
	}

	/// Introspection used to hold one connection and ask the pool for a second: with a pool of one
	/// the service never started.
	#[tokio::test]
	async fn a_pool_of_one_connection_is_enough_to_introspect() {
		let Some(pool) = crate::db::pool::database_pool(1).await else { return };
		let read =
			tokio::time::timeout(std::time::Duration::from_secs(20), introspect(&pool, "app"));
		let read = read.await.expect("introspection waited for a second connection");
		assert!(!read.expect("introspection").tables.is_empty());
		assert_eq!(pool.status().available, 1);
	}
}
