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
use crate::schema::inflector::{
	is_enum_value_name, is_graphql_name, pg_enum_type_to_gql_name, search_field_name,
	table_has_valid_names,
};
use anyhow::Result;
use deadpool_postgres::Pool;
use tokio_postgres::{Row, types::FromSql};
use tracing::{debug, warn};

/// A column of a catalog row. The statements fix its type, so a failure means the database sent
/// what cannot be read (text that is not UTF-8, in a `SQL_ASCII` database): an error that names the
/// column, not a panic.
fn field<'a, T: FromSql<'a>>(row: &'a Row, name: &str) -> Result<T> {
	row.try_get(name)
		.map_err(|e| anyhow::anyhow!("The catalog column `{name}` cannot be read: {e}"))
}

/// The comment of a catalog row. A comment that cannot be read (text that is not UTF-8) is no
/// comment, with a warning when `log` says so: it only holds tags, and one object is not worth the
/// whole schema. A health check that reads the list every second does not log.
fn comment_of(row: &Row, what: &str, log: bool) -> Option<String> {
	row.try_get::<_, Option<String>>("comment").unwrap_or_else(|e| {
		if log {
			warn!(object = ?what, error = ?e.to_string(), "A comment cannot be read — it is ignored");
		}
		None
	})
}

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
		let name: String = field(r, "relname")?;
		let comment = comment_of(r, &name, log);
		let tags = comment.as_deref().map(Tags::parse).unwrap_or_default();
		let omit =
			if log { Omit::of(&tags, format_args!("table {name}")) } else { Omit::parse(&tags) };
		if is_internal_table(&name) || omit.read || tags.has("enum") {
			continue;
		}
		// NULL for a table that was dropped since the list was made: not there to expose.
		let Some(readable) = field::<Option<bool>>(r, "readable")? else { continue };
		if !readable {
			if log {
				warn!(table = ?name, "The database role cannot SELECT from the table — it is not exposed");
			}
			continue;
		}
		listed.push(ListedTable { name, tags, omit, comment });
	}
	Ok(listed)
}

/// Count the tables [`introspect_schema`] lists for `schema`, without introspecting them. It is
/// the count of [`Introspection::listed`]: tables the schema then leaves out (see
/// [`admit_tables`]) are in both.
pub async fn count_tables(client: &tokio_postgres::Client, schema: &str) -> Result<usize> {
	Ok(list_tables(client, schema, false).await?.len())
}

/// What a GraphQL schema is built from.
pub struct Introspection {
	/// The tables the schema is built from.
	pub tables: Vec<TableInfo>,
	/// How many tables the catalog listed, before the ones the schema cannot have were left out:
	/// what [`count_tables`] returns while the database is as it was read.
	pub listed: usize,
	pub enums: Vec<EnumInfo>,
	pub search_functions: Vec<SearchFunction>,
}

/// Introspect `schema` on one connection of `pool`. Taking a second one while the first is held
/// would leave a pool of one connection waiting for itself, and the three reads should see the same
/// connection's database anyway.
pub async fn introspect(pool: &Pool, schema: &str) -> Result<Introspection> {
	let client = pool.get().await?;
	let enums = admit_enums(introspect_enums(&client, schema).await?);
	let (tables, listed) = introspect_schema(&client, schema, &enums).await?;
	let search_functions = introspect_search_functions(&client, schema).await?;
	Ok(Introspection { tables, listed, enums, search_functions })
}

/// Introspect every user-defined table in `schema` and return their full
/// metadata: columns, primary keys, foreign keys, and unique constraints; and how many tables
/// were listed.
async fn introspect_schema(
	client: &tokio_postgres::Client,
	schema: &str,
	enums: &[EnumInfo],
) -> Result<(Vec<TableInfo>, usize)> {
	// ── 0. Build enum map (pg_type_name → display_name) ─────────────────────
	let enum_map: HashMap<String, String> =
		enums.iter().map(|e| (e.pg_type_name.clone(), e.display_name.clone())).collect();

	// ── 1. List tables (with table comments for smart tags) ─────────────────
	let listed = list_tables(client, schema, true).await?;
	debug!(schema, table_count = listed.len(), "Introspecting tables");
	for table in listed.iter().filter(|t| t.tags.has("name")) {
		warn!(
			table = ?table.name,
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
							table = ?table.name,
							constraint = ?constraint.name,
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

		// A view has no constraints: its comment declares the keys, and so can a table's. A key
		// that names a column the table does not have is left out: every query of the table
		// would fail on it.
		let declared_primary_key = keys
			.primary_key
			.filter(|key| declared_key_exists(&cols, key, &table.name, "@primaryKey"));
		if primary_keys.is_empty() {
			if let Some(key) = declared_primary_key {
				for column in &key {
					if let Some(col) = cols.iter_mut().find(|c| &c.name == column) {
						col.is_nullable = false;
					}
				}
				primary_keys = key;
			}
		}
		for key in keys.unique {
			if declared_key_exists(&cols, &key, &table.name, "@unique") &&
				!unique_constraints.iter().any(|u| u.columns == key)
			{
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

		// In an order the database does not decide (the catalog lists keys by the oid of the table
		// they reference, which a dump and a restore change), so that the first of two relations
		// that are named alike is the same one on every build.
		foreign_keys.sort_by(|a, b| {
			(&a.column, &a.foreign_table, &a.constraint_name).cmp(&(
				&b.column,
				&b.foreign_table,
				&b.constraint_name,
			))
		});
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

	let mut tables = admit_tables(tables);
	resolve_declared_foreign_columns(&mut tables);
	drop_unusable_foreign_keys(&mut tables);

	Ok((tables, listed.len()))
}

/// Whether the columns of the key a comment declares (`tag`) are all columns of the table; a
/// warning names the table and the declaration when they are not.
fn declared_key_exists(columns: &[ColumnInfo], key: &[String], table: &str, tag: &str) -> bool {
	let missing: Vec<&str> = key
		.iter()
		.filter(|name| !columns.iter().any(|c| &c.name == *name))
		.map(String::as_str)
		.collect();
	if key.is_empty() || !missing.is_empty() {
		warn!(
			table,
			declaration = ?format!("{tag} {}", key.join(",")),
			missing = ?missing.join(","),
			"A key declared in the table's comment names a column the table does not have — ignored"
		);
		return false;
	}
	true
}

/// The tables the schema can have: one whose names are not GraphQL names cannot be built (its
/// type would be invalid, and so would every query that names it), and one that has no field (no
/// exposed column, and no key to make a `nodeId` of) is an object type without fields, which makes
/// `async-graphql` refuse the whole schema. Each is left out with a warning, and the foreign keys
/// to it are dropped afterwards, like those to any table that is not exposed.
fn admit_tables(tables: Vec<TableInfo>) -> Vec<TableInfo> {
	tables
		.into_iter()
		.filter(|table| {
			if !table_has_valid_names(&table.name) {
				warn!(table = ?table.name, "The table's GraphQL names are not valid — the table is not exposed");
				return false;
			}
			if table.columns.is_empty() && table.primary_keys.is_empty() {
				warn!(table = ?table.name, "The table has no column the schema can show — the table is not exposed");
				return false;
			}
			true
		})
		.collect()
}

/// An enum whose name or labels are not GraphQL names cannot be an enum of the schema. The
/// reference publishes the label as it is in the database, which no client can introspect when it
/// is `in-progress` or `2xx` (and `true`, `false` and `null` are not enum values either), or
/// turns a few symbols and the empty label into names (`_EMPTY_`); this service leaves such an
/// enum out, with a warning, and its columns are read as text.
fn admit_enums(enums: Vec<EnumInfo>) -> Vec<EnumInfo> {
	enums
		.into_iter()
		.filter(|e| {
			if !is_graphql_name(&e.display_name) {
				warn!(
					r#type = ?e.pg_type_name,
					name = ?e.display_name,
					"The enum's GraphQL name is not valid — its columns are read as text"
				);
				return false;
			}
			let invalid = e.values.iter().find(|v| !is_enum_value_name(v));
			if let Some(label) = invalid {
				warn!(
					r#type = ?e.pg_type_name,
					label = ?label,
					"A label of the enum is not a GraphQL name — its columns are read as text"
				);
				return false;
			}
			true
		})
		.collect()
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
					table = ?own.name,
					column = ?fk.column,
					foreign_table = ?fk.foreign_table,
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
					table = ?own.name,
					column = ?fk.column,
					foreign_table = ?fk.foreign_table,
					foreign_column = ?fk.foreign_column,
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

	let mut functions = Vec::new();
	for r in &rows {
		let pg_name: String = field(r, "func_name")?;
		let returns_table: String = field(r, "return_table")?;
		let Some(comment) = comment_of(r, &pg_name, true) else { continue };

		// The function is exposed under the camel-cased `@name`.
		let tags = Tags::parse(&comment);
		if Omit::of(&tags, format_args!("function {pg_name}")).execute {
			continue;
		}
		let Some(name) = tags.value("name") else { continue };
		let graphql_name = search_field_name(name.trim());
		if !is_graphql_name(&graphql_name) {
			warn!(function = ?pg_name, name = ?graphql_name, "The search field's name is not a GraphQL name — the function is not served");
			continue;
		}
		functions.push(SearchFunction { pg_name, graphql_name, returns_table });
	}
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
            ORDER BY t.typname
            "#,
			&[&schema],
		)
		.await?;

	let mut enums = Vec::new();
	for r in &rows {
		let pg_type_name: String = field(r, "type_name")?;
		let comment = comment_of(r, &pg_type_name, true);
		let values: Vec<String> = field(r, "values")?;

		// `@enumName` names the type outright; `@name` replaces the database name that the
		// type name is made from.
		let tags = comment.as_deref().map(Tags::parse).unwrap_or_default();
		let display_name = match tags.value("enumName") {
			Some(name) => name.trim().to_string(),
			None => pg_enum_type_to_gql_name(tags.value("name").unwrap_or(&pg_type_name)),
		};

		enums.push(EnumInfo { pg_type_name, display_name, values });
	}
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
                               WHEN nbt.nspname = 'pg_catalog' THEN format_type(bt.oid, NULL)
                               ELSE 'USER-DEFINED' END
                        ELSE
                          CASE WHEN t.typelem <> 0 AND t.typlen = -1 THEN 'ARRAY'
                               WHEN nt.nspname = 'pg_catalog' THEN format_type(a.atttypid, NULL)
                               ELSE 'USER-DEFINED' END
                   END AS data_type,
                   COALESCE(bt.typname, t.typname) AS udt_name,
                   (t.typtype = 'd') AS is_domain,
                   (COALESCE(bt.typtype, t.typtype) = 'c') AS is_composite,
                   t.typname AS type_name,
                   -- The length of `char(n)` and `bit(n)` is part of what a key is compared as: cast
                   -- to `character`, a key of `char(5)` is cut to one character. Everything else is
                   -- cast without a modifier, as `numeric(10,2)` would round a value.
                   CASE WHEN t.typname IN ('bpchar', 'bit') THEN format_type(a.atttypid, a.atttypmod)
                        ELSE format_type(a.atttypid, NULL) END AS sql_type,
                   -- What a relation casts its parent's key to. The text of a modifier-less
                   -- `character` or `bit` is `char(1)` and `bit(1)` as a cast: `bpchar` and `bit
                   -- varying` hold any length, and compare as the column does. A domain is cast to
                   -- the type it is over, so its `CHECK` does not apply to a key that is not its own.
                   -- Only the types of `pg_catalog`: a type of a schema may be named `bit`.
                   CASE WHEN COALESCE(nbt.nspname, nt.nspname) <> 'pg_catalog'
                          THEN format_type(COALESCE(bt.oid, a.atttypid), NULL)
                        WHEN COALESCE(bt.typname, t.typname) = 'bpchar' THEN 'bpchar'
                        WHEN COALESCE(bt.typname, t.typname) = 'bit' THEN 'bit varying'
                        ELSE format_type(COALESCE(bt.oid, a.atttypid), NULL) END AS key_type,
                   (a.attnotnull OR (t.typtype = 'd' AND t.typnotnull)) AS not_null,
                   col_description(a.attrelid, a.attnum) AS comment
            FROM class
            JOIN pg_catalog.pg_attribute a ON a.attrelid = class.oid
            JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
            JOIN pg_catalog.pg_namespace nt ON nt.oid = t.typnamespace
            -- A domain over a domain is read as the type at the end of the chain, as PostGraphile does.
            LEFT JOIN LATERAL (
              WITH RECURSIVE chain(oid, typtype, base) AS (
                SELECT t.oid, t.typtype, t.typbasetype
                UNION ALL
                SELECT p.oid, p.typtype, p.typbasetype
                FROM chain JOIN pg_catalog.pg_type p ON p.oid = chain.base
                WHERE chain.typtype = 'd'
              )
              SELECT chain.oid FROM chain WHERE chain.typtype <> 'd'
            ) resolved ON t.typtype = 'd'
            LEFT JOIN (pg_catalog.pg_type bt JOIN pg_catalog.pg_namespace nbt ON nbt.oid = bt.typnamespace)
              ON bt.oid = resolved.oid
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
		let pg_type: String = field(r, "data_type")?;
		let udt_name: String = field(r, "udt_name")?;
		let table_name: String = field(r, "table_name")?;
		let column_name: String = field(r, "column_name")?;
		let comment = comment_of(r, &format!("{table_name}.{column_name}"), true);
		let tags = comment.as_deref().map(Tags::parse).unwrap_or_default();
		if tags.has("name") {
			warn!(
				table = ?table_name,
				column = ?column_name,
				"@name on a column is not supported — its GraphQL names are made from the \
				 database name, so they differ from the reference service's"
			);
		}
		if field::<bool>(r, "is_domain")? {
			warn!(
				table = ?table_name,
				column = ?column_name,
				domain = ?field::<String>(r, "type_name")?,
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
		let mut omit = Omit::of(&tags, format_args!("column {table_name}.{column_name}"));
		// The reference makes an object type of a composite type. This service has none: the value
		// would be a JSON object in a `String` field that cannot hold it.
		if field::<bool>(r, "is_composite")? {
			warn!(
				table = ?table_name,
				column = ?column_name,
				"Composite type — the column is not exposed"
			);
			omit.read = true;
		}
		let not_null: bool = field(r, "not_null")?;
		by_table.entry(table_name).or_default().push(ColumnInfo {
			name: column_name,
			pg_type,
			udt_name,
			sql_type: field(r, "sql_type")?,
			key_type: field(r, "key_type")?,
			is_nullable: !not_null && !tags.has("notNull"),
			not_null,
			ordinal_position: field(r, "position")?,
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
		let name: String = field(r, "name")?;
		let comment = comment_of(r, &name, true);
		let smart_tags = comment
			.as_deref()
			.map(|comment| SmartTags::from_comment(comment, &name))
			.unwrap_or_default();
		if smart_tags.omit.read {
			continue;
		}
		let kind = match field::<String>(r, "kind")?.as_str() {
			"p" => ConstraintKind::Primary,
			"u" => ConstraintKind::Unique,
			_ => ConstraintKind::Foreign {
				foreign_table: field(r, "foreign_table")?,
				foreign_columns: field(r, "foreign_columns")?,
			},
		};
		by_table.entry(field(r, "table_name")?).or_default().push(Constraint {
			name,
			kind,
			columns: field(r, "columns")?,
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

	rows.iter()
		.map(|r| Ok((field(r, "table_name")?, field(r, "column_name")?)))
		.collect()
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

	fn table_of<'a>(read: &'a Introspection, name: &str) -> &'a TableInfo {
		read.tables
			.iter()
			.find(|t| t.name == name)
			.unwrap_or_else(|| panic!("no table {name}"))
	}

	/// What the schema cannot name, it leaves out and says so: a column, a table, an enum. None
	/// of them is the end of the service.
	#[tokio::test]
	async fn what_cannot_be_named_is_left_out() {
		let ddl = "CREATE TABLE {s}.volumes (id text PRIMARY KEY, \"24h_volume\" int, \"my col\" int, \"名前\" int, ok int); \
			CREATE TABLE {s}.\"名前\" (id text PRIMARY KEY); \
			CREATE TABLE {s}.\"my-table\" (id text PRIMARY KEY, n int); \
			CREATE TABLE {s}.only_hidden (secret int); \
			COMMENT ON COLUMN {s}.only_hidden.secret IS '@omit'; \
			CREATE TABLE {s}.no_columns (); \
			CREATE TYPE {s}.fine AS ENUM ('one', 'two'); \
			CREATE TYPE {s}.dashed AS ENUM ('in-progress', 'done'); \
			CREATE TYPE {s}.reserved AS ENUM ('true', 'x'); \
			CREATE TYPE {s}.leading AS ENUM ('2xx', 'x'); \
			CREATE TABLE {s}.states (id text PRIMARY KEY, a {s}.fine, b {s}.dashed, c {s}.reserved, d {s}.leading[]);";
		let Some(scratch) = Scratch::create("unnameable", ddl, 1).await else { return };
		let read = scratch.introspect().await;
		let counted =
			count_tables(&scratch.pool.get().await.unwrap(), &scratch.name).await.unwrap();
		scratch.remove().await;

		// A column with an invalid name is not exposed; the table and its other columns are. One
		// that starts with a digit has the underscore the reference puts in front of its field
		// (`_24HVolume`), but its `orderBy` and `groupBy` values start with `__`
		// (`__24H_VOLUME_ASC`), which graphql-js refuses in a schema: it is not exposed either.
		let volumes = table_of(&read, "volumes");
		let columns: Vec<_> = volumes.columns.iter().map(|c| c.name.as_str()).collect();
		assert_eq!(columns, ["id", "my col", "ok"]);
		for hidden in ["名前", "24h_volume"] {
			assert!(
				volumes.column(hidden).is_none() && volumes.column_even_if_hidden(hidden).is_some(),
				"{hidden}"
			);
		}
		assert_eq!(crate::schema::inflector::column_field_name("24h_volume"), "_24HVolume");
		assert_eq!(crate::schema::inflector::column_enum_name("24h_volume"), "__24H_VOLUME");
		// The upper-cased name of `my col` is not a name: the column has no `distinct` value.
		assert!(
			!crate::schema::ordering::distinct_values(volumes)
				.iter()
				.any(|v| v.contains("COL"))
		);
		// A table whose names are invalid, or that has nothing to show, is not exposed.
		let tables: Vec<_> = read.tables.iter().map(|t| t.name.as_str()).collect();
		assert_eq!(tables, ["my-table", "states", "volumes"]);
		// `/health` compares the tables the database has now with the ones the schema was read
		// from, the ones left out included: they are there on every count, and a schema that
		// leaves one out would otherwise be stale for ever.
		assert_eq!(read.listed, counted);
		assert_eq!(read.listed, 6, "{tables:?}");
		// `my-table` has no distinct enum: its name in the database makes an invalid one.
		assert_eq!(crate::schema::ordering::distinct_enum(table_of(&read, "my-table")), None);
		assert!(crate::schema::ordering::distinct_enum(volumes).is_some());
		// An enum is left out when its name or one of its labels is not a name, and its columns
		// are read as text. Which enums there are does not depend on the database's order.
		let enums: Vec<_> = read.enums.iter().map(|e| e.pg_type_name.as_str()).collect();
		assert_eq!(enums, ["fine"]);
		let states = table_of(&read, "states");
		let typed: Vec<_> = states.columns.iter().map(|c| c.enum_display_name.as_deref()).collect();
		assert_eq!(typed, [None, Some("Fine"), None, None, None]);
	}

	/// A key a comment declares must be a column of the table, and a relation too.
	#[tokio::test]
	async fn a_comment_that_declares_what_is_not_there_is_ignored() {
		let ddl = "CREATE TABLE {s}.parents (id text PRIMARY KEY); \
			CREATE TABLE {s}.things (code text, name text, parent_id text); \
			COMMENT ON TABLE {s}.things IS E'@primaryKey nope\\n@unique code\\n@unique missing,name\\n@foreignKey (parent_id) REFERENCES parents (id)\\n@foreignKey (missing) REFERENCES parents (id)\\n@foreignKey (code) REFERENCES gone (id)\\n@foreignKey nonsense';
			CREATE VIEW {s}.a_view AS SELECT code AS id, name FROM {s}.things; \
			COMMENT ON VIEW {s}.a_view IS E'@primaryKey id';";
		let Some(scratch) = Scratch::create("declared", ddl, 1).await else { return };
		let read = scratch.introspect().await;
		scratch.remove().await;
		let things = table_of(&read, "things");
		assert!(things.primary_keys.is_empty(), "{:?}", things.primary_keys);
		let unique: Vec<_> = things.unique_constraints.iter().map(|u| u.columns.clone()).collect();
		assert_eq!(unique, [vec!["code".to_string()]]);
		let relations: Vec<_> = things
			.foreign_keys
			.iter()
			.map(|fk| (&fk.column[..], &fk.foreign_table[..]))
			.collect();
		assert_eq!(relations, [("parent_id", "parents")]);
		// The declaration that is right is used.
		assert_eq!(table_of(&read, "a_view").primary_keys, ["id"]);
	}

	/// The length of a `char(n)` key is part of the cast that looks a row up by it, a domain over a
	/// domain is read as the type at the end of the chain, a composite type is not exposed, and a
	/// type cast keeps no modifier it would round a value by.
	#[tokio::test]
	async fn the_types_of_columns_are_read_to_their_end() {
		let ddl = "CREATE DOMAIN {s}.money_inner AS numeric; \
			CREATE DOMAIN {s}.money_outer AS {s}.money_inner; \
			CREATE DOMAIN {s}.label AS text; \
			CREATE DOMAIN {s}.short AS char(3); \
			CREATE TYPE {s}.bit AS ENUM ('on', 'off'); \
			CREATE TYPE {s}.pair AS (a int, b int); \
			CREATE TABLE {s}.typed (id char(5) PRIMARY KEY, flags bit(8), price numeric(10,2), \
			  cost {s}.money_outer, name {s}.label, tag {s}.short, mode {s}.bit, pair {s}.pair);";
		let Some(scratch) = Scratch::create("typed", ddl, 1).await else { return };
		let read = scratch.introspect().await;
		scratch.remove().await;
		let typed = table_of(&read, "typed");
		let column = |name: &str| typed.column(name).unwrap_or_else(|| panic!("no column {name}"));
		assert_eq!(column("id").sql_type, "character(5)");
		assert_eq!(column("flags").sql_type, "bit(8)");
		assert_eq!(column("price").sql_type, "numeric");
		// A relation casts its parent's key to a type that holds a key of any length, and a domain
		// to the type it is over.
		assert_eq!(column("id").key_type, "bpchar");
		assert_eq!(column("flags").key_type, "bit varying");
		assert_eq!(column("price").key_type, "numeric");
		assert_eq!(column("name").key_type, "text");
		assert_eq!(column("cost").key_type, "numeric");
		// A domain over `char(3)` is cast to a type that holds any length too.
		assert_eq!(column("tag").key_type, "bpchar");
		// A type of the schema that is named `bit` is not the one of the catalog: it is cast as
		// itself.
		assert_ne!(column("mode").key_type, "bit varying");
		assert_eq!(column("mode").key_type, column("mode").sql_type);
		let cost = column("cost");
		assert_eq!((cost.pg_type.as_str(), cost.udt_name.as_str()), ("numeric", "numeric"));
		let name = column("name");
		assert_eq!((name.pg_type.as_str(), name.udt_name.as_str()), ("text", "text"));
		assert!(typed.column("pair").is_none() && typed.column_even_if_hidden("pair").is_some());
	}

	/// The relations of a table come in an order of their own (by column, table, name), not the
	/// order of the oids of the tables they reference.
	#[tokio::test]
	async fn the_foreign_keys_of_a_table_come_in_a_fixed_order() {
		let ddl = "CREATE TABLE {s}.z_first (id text PRIMARY KEY); \
			CREATE TABLE {s}.a_second (id text PRIMARY KEY); \
			CREATE TABLE {s}.child (id text PRIMARY KEY, x_id text REFERENCES {s}.z_first (id), \
			  b_id text REFERENCES {s}.a_second (id), a_id text REFERENCES {s}.z_first (id));";
		let Some(scratch) = Scratch::create("fkorder", ddl, 1).await else { return };
		let read = scratch.introspect().await;
		scratch.remove().await;
		let child = table_of(&read, "child");
		let order: Vec<_> = child.foreign_keys.iter().map(|fk| fk.column.as_str()).collect();
		assert_eq!(order, ["a_id", "b_id", "x_id"]);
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
