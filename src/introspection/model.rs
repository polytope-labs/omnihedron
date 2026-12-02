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

//! Data model for PostgreSQL schema introspection results.
//!
//! These structs are populated by [`super::queries`] at startup and on every
//! hot-reload cycle.  They are intentionally kept as plain data — no async
//! logic, no database dependencies.

use std::{collections::HashSet, sync::LazyLock};

use regex::Regex;

use crate::schema::inflector::{
	column_enum_name, column_field_name, table_to_single_field, table_to_unique_field,
};

/// A fully introspected table (or view) in the target schema.
#[derive(Debug, Clone, Default)]
pub struct TableInfo {
	/// The unquoted table name as it appears in `pg_class`.
	pub name: String,
	pub columns: Vec<ColumnInfo>,
	/// The columns of the primary key, in key order. A table without one has no `nodeId`.
	pub primary_keys: Vec<String>,
	pub foreign_keys: Vec<ForeignKey>,
	/// Unique constraints other than the primary key.
	pub unique_constraints: Vec<UniqueConstraint>,
	/// `true` when the table has a `_block_range` column (historical indexing).
	pub is_historical: bool,
}

/// A root field that reads one row by the columns of a unique key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowLookup {
	/// GraphQL field name, e.g. `testAuthor` or `testAuthorById`.
	pub field: String,
	/// The columns the row is found by. Each one is an argument named after the column.
	pub columns: Vec<String>,
}

impl TableInfo {
	/// Returns the column with the given name, if it exists.
	pub fn column(&self, name: &str) -> Option<&ColumnInfo> {
		self.columns.iter().find(|c| c.name == name)
	}

	/// Returns only the columns that should be exposed in the GraphQL schema
	/// (excludes internal SubQuery columns such as `_block_range` and `_id`, and columns
	/// tagged `@omit`).
	///
	/// Columns whose field name collides with an earlier column are dropped: `async-graphql`
	/// panics rather than erroring when the same field name is added twice.
	pub fn public_columns(&self) -> impl Iterator<Item = &ColumnInfo> {
		let mut seen = HashSet::new();
		self.columns.iter().filter(move |c| {
			!is_internal_column(&c.name) && !c.omitted && seen.insert(column_field_name(&c.name))
		})
	}

	/// The column whose GraphQL field name is `field`, e.g. `blockNumber` → `block_number`.
	///
	/// This is the reverse of [`crate::schema::inflector::column_field_name`]. Resolvers
	/// must use it instead of converting the field name back to snake_case: that
	/// conversion is lossy (`chainId` is the column `"chainId"`, not `chain_id`).
	pub fn column_for_field(&self, field: &str) -> Option<&ColumnInfo> {
		self.columns.iter().find(|c| column_field_name(&c.name) == field)
	}

	/// The column whose enum name is `name`, e.g. `BLOCK_NUMBER` → `block_number`.
	///
	/// This is the reverse of [`crate::schema::inflector::column_enum_name`], for the
	/// column part of `orderBy` and `groupBy` enum values.
	pub fn column_for_enum(&self, name: &str) -> Option<&ColumnInfo> {
		self.columns.iter().find(|c| column_enum_name(&c.name) == name)
	}

	/// Returns `true` if a single-column unique index covers the column — what the reference
	/// service calls a unique key, and so the one-to-one case of a relation.
	pub fn is_column_unique(&self, col: &str) -> bool {
		self.column(col).is_some_and(|c| c.is_unique)
	}

	/// Returns `true` if a primary key or unique *constraint* covers exactly these columns, in
	/// this order. Unique indexes that are not constraints do not count: the relation filters
	/// only look at constraints.
	pub fn is_unique_constraint(&self, columns: &[&str]) -> bool {
		let same = |key: &[String]| key.iter().map(String::as_str).eq(columns.iter().copied());
		same(&self.primary_keys) || self.unique_constraints.iter().any(|u| same(&u.columns))
	}

	/// The root fields that read one row by a unique key.
	///
	/// Every primary key and unique constraint gives one, except those with a hidden column.
	/// A historical table's primary key `_id` is hidden, so its lookup reads `id` instead.
	pub fn row_lookups(&self) -> Vec<RowLookup> {
		let readable = |key: &[String]| {
			key.iter()
				.all(|c| self.column(c).is_some_and(|c| !c.omitted) && !is_internal_column(c))
		};
		let keys = std::iter::once((&self.primary_keys, true))
			.filter(|(key, _)| !key.is_empty())
			.chain(self.unique_constraints.iter().map(|u| (&u.columns, false)));
		keys.filter_map(|(key, is_primary)| {
			let columns = if readable(key) {
				key.clone()
			} else if key.len() == 1 && key[0] == "_id" && self.column("id").is_some() {
				vec!["id".to_string()]
			} else {
				return None;
			};
			let field = if is_primary {
				table_to_single_field(&self.name)
			} else {
				let key: Vec<&str> = key.iter().map(String::as_str).collect();
				table_to_unique_field(&self.name, &key)
			};
			Some(RowLookup { field, columns })
		})
		.collect()
	}

	/// Returns `true` if this table is a junction table (many-to-many link):
	/// exactly 2 foreign keys, and no public columns other than `id` and the FK columns.
	pub fn is_junction_table(&self) -> bool {
		if self.foreign_keys.len() != 2 {
			return false;
		}
		let fk_cols: HashSet<&str> =
			self.foreign_keys.iter().map(|fk| fk.column.as_str()).collect();
		self.public_columns()
			.filter(|c| c.name != "id" && !fk_cols.contains(c.name.as_str()))
			.count() == 0
	}
}

/// A single column in a table.
#[derive(Debug, Clone, Default)]
pub struct ColumnInfo {
	/// The unquoted column name.
	pub name: String,
	/// The type as `information_schema.columns.data_type` reports it (e.g. `"integer"`,
	/// `"text"`, `"ARRAY"`), for domains the type underneath.
	pub pg_type: String,
	/// PostgreSQL `udt_name` (e.g. `int4`, `text`, `_text` for arrays).
	pub udt_name: String,
	/// The type as PostgreSQL prints it, without a length or precision (`format_type`), for
	/// casting a parameter to the type of the column.
	pub sql_type: String,
	pub is_nullable: bool,
	/// Position of this column within the table (1-based), as reported by `pg_attribute`.
	/// Preserved for future use.
	#[allow(dead_code)]
	pub ordinal_position: i32,
	/// For `USER-DEFINED` columns (enums), the resolved GraphQL type display
	/// name (e.g. `"EnumGlobalStatus"`).  `None` for all other column types.
	pub enum_display_name: Option<String>,
	/// `true` when a unique index on this column alone exists (primary keys included).
	pub is_unique: bool,
	/// `true` when the column is tagged `@omit`: it exists in the database, but not in GraphQL.
	pub omitted: bool,
	/// The reason of a `@deprecated` tag.
	pub deprecation: Option<String>,
}

/// A unique constraint of a table (not its primary key).
#[derive(Debug, Clone, Default)]
pub struct UniqueConstraint {
	pub columns: Vec<String>,
}

/// Information about a PostgreSQL enum type in the target schema.
#[derive(Debug, Clone)]
pub struct EnumInfo {
	/// The internal pg type name (often a hash, e.g. `167d3578e1`).
	pub pg_type_name: String,
	/// The display name extracted from the `@enumName` comment, or the
	/// PascalCase conversion of `pg_type_name` if no comment was present.
	pub display_name: String,
	/// The enum values in sort order.
	pub values: Vec<String>,
}

/// A foreign-key relationship from this table to another table.
#[derive(Debug, Clone, Default)]
pub struct ForeignKey {
	/// The PostgreSQL constraint name; preserved for diagnostics.
	#[allow(dead_code)]
	pub constraint_name: String,
	/// The FK column in this (source) table.
	pub column: String,
	/// The referenced table.
	pub foreign_table: String,
	/// The referenced column (usually `id`).  Preserved for future join-condition use.
	#[allow(dead_code)]
	pub foreign_column: String,
	/// PostGraphile smart tags of the constraint (or of the `@foreignKey` comment that declares
	/// it): they rename the relation fields.
	pub smart_tags: SmartTags,
}

/// The smart tags of a foreign key that name its relation fields.
#[derive(Debug, Clone, Default)]
pub struct SmartTags {
	/// `@fieldName <name>` — the forward field, from the table that holds the key.
	pub field_name: Option<String>,
	/// `@foreignFieldName <name>` — the backward connection (and, when the key is unique and
	/// there is no `@foreignSingleFieldName`, the single field).
	pub foreign_field_name: Option<String>,
	/// `@foreignSingleFieldName <name>` — the backward field of a unique key. SubQuery writes
	/// `@singleForeignFieldName`, which the reference service does not know and so ignores.
	pub foreign_single_field_name: Option<String>,
}

impl SmartTags {
	fn from_tags(tags: &Tags) -> Self {
		SmartTags {
			field_name: tags.value("fieldName").map(str::to_string),
			foreign_field_name: tags.value("foreignFieldName").map(str::to_string),
			foreign_single_field_name: tags.value("foreignSingleFieldName").map(str::to_string),
		}
	}

	/// The tags of a `COMMENT ON CONSTRAINT`: one tag per line.
	pub fn from_comment(comment: &str) -> Self {
		Self::from_tags(&Tags::parse(comment))
	}
}

/// The `@tag value` lines at the start of a PostgreSQL comment (PostGraphile "smart comments").
#[derive(Debug, Clone, Default)]
pub struct Tags {
	/// In order; a repeated tag appears repeatedly. `None` is a tag without a value.
	entries: Vec<(String, Option<String>)>,
}

impl Tags {
	/// Reads the tags of `comment`: lines up to the first line of ordinary text.
	pub fn parse(comment: &str) -> Self {
		static TAG: LazyLock<Regex> =
			LazyLock::new(|| Regex::new(r"^@[a-zA-Z][a-zA-Z0-9_]*(?:$|\s)").unwrap());
		let mut entries = Vec::new();
		for line in comment.split('\n').map(|line| line.strip_suffix('\r').unwrap_or(line)) {
			match TAG.find(line) {
				Some(prefix) => {
					let key = line[1..prefix.end()].trim().to_string();
					let value = &line[prefix.end()..];
					let value = (prefix.end() < line.len()).then(|| value.to_string());
					entries.push((key, value));
				},
				// The description starts here; nothing after it is a tag.
				None if !line.is_empty() => break,
				None => {},
			}
		}
		Tags { entries }
	}

	/// The value of the first `@key value`.
	pub fn value<'a>(&'a self, key: &'a str) -> Option<&'a str> {
		self.values(key).next()
	}

	/// Every value of `@key value`, in order.
	pub fn values<'a>(&'a self, key: &'a str) -> impl Iterator<Item = &'a str> {
		self.entries
			.iter()
			.filter(move |(k, _)| k == key)
			.filter_map(|(_, v)| v.as_deref())
	}

	/// `true` when `@key` is present, with or without a value.
	pub fn has(&self, key: &str) -> bool {
		self.entries.iter().any(|(k, _)| k == key)
	}

	/// `@omit` as the reference service reads it: `true` when `permission` (`read`, `filter`,
	/// `many`, …) is among the omitted ones. A bare `@omit`, `@omit *` or one that lists
	/// `read` hides the entity.
	pub fn omits(&self, permission: &str) -> bool {
		let aliases = [
			('C', "create"),
			('R', "read"),
			('U', "update"),
			('D', "delete"),
			('F', "filter"),
			('O', "order"),
			('A', "all"),
			('M', "many"),
			('X', "execute"),
			('B', "base"),
		];
		self.entries.iter().filter(|(k, _)| k == "omit").any(|(_, value)| {
			let Some(value) = value.as_deref() else { return true };
			if value == "*" {
				return true;
			}
			match value.strip_prefix(':') {
				Some(letters) => letters
					.chars()
					.filter_map(|c| aliases.iter().find(|(a, _)| *a == c))
					.any(|(_, name)| *name == permission),
				None => value.split(',').any(|name| name == permission),
			}
		})
	}
}

/// A foreign key declared in a table comment, `@foreignKey (col) references table (column)`,
/// which is how SubQuery declares relations of historical tables (they have no real constraint).
#[derive(Debug, Clone)]
pub struct VirtualForeignKey {
	pub column: String,
	pub foreign_table: String,
	/// `None` for the primary key of the referenced table.
	pub foreign_column: Option<String>,
	pub tags: SmartTags,
}

/// What the `@foreignKey`, `@primaryKey` and `@unique` tags of a table comment declare.
#[derive(Debug, Clone, Default)]
pub struct TableKeyTags {
	pub foreign_keys: Vec<VirtualForeignKey>,
	/// `@primaryKey col1,col2`.
	pub primary_key: Option<Vec<String>>,
	/// `@unique col1,col2`, once per constraint.
	pub unique: Vec<Vec<String>>,
}

impl TableKeyTags {
	/// Reads the key declarations of a table comment. `schema` is the schema the table is in: a
	/// foreign key into another schema is not a relation of this one and is left out.
	///
	/// Each declaration has the form `<spec>|@tag value|@tag value`.
	pub fn parse(comment: &str, schema: &str) -> Self {
		static FOREIGN_KEY: LazyLock<Regex> = LazyLock::new(|| {
			Regex::new(
				r"(?i)^\(([^()]+)\) references ([^().]+)(?:\.([^().]+))?(?:\s*\(([^()]+)\))?$",
			)
			.unwrap()
		});
		let tags = Tags::parse(comment);
		let split = |declaration: &str| {
			let mut parts = declaration.split('|');
			let spec = parts.next().unwrap_or_default().to_string();
			(spec, Tags::parse(&parts.collect::<Vec<_>>().join("\n")))
		};
		let mut keys = TableKeyTags::default();
		for declaration in tags.values("foreignKey") {
			let (spec, tags) = split(declaration);
			let Some(caps) = FOREIGN_KEY.captures(spec.trim()) else { continue };
			let (foreign_schema, foreign_table) = match caps.get(3) {
				Some(table) => (unquote(&caps[2]), unquote(table.as_str())),
				None => (schema.to_string(), unquote(&caps[2])),
			};
			if foreign_schema != schema {
				continue;
			}
			// Only a single column is a relation the schema can express.
			let columns = unquote_list(&caps[1]);
			let foreign_columns = caps.get(4).map(|c| unquote_list(c.as_str()));
			if columns.len() != 1 || foreign_columns.as_ref().is_some_and(|c| c.len() != 1) {
				continue;
			}
			keys.foreign_keys.push(VirtualForeignKey {
				column: columns[0].clone(),
				foreign_table,
				foreign_column: foreign_columns.map(|c| c[0].clone()),
				tags: SmartTags::from_tags(&tags),
			});
		}
		keys.primary_key = tags.value("primaryKey").map(|key| unquote_list(&split(key).0));
		keys.unique = tags.values("unique").map(|key| unquote_list(&split(key).0)).collect();
		keys
	}
}

/// An identifier in a smart comment: quoted ones are kept, unquoted ones are lower-cased like
/// PostgreSQL does.
fn unquote(identifier: &str) -> String {
	let trimmed = identifier.trim();
	match trimmed.strip_prefix('"').and_then(|t| t.strip_suffix('"')) {
		Some(quoted) => quoted.to_string(),
		None => trimmed.to_lowercase(),
	}
}

fn unquote_list(list: &str) -> Vec<String> {
	list.split(',').map(unquote).collect()
}

/// A PostgreSQL function created by SubQuery's `@fullText` directive.
///
/// Pattern: `search_{hash}(search text) RETURNS SETOF table`
/// with a comment `@name search_{table}` to set the GraphQL field name.
#[derive(Debug, Clone)]
pub struct SearchFunction {
	/// The raw PostgreSQL function name (often a hash like `search_abc123`).
	pub pg_name: String,
	/// The GraphQL field name: the `@name search_{table}` tag, camel-cased.
	pub graphql_name: String,
	/// The table that this function returns rows from (`RETURNS SETOF table`).
	pub returns_table: String,
}

/// Names of internal SubQuery columns that must be hidden from the GraphQL schema.
const INTERNAL_COLUMNS: &[&str] = &["_block_range", "_id"];

/// Returns `true` if `name` is an internal SubQuery column that should not
/// appear in the generated GraphQL schema.
pub fn is_internal_column(name: &str) -> bool {
	INTERNAL_COLUMNS.contains(&name)
}

/// Returns `true` if `name` is an internal SubQuery table that should be
/// excluded from schema introspection.
///
/// These are the tables the reference service hides (`smartTagsPlugin`):
/// - `_metadata` and `_metadata_<chain>` — exposed via the bespoke `_metadata` / `_metadatas` query
///   fields instead.
/// - `_g`, `_l`, `_o`, `_b`, `_a`, `_G`, `_|` — its multi-chain pattern `/^_[global|Global]$/` is a
///   character class, not the word `_global`, so `_global` itself is exposed as a regular entity.
pub fn is_internal_table(name: &str) -> bool {
	static INTERNAL: LazyLock<Regex> = LazyLock::new(|| {
		Regex::new(r"^(?:_metadata|_metadata_[a-zA-Z0-9-]+|_[global|Global])$").unwrap()
	});
	INTERNAL.is_match(name)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn tags_are_the_lines_before_the_description() {
		let tags = Tags::parse(
			"@name fullName\n@omit\n@foreignFieldName a\n@foreignFieldName b\nsome text\n@late x",
		);
		assert_eq!(tags.value("name"), Some("fullName"));
		assert!(tags.has("omit"));
		assert_eq!(tags.value("omit"), None);
		assert_eq!(tags.values("foreignFieldName").collect::<Vec<_>>(), ["a", "b"]);
		assert!(!tags.has("late"));
	}

	#[test]
	fn omit_follows_the_reference_rules() {
		assert!(Tags::parse("@omit").omits("read"));
		assert!(Tags::parse("@omit *").omits("read"));
		assert!(Tags::parse("@omit read,update").omits("read"));
		assert!(Tags::parse("@omit :RU").omits("read"));
		assert!(!Tags::parse("@omit update").omits("read"));
		// SubQuery tags its `_tsv` column `@omit all`: that is not `read`.
		assert!(!Tags::parse("@omit all").omits("read"));
		assert!(!Tags::parse("").omits("read"));
	}

	#[test]
	fn table_comment_declares_foreign_keys() {
		let comment = "@foreignKey (owner_id) REFERENCES owners (id)|@foreignFieldName pets|@singleForeignFieldName pet\n\
		               @foreignKey (\"vetId\") references vets";
		let keys = TableKeyTags::parse(comment, "app");
		assert_eq!(keys.foreign_keys.len(), 2);
		let first = &keys.foreign_keys[0];
		assert_eq!((first.column.as_str(), first.foreign_table.as_str()), ("owner_id", "owners"));
		assert_eq!(first.foreign_column.as_deref(), Some("id"));
		assert_eq!(first.tags.foreign_field_name.as_deref(), Some("pets"));
		// The reference service ignores SubQuery's `@singleForeignFieldName`.
		assert_eq!(first.tags.foreign_single_field_name, None);
		let second = &keys.foreign_keys[1];
		assert_eq!(second.column, "vetId");
		assert_eq!(second.foreign_column, None);
	}

	#[test]
	fn foreign_keys_into_other_schemas_are_not_relations() {
		let keys = TableKeyTags::parse("@foreignKey (a) references other.things (id)", "app");
		assert!(keys.foreign_keys.is_empty());
		let keys = TableKeyTags::parse("@foreignKey (a) references app.things (id)", "app");
		assert_eq!(keys.foreign_keys.len(), 1);
	}

	#[test]
	fn views_declare_keys() {
		let keys = TableKeyTags::parse(
			"@primaryKey id\n@unique code|@fieldName byCode\n@unique a,b",
			"app",
		);
		assert_eq!(keys.primary_key, Some(vec!["id".to_string()]));
		assert_eq!(
			keys.unique,
			vec![vec!["code".to_string()], vec!["a".to_string(), "b".to_string()]]
		);
	}

	#[test]
	fn internal_tables_are_the_ones_the_reference_hides() {
		for hidden in
			["_metadata", "_metadata_0x076f3c0db32d951e", "_metadata_97", "_g", "_G", "_|"]
		{
			assert!(is_internal_table(hidden), "{hidden}");
		}
		for shown in ["_global", "_metadatas", "_metadata_a_b", "_multi_x", "metadata", "_x"] {
			assert!(!is_internal_table(shown), "{shown}");
		}
	}

	fn column(name: &str) -> ColumnInfo {
		ColumnInfo { name: name.to_string(), ..Default::default() }
	}

	#[test]
	fn lookups_follow_the_unique_keys() {
		let table = TableInfo {
			name: "test_authors".to_string(),
			columns: vec![column("_id"), column("id"), column("name"), column("_block_range")],
			primary_keys: vec!["_id".to_string()],
			unique_constraints: vec![UniqueConstraint { columns: vec!["id".to_string()] }],
			..Default::default()
		};
		let lookups = table.row_lookups();
		// The hidden primary key is looked up by `id`; the unique constraint on `id` gets its own.
		assert_eq!(lookups.len(), 2);
		assert_eq!(lookups[0].field, "testAuthor");
		assert_eq!(lookups[0].columns, ["id"]);
		assert_eq!(lookups[1].field, "testAuthorById");
		assert_eq!(lookups[1].columns, ["id"]);
	}

	#[test]
	fn a_table_without_a_key_has_no_lookup() {
		let table = TableInfo {
			name: "daily_treasury_rewards".to_string(),
			columns: vec![column("date"), column("amount")],
			..Default::default()
		};
		assert!(table.row_lookups().is_empty());
	}

	#[test]
	fn composite_keys_give_one_argument_per_column() {
		let table = TableInfo {
			name: "positions".to_string(),
			columns: vec![column("chain_id"), column("owner")],
			primary_keys: vec!["chain_id".to_string(), "owner".to_string()],
			..Default::default()
		};
		let lookups = table.row_lookups();
		assert_eq!(lookups.len(), 1);
		assert_eq!(lookups[0].field, "position");
		assert_eq!(lookups[0].columns, ["chain_id", "owner"]);
	}
}
