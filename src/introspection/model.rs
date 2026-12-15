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
use tracing::warn;

use crate::schema::inflector::{
	column_field_name, column_has_valid_names, is_graphql_name, table_to_single_field,
	table_to_unique_field,
};

/// A fully introspected table (or view) in the target schema.
///
/// What the GraphQL schema may show of a table is decided once, by [`TableInfo::new`]: the
/// columns it exposes are [`TableInfo::columns`], and everything else the table has is out of
/// reach of any code that walks them. A hidden column stays readable by name for the few things
/// that need one anyway (the key of a row, `_block_range`): [`TableInfo::column_even_if_hidden`].
#[derive(Debug, Clone, Default)]
pub struct TableInfo {
	/// The unquoted table name as it appears in `pg_class`.
	pub name: String,
	/// The columns the schema exposes, in column order, each with a field name of its own.
	pub columns: Vec<ColumnInfo>,
	/// The columns the table has and the schema does not show: the internal ones (`_id`,
	/// `_block_range`), those tagged `@omit`, and those that lost their field name to an earlier
	/// column.
	hidden: Vec<ColumnInfo>,
	/// The columns of the primary key, in key order. A table without one has no `nodeId`.
	pub primary_keys: Vec<String>,
	pub foreign_keys: Vec<ForeignKey>,
	/// Unique constraints other than the primary key.
	pub unique_constraints: Vec<UniqueConstraint>,
	/// `true` when the table has a `_block_range` column (historical indexing).
	pub is_historical: bool,
	/// What the table's `@omit` tag takes away (its `read` never occurs: such a table is not
	/// introspected).
	pub omit: Omit,
}

/// What an `@omit` tag takes away from a table, a column or a foreign key.
///
/// This is the one place that says what each form means. PostGraphile's `omit(entity,
/// permission)` is asked one permission at a time by many plugins; the ones that matter to a
/// service that only reads are kept here, and what each takes away is where the field is used:
///
/// | form | table | column | foreign key |
/// |---|---|---|---|
/// | `read` (`@omit`, `@omit *`, a list with `read`) | not in the schema | no field, no filter, no ordering, no aggregate | no relation |
/// | `all` | no root connection field | | |
/// | `many` | the parent has no connection field, and no to-many filter, for any foreign key it holds | | the parent has no connection field for it, and keeps its to-many filter |
/// | `execute` | | | (a search function) no root field |
/// | `manyToMany` | not a junction, nor the far end of a many-to-many field | | not a link of a many-to-many field |
/// | `filter` | no `filter` argument, no relation filter to it | no filter field | no relation filter |
/// | `order` | no `orderBy` argument, no `groupBy` | no `orderBy` or `groupBy` value | |
///
/// `create`, `update`, `delete` and `base` have no meaning here. `manyToMany` is not one of
/// PostGraphile's own: `@graphile-contrib/pg-many-to-many` asks for it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Omit {
	pub read: bool,
	pub all: bool,
	pub many: bool,
	pub many_to_many: bool,
	pub filter: bool,
	pub order: bool,
	pub execute: bool,
}

impl Omit {
	/// What `tags` omit, and a warning for each word that is not a permission: PostGraphile
	/// ignores such a word, so a typo hides nothing there either, but whoever wrote the tag should
	/// hear of it. `entity` names what the tags are on.
	pub fn of(tags: &Tags, entity: std::fmt::Arguments<'_>) -> Self {
		for word in tags.omit_words().filter(|word| !is_permission(word)) {
			warn!(entity = ?entity.to_string(), word, "Unknown permission in @omit — ignored");
		}
		Self::parse(tags)
	}

	/// What `tags` omit, without a word about it.
	pub fn parse(tags: &Tags) -> Self {
		if !tags.has("omit") {
			return Self::default();
		}
		Omit {
			read: tags.omits("read"),
			all: tags.omits("all"),
			many: tags.omits("many"),
			many_to_many: tags.omits(MANY_TO_MANY),
			filter: tags.omits("filter"),
			order: tags.omits("order"),
			execute: tags.omits("execute"),
		}
	}
}

/// The permission `@graphile-contrib/pg-many-to-many` asks for, which has no letter.
const MANY_TO_MANY: &str = "manyToMany";

fn is_permission(word: &str) -> bool {
	word == MANY_TO_MANY || PERMISSIONS.iter().any(|(_, permission)| *permission == word)
}

/// The permissions of `@omit`, with the letter `@omit :RU` abbreviates each by.
const PERMISSIONS: [(char, &str); 10] = [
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

/// A root field that reads one row by the columns of a unique key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowLookup {
	/// GraphQL field name, e.g. `testAuthor` or `testAuthorById`.
	pub field: String,
	/// The columns the row is found by. Each one is an argument named after the column.
	pub columns: Vec<String>,
}

impl TableInfo {
	/// A table with `columns`, every column it has: they are sorted here into those the schema
	/// exposes and those it hides. That is the one rule for what is visible:
	///
	/// - `_id` and `_block_range` are internal (the reference service tags them `@omit`);
	/// - a column tagged `@omit` (`read`) is hidden;
	/// - a column whose names are not GraphQL names (`24h_volume`) is hidden, with a warning: no
	///   client could introspect the schema otherwise;
	/// - of two columns whose field names are the same (`a_b` and `aB`) the first is exposed:
	///   `async-graphql` panics when a field name is added twice, and a client could not tell the
	///   two apart.
	///
	/// The table is historical when it has a `_block_range`, hidden or not.
	pub fn new(name: impl Into<String>, columns: Vec<ColumnInfo>) -> Self {
		let name = name.into();
		let is_historical = columns.iter().any(|c| c.name == BLOCK_RANGE);
		let mut fields = HashSet::new();
		let (mut exposed, mut hidden) = (Vec::new(), Vec::new());
		for column in columns {
			if column.omit.read || is_internal_column(&column.name) {
				hidden.push(column);
			} else if !column_has_valid_names(&column.name) {
				warn!(
					table = ?name,
					column = ?column.name,
					field = ?column_field_name(&column.name),
					"The column's GraphQL name is not valid — the column is not exposed"
				);
				hidden.push(column);
			} else if fields.insert(column_field_name(&column.name)) {
				exposed.push(column);
			} else {
				warn!(
					table = ?name,
					column = ?column.name,
					field = ?column_field_name(&column.name),
					"Two columns have the same GraphQL field name — the later one is not exposed"
				);
				hidden.push(column);
			}
		}
		TableInfo { name, columns: exposed, hidden, is_historical, ..Default::default() }
	}

	/// The exposed column with the given database name.
	pub fn column(&self, name: &str) -> Option<&ColumnInfo> {
		self.columns.iter().find(|c| c.name == name)
	}

	/// The column with the given database name, hidden or not. For what needs a column the schema
	/// does not show: the primary key (`_id` is one on a historical table, and `nodeId` is made of
	/// it) and `_block_range`. Anything that decides what a client sees must use
	/// [`Self::column`].
	pub fn column_even_if_hidden(&self, name: &str) -> Option<&ColumnInfo> {
		self.column(name).or_else(|| self.hidden.iter().find(|c| c.name == name))
	}

	/// The columns that identify a row for ordering and paging: the primary key, or, for a table
	/// without one, a unique constraint or a unique index on one column whose columns the database
	/// does not let be NULL (a unique index allows any number of NULLs, and the columns of a view
	/// are never `NOT NULL`). PostGraphile leaves such a table unordered, so a walk by cursor over
	/// a table that changes repeats or skips rows; ordered by a key it does not. Empty when there
	/// is none: the cursors of that table are positions.
	pub fn order_key(&self) -> Vec<String> {
		if !self.primary_keys.is_empty() {
			return self.primary_keys.clone();
		}
		let not_null = |columns: &[String]| {
			!columns.is_empty() &&
				columns
					.iter()
					.all(|c| self.column_even_if_hidden(c).is_some_and(|column| column.not_null))
		};
		self.unique_constraints
			.iter()
			.map(|unique| unique.columns.as_slice())
			.find(|columns| not_null(columns))
			.map(<[String]>::to_vec)
			.or_else(|| {
				let indexed = |c: &&ColumnInfo| c.is_unique && c.not_null;
				let column = self.columns.iter().chain(&self.hidden).find(indexed)?;
				Some(vec![column.name.clone()])
			})
			.unwrap_or_default()
	}

	/// The columns a whole row is read with, when no field of the request decides: those the
	/// schema exposes and the primary key, which `nodeId` and cursors are made of.
	pub fn row_columns(&self) -> impl Iterator<Item = &ColumnInfo> {
		let key = |c: &&ColumnInfo| self.primary_keys.contains(&c.name);
		self.columns.iter().chain(self.hidden.iter().filter(key))
	}

	/// The exposed column whose GraphQL field name is `field`, e.g. `blockNumber` → `block_number`.
	///
	/// This is the reverse of [`crate::schema::inflector::column_field_name`]. Resolvers
	/// must use it instead of converting the field name back to snake_case: that
	/// conversion is lossy (`chainId` is the column `"chainId"`, not `chain_id`).
	pub fn column_for_field(&self, field: &str) -> Option<&ColumnInfo> {
		self.columns.iter().find(|c| column_field_name(&c.name) == field)
	}

	/// Returns `true` if a single-column unique index covers the column — what the reference
	/// service calls a unique key, and so the one-to-one case of a relation.
	pub fn is_column_unique(&self, col: &str) -> bool {
		self.column_even_if_hidden(col).is_some_and(|c| c.is_unique)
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
		let readable = |key: &[String]| key.iter().all(|c| self.column(c).is_some());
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
	/// The type a value of another row is cast to when it is compared with this column, as a
	/// relation does with the key of its parent: the type without its modifier, and a domain as
	/// the type it is over. A modifier would cut or round the value (`char(5)` takes five
	/// characters of a longer key, and so finds the rows of another parent), and a domain's
	/// `CHECK` would apply to a value that is not the column's. Not [`Self::sql_type`], which a
	/// lookup by key casts to.
	pub key_type: String,
	/// Whether the GraphQL field may be `null`. A `@notNull` tag and a key declared in a comment
	/// make a column non-null for a client, which the database does not enforce: see
	/// [`Self::not_null`].
	pub is_nullable: bool,
	/// The database refuses `NULL` in the column (`NOT NULL`, or a domain that says so). What a
	/// cursor and a tie-break may rely on: a view's columns never are.
	pub not_null: bool,
	/// Position of this column within the table (1-based), as reported by `pg_attribute`.
	/// Preserved for future use.
	#[allow(dead_code)]
	pub ordinal_position: i32,
	/// For `USER-DEFINED` columns (enums), the resolved GraphQL type display
	/// name (e.g. `"EnumGlobalStatus"`).  `None` for all other column types.
	pub enum_display_name: Option<String>,
	/// `true` when a unique index on this column alone exists (primary keys included).
	pub is_unique: bool,
	/// What the column's `@omit` tag takes away. A column that omits `read` is not in
	/// [`TableInfo::columns`].
	pub omit: Omit,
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
	/// The referenced column (usually `id`): the column of the other table that the relation's
	/// fields and filters join on.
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
	/// `@foreignSingleFieldName <name>` — the backward field of a unique key. SubQuery and
	/// Omniplex write the tag as `@singleForeignFieldName`, which PostGraphile does not know. It
	/// is read as the same tag here: the indexer meant to name the field, and the TypeScript
	/// service only misses that because of the spelling.
	pub foreign_single_field_name: Option<String>,
	/// `@omit` on the constraint. A foreign key that omits `read` is not a relation.
	pub omit: Omit,
}

impl SmartTags {
	/// The tags of the foreign key `entity` names, for a warning. A name is the tag's value without
	/// the space around it (`@foreignFieldName pets |…` would name a field `"pets "`, which no
	/// query can select). One that is still not a GraphQL name is ignored, with a warning: the
	/// relation keeps the name it has without a tag.
	fn from_tags(tags: &Tags, entity: std::fmt::Arguments<'_>) -> Self {
		let name = |tag: &str| {
			let value = tags.value(tag)?.trim();
			if is_graphql_name(value) {
				return Some(value.to_string());
			}
			warn!(entity = ?entity.to_string(), tag, value, "The name is not a GraphQL name — the tag is ignored");
			None
		};
		SmartTags {
			field_name: name("fieldName"),
			foreign_field_name: name("foreignFieldName"),
			foreign_single_field_name: name("foreignSingleFieldName")
				.or_else(|| name("singleForeignFieldName")),
			omit: Omit::of(tags, entity),
		}
	}

	/// The tags of a `COMMENT ON CONSTRAINT`: one tag per line.
	pub fn from_comment(comment: &str, constraint: &str) -> Self {
		Self::from_tags(&Tags::parse(comment), format_args!("constraint {constraint}"))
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
	/// `many`, …) is among the omitted ones. A bare `@omit` and `@omit *` omit everything. The
	/// words of a list are trimmed, which the reference does not do: `@omit update, read` hides
	/// nothing there, and is plainly meant to hide.
	fn omits(&self, permission: &str) -> bool {
		self.entries.iter().filter(|(k, _)| k == "omit").any(|(_, value)| {
			let Some(value) = value.as_deref() else { return true };
			if value.trim() == "*" {
				return true;
			}
			match value.strip_prefix(':') {
				Some(letters) => letters
					.chars()
					.filter_map(|c| PERMISSIONS.iter().find(|(a, _)| *a == c))
					.any(|(_, name)| *name == permission),
				None => value.split(',').any(|name| name.trim() == permission),
			}
		})
	}

	/// The words that `@omit` lists, whatever form they are written in.
	fn omit_words(&self) -> impl Iterator<Item = &str> {
		self.entries
			.iter()
			.filter(|(k, _)| k == "omit")
			.filter_map(|(_, value)| value.as_deref())
			.flat_map(|value| match value.strip_prefix(':') {
				// `:RU` is two permissions; a letter that is none is its own unknown word.
				Some(letters) => letters
					.char_indices()
					.map(|(i, c)| match PERMISSIONS.iter().find(|(a, _)| *a == c) {
						Some((_, name)) => *name,
						None => &letters[i..i + c.len_utf8()],
					})
					.collect::<Vec<_>>(),
				None =>
					value.split(',').map(str::trim).filter(|w| !w.is_empty() && *w != "*").collect(),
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
	/// Reads the key declarations of the comment of `table`. `schema` is the schema the table is
	/// in: a foreign key into another schema is not a relation of this one and is left out. A
	/// declaration that cannot be used is left out with a warning that names the table and the
	/// declaration.
	///
	/// Each declaration has the form `<spec>|@tag value|@tag value`.
	pub fn parse(comment: &str, schema: &str, table: &str) -> Self {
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
			let skip = |why: &str| {
				warn!(table, declaration, "@foreignKey comment skipped — {why}");
			};
			let (spec, tags) = split(declaration);
			let Some(caps) = FOREIGN_KEY.captures(spec.trim()) else {
				skip("it does not read `(column) references table (column)`");
				continue;
			};
			let (foreign_schema, foreign_table) = match caps.get(3) {
				Some(table) => (unquote(&caps[2]), unquote(table.as_str())),
				None => (schema.to_string(), unquote(&caps[2])),
			};
			if foreign_schema != schema {
				skip("it references another schema, and a relation stays in one");
				continue;
			}
			// Only a single column is a relation the schema can express.
			let columns = unquote_list(&caps[1]);
			let foreign_columns = caps.get(4).map(|c| unquote_list(c.as_str()));
			if columns.len() != 1 || foreign_columns.as_ref().is_some_and(|c| c.len() != 1) {
				skip("relations join on one column");
				continue;
			}
			keys.foreign_keys.push(VirtualForeignKey {
				column: columns[0].clone(),
				foreign_table,
				foreign_column: foreign_columns.map(|c| c[0].clone()),
				tags: SmartTags::from_tags(
					&tags,
					format_args!("@foreignKey {declaration} of {table}"),
				),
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

/// The column that makes a table historical: the range of heights a version of a row is valid for.
pub const BLOCK_RANGE: &str = "_block_range";

/// Names of internal SubQuery columns that must be hidden from the GraphQL schema.
const INTERNAL_COLUMNS: &[&str] = &[BLOCK_RANGE, "_id"];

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

	fn omit(comment: &str) -> Omit {
		Omit::of(&Tags::parse(comment), format_args!("test"))
	}

	#[test]
	fn omit_follows_the_reference_rules() {
		let all = Omit {
			read: true,
			all: true,
			many: true,
			many_to_many: true,
			filter: true,
			order: true,
			execute: true,
		};
		assert_eq!(omit("@omit"), all);
		assert_eq!(omit("@omit *"), all);
		assert!(omit("@omit read,update").read);
		assert!(omit("@omit :RU").read);
		assert!(!omit("@omit update").read);
		// SubQuery tags its `_tsv` column `@omit all`: that is not `read`.
		assert!(!omit("@omit all").read);
		assert_eq!(omit(""), Omit::default());
	}

	/// Each form takes away what its row of the table on [`Omit`] says, and nothing else.
	#[test]
	fn each_omit_form_takes_away_its_own_thing() {
		let only = |on: fn(&mut Omit)| {
			let mut omit = Omit::default();
			on(&mut omit);
			omit
		};
		assert_eq!(omit("@omit filter"), only(|o| o.filter = true));
		assert_eq!(omit("@omit order"), only(|o| o.order = true));
		assert_eq!(omit("@omit many"), only(|o| o.many = true));
		assert_eq!(omit("@omit all"), only(|o| o.all = true));
		assert_eq!(omit("@omit manyToMany"), only(|o| o.many_to_many = true));
		assert_eq!(omit("@omit :FO"), Omit { filter: true, order: true, ..Omit::default() });
		assert_eq!(omit("@omit execute"), only(|o| o.execute = true));
		assert_eq!(omit("@omit create,update"), Omit::default());
	}

	/// The reference splits the list on `,` and compares the words as they are, so `@omit
	/// update, read` hides nothing there. Here the words are trimmed.
	#[test]
	fn the_words_of_an_omit_list_are_trimmed() {
		assert!(omit("@omit update, read").read);
		assert!(omit("@omit  *").read);
		assert!(!omit("@omit update, filter").read);
	}

	#[test]
	fn the_words_of_an_omit_that_are_not_permissions_are_found() {
		let words = |comment: &str| {
			let tags = Tags::parse(comment);
			tags.omit_words().map(str::to_string).collect::<Vec<_>>()
		};
		assert_eq!(words("@omit read, hide"), ["read", "hide"]);
		assert_eq!(words("@omit manyToMany"), ["manyToMany"]);
		assert_eq!(words("@omit :RZ"), ["read", "Z"]);
		assert!(words("@omit").is_empty());
		assert!(words("@omit *").is_empty());
	}

	#[test]
	fn table_comment_declares_foreign_keys() {
		let comment = "@foreignKey (owner_id) REFERENCES owners (id)|@foreignFieldName pets|@singleForeignFieldName pet\n\
		               @foreignKey (\"vetId\") references vets";
		let keys = TableKeyTags::parse(comment, "app", "t");
		assert_eq!(keys.foreign_keys.len(), 2);
		let first = &keys.foreign_keys[0];
		assert_eq!((first.column.as_str(), first.foreign_table.as_str()), ("owner_id", "owners"));
		assert_eq!(first.foreign_column.as_deref(), Some("id"));
		assert_eq!(first.tags.foreign_field_name.as_deref(), Some("pets"));
		// SubQuery's spelling of `@foreignSingleFieldName` names the single field too.
		assert_eq!(first.tags.foreign_single_field_name.as_deref(), Some("pet"));
		let second = &keys.foreign_keys[1];
		assert_eq!(second.column, "vetId");
		assert_eq!(second.foreign_column, None);
	}

	#[test]
	fn foreign_keys_into_other_schemas_are_not_relations() {
		let keys = TableKeyTags::parse("@foreignKey (a) references other.things (id)", "app", "t");
		assert!(keys.foreign_keys.is_empty());
		let keys = TableKeyTags::parse("@foreignKey (a) references app.things (id)", "app", "t");
		assert_eq!(keys.foreign_keys.len(), 1);
	}

	#[test]
	fn views_declare_keys() {
		let keys = TableKeyTags::parse(
			"@primaryKey id\n@unique code|@fieldName byCode\n@unique a,b",
			"app",
			"t",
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

	fn table(name: &str, columns: &[&str], primary_keys: &[&str]) -> TableInfo {
		TableInfo {
			primary_keys: primary_keys.iter().map(|c| c.to_string()).collect(),
			..TableInfo::new(name, columns.iter().map(|c| column(c)).collect())
		}
	}

	fn names(columns: &[ColumnInfo]) -> Vec<&str> {
		columns.iter().map(|c| c.name.as_str()).collect()
	}

	/// What a table shows is decided here and nowhere else: the internal columns, the ones tagged
	/// `@omit`, and the later of two with one field name are not in `columns`.
	#[test]
	fn a_table_shows_only_the_columns_the_schema_may_expose() {
		let omitted =
			ColumnInfo { omit: Omit { read: true, ..Omit::default() }, ..column("secret") };
		let filter_only =
			ColumnInfo { omit: Omit { filter: true, ..Omit::default() }, ..column("note") };
		let table = TableInfo::new(
			"t",
			vec![
				column("_id"),
				column("id"),
				omitted,
				filter_only,
				column("a_b"),
				column("aB"),
				column("_block_range"),
			],
		);
		// `@omit filter` leaves the column in the schema; only `@omit read` removes it.
		assert_eq!(names(&table.columns), ["id", "note", "a_b"]);
		assert!(table.is_historical);
		assert!(table.column("secret").is_none() && table.column("_id").is_none());
		assert!(table.column_for_field("secret").is_none());
		// A column hidden because of its field name is not found by the field `aB` either.
		assert_eq!(table.column_for_field("aB").map(|c| c.name.as_str()), Some("a_b"));
		// The plumbing finds a hidden column by name, and nothing else does.
		for hidden in ["_id", "secret", "aB", "_block_range"] {
			assert!(table.column_even_if_hidden(hidden).is_some(), "{hidden}");
		}
		assert!(table.column_even_if_hidden("nope").is_none());
	}

	#[test]
	fn a_row_is_read_with_its_exposed_columns_and_its_key() {
		let omitted =
			ColumnInfo { omit: Omit { read: true, ..Omit::default() }, ..column("secret") };
		let mut table = TableInfo::new("t", vec![column("_id"), column("id"), omitted]);
		table.primary_keys = vec!["_id".to_string()];
		assert_eq!(names(&table.row_columns().cloned().collect::<Vec<_>>()), ["id", "_id"]);
		table.primary_keys = vec!["id".to_string()];
		assert_eq!(names(&table.row_columns().cloned().collect::<Vec<_>>()), ["id"]);
	}

	#[test]
	fn lookups_follow_the_unique_keys() {
		let table = TableInfo {
			unique_constraints: vec![UniqueConstraint { columns: vec!["id".to_string()] }],
			..table("test_authors", &["_id", "id", "name", "_block_range"], &["_id"])
		};
		let lookups = table.row_lookups();
		// The hidden primary key is looked up by `id`; the unique constraint on `id` gets its own.
		assert_eq!(lookups.len(), 2);
		assert_eq!(lookups[0].field, "testAuthor");
		assert_eq!(lookups[0].columns, ["id"]);
		assert_eq!(lookups[1].field, "testAuthorById");
		assert_eq!(lookups[1].columns, ["id"]);
	}

	/// A key with a column the schema hides has no lookup: the argument would name that column.
	#[test]
	fn a_key_through_an_omitted_column_has_no_lookup() {
		let omitted = ColumnInfo { omit: Omit { read: true, ..Omit::default() }, ..column("code") };
		let table = TableInfo {
			primary_keys: vec!["code".to_string()],
			..TableInfo::new("t", vec![column("name"), omitted])
		};
		assert!(table.row_lookups().is_empty());
	}

	#[test]
	fn a_table_without_a_key_has_no_lookup() {
		let table = table("daily_treasury_rewards", &["date", "amount"], &[]);
		assert!(table.row_lookups().is_empty());
	}

	#[test]
	fn composite_keys_give_one_argument_per_column() {
		let table = table("positions", &["chain_id", "owner"], &["chain_id", "owner"]);
		let lookups = table.row_lookups();
		assert_eq!(lookups.len(), 1);
		assert_eq!(lookups[0].field, "position");
		assert_eq!(lookups[0].columns, ["chain_id", "owner"]);
	}
}
