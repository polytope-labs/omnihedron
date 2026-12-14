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

//! Dataloader for the statements that every parent row asks.
//!
//! A field under a list of parents reads the database once for each of them: a relation, the
//! rows of a connection, its `totalCount`, its page-info flags, its aggregates. That is the N+1
//! problem, and it multiplies with every level of nesting. A resolver describes the statement for
//! one parent ([`ParentStatement`]) and asks the loader for its rows. The statement reads the
//! values of its parent as `__parent.v1`, `__parent.v2` and so on (see [`parent_value`]), and what
//! every parent shares as `$1…$n`. The loader groups the statements that are the same for
//! different parents, and runs each group as one:
//!
//! ```sql
//! SELECT x.*, __parent.ord AS "__key"
//! FROM unnest($n+1::text[], …, $n+m::text[]) WITH ORDINALITY AS __parent(v1, …, vm, ord)
//! CROSS JOIN LATERAL (<the statement>) AS x
//! ```
//!
//! Each array holds one value of every parent of the group, so the statement is the same
//! whatever the number of parents and one prepared statement serves them all. The rows of a parent
//! are the ones that carry its position in `__key`, in the order the statement gave them: a
//! parent that has none gets an empty list.
//!
//! The parents of a page are resolved at the same time, but the fields of one parent one after
//! another, so a page asks for each field in a round of its own. A parent whose rows lead to more
//! fields (some orders have fills below them and some have none) reaches the next field a round
//! later than the others, and the loader runs it for them as another group: what a request costs
//! is the number of its fields and of the kinds of parent, and not of parents.
//!
//! The loader runs on the request's own client: one that took a connection of its own would hold
//! two for one request, which with enough requests at once leaves every connection waiting for a
//! second (see [`RequestClient`]).

use std::{
	collections::HashMap,
	hash::{Hash, Hasher},
	sync::Arc,
};

use async_graphql::{
	dataloader::{DataLoader, Loader},
	dynamic::ResolverContext,
};
use serde_json::Value;
use tokio_postgres::{Row, types::ToSql};
use tracing::trace;

use crate::{
	db::RequestClient,
	resolvers::pg_to_gql_error,
	sql::{
		builder::array_literal,
		values::{json_to_pg_params, row_to_json},
	},
};

/// The name the statement reads the values of its parent by.
const PARENT: &str = "__parent";

/// The position of a parent in its group, which a row of the batch carries to say which parent it
/// answers. It comes last, so that a statement's own columns keep their places.
const KEY_COLUMN: &str = "__key";

/// The `n`th value of the parent (from 1) as the statement reads it: text, always cast to the
/// type of the column it is compared with, so that a row is found by the equality of that type
/// and not of its text, which differs for equal values (`1` and `1.0`, `char(n)` padding, a time
/// zone).
pub fn parent_value(n: usize, sql_type: &str) -> String {
	format!("{PARENT}.v{n}::{sql_type}")
}

/// The rows a statement answers for one parent.
pub type Rows = Arc<[Row]>;

/// What a statement reads for each of its parents: what the bound on the statements of a request
/// is charged by. A statement for many parents reads what they would have read one by one, and
/// the bound is on what a request reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Reads {
	/// A page of rows, or an aggregate over them: the rows of a connection, its count, its flags,
	/// its aggregates. A statement for `n` parents counts as `n` statements.
	Page,
	/// At most one row: a forward or a one-to-one relation, the junction row of an edge. A
	/// statement reads no more rows than it has parents, so it counts as one statement for each
	/// [`ONE_ROW_PARENTS_PER_STATEMENT`] of them.
	OneRow,
}

/// The parents that a statement of [`Reads::OneRow`] counts as one statement for. It is the
/// number of keys a batch of the loader that came before this one held, which cost one statement
/// (async-graphql's batch size), so that a request that asks a relation of a page of parents is
/// charged what it was, a page of a thousand costing one: the rows of such a statement are bounded
/// by its parents, and the parents by the page above them.
pub const ONE_ROW_PARENTS_PER_STATEMENT: usize = 1_000;

impl Reads {
	/// How many statements the bound counts a statement for `parents` parents as.
	fn charge(self, parents: usize) -> usize {
		match self {
			Reads::Page => parents,
			Reads::OneRow => parents.div_ceil(ONE_ROW_PARENTS_PER_STATEMENT),
		}
	}
}

/// A statement for one parent row, and what it is asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParentStatement {
	/// The statement. It reads the values of its parent as [`parent_value`] and the values that
	/// all parents share as `$1…$n`; at least one value of the parent.
	pub sql: String,
	/// The values of `$1…$n`.
	pub params: Vec<Value>,
	/// The values of the parent, `None` for `NULL`.
	pub values: Vec<Option<String>>,
	/// What the statement reads for each parent, which it is charged by.
	pub reads: Reads,
}

impl Hash for ParentStatement {
	fn hash<H: Hasher>(&self, state: &mut H) {
		// A `Value` has no `Hash`. The statement and the parent tell two keys apart almost always,
		// and `Eq` the rest.
		self.sql.hash(state);
		self.values.hash(state);
		self.reads.hash(state);
	}
}

impl ParentStatement {
	/// What the statements of one group have in common: the statement, what the parents share (as
	/// JSON text, which a `Value` does not hash), how many values each parent has, and what it is
	/// charged by: a group is charged as a whole, so it must be of one kind.
	fn group(&self) -> (&str, String, usize, Reads) {
		(
			&self.sql,
			serde_json::to_string(&self.params).unwrap_or_default(),
			self.values.len(),
			self.reads,
		)
	}
}

/// Runs the statements that were asked for together, as one statement for each distinct one.
pub struct StatementLoader {
	client: Arc<RequestClient>,
}

impl StatementLoader {
	/// The dataloader of a request, or of a subscription. Everything that was asked for in the
	/// same instant is one batch, however many keys there are: a parent row asks for each of its
	/// fields, and a batch that was cut at a number of keys would run the same statement again
	/// for the parents after the cut.
	///
	/// The loader waits a millisecond for its batch, which is for a request whose resolution is
	/// not all done by then to have its batches cut: it is the task that the loader spawns for a
	/// batch that is not run until the request has nothing more to ask, when the request is in a
	/// task of a worker and the spawned task is in the worker's LIFO slot, which no other worker
	/// takes. When it is not (three tasks in a row take the slot, or the request is polled by a
	/// thread that is no worker) an idle worker takes it at once, and only the millisecond keeps
	/// the batch whole: it is cut when one pass of resolution lasts longer than that.
	pub fn dataloader(client: Arc<RequestClient>) -> DataLoader<Self> {
		DataLoader::new(Self { client }, tokio::spawn).max_batch_size(usize::MAX)
	}

	/// Run the statements of a group, which are one statement for different parents: the rows of
	/// each, in the order of the group.
	async fn run(&self, group: &[&ParentStatement]) -> async_graphql::Result<Vec<Rows>> {
		let first = group[0];
		let (shared, columns) = (first.params.len(), first.values.len());

		let mut params = first.params.clone();
		for column in 0..columns {
			// A `NULL` is written as such: quoted, it would be the text `NULL`.
			let values: Vec<Value> = group
				.iter()
				.map(|key| key.values[column].clone().map_or(Value::Null, Value::String))
				.collect();
			params.push(Value::String(array_literal(&values)));
		}
		let arrays: Vec<String> =
			(1..=columns).map(|n| format!("${}::text[]", shared + n)).collect();
		let names: Vec<String> = (1..=columns).map(|n| format!("v{n}")).collect();
		let sql = format!(
			"SELECT x.*, {PARENT}.ord AS \"{KEY_COLUMN}\" \
			 FROM unnest({}) WITH ORDINALITY AS {PARENT}({}, ord) \
			 CROSS JOIN LATERAL ({}) AS x",
			arrays.join(", "),
			names.join(", "),
			first.sql
		);
		trace!(sql = %sql, parents = group.len(), "Executing batched statement");

		let params = json_to_pg_params(&params);
		let refs: Vec<&(dyn ToSql + Sync)> =
			params.iter().map(|p| p.as_ref() as &(dyn ToSql + Sync)).collect();
		// Charged against the bound by what it reads for its parents (see [`Reads`]), and refused
		// as a whole if the request has not so many statements left.
		let charge = first.reads.charge(group.len());
		let rows = self.client.query_charged(charge, &sql, &refs).await.map_err(pg_to_gql_error)?;

		let mut answers: Vec<Vec<Row>> = vec![Vec::new(); group.len()];
		for row in rows {
			// The position of the parent in the group, counted from 1.
			let parent = row
				.try_get::<_, i64>(KEY_COLUMN)
				.ok()
				.and_then(|position| usize::try_from(position.checked_sub(1)?).ok())
				.and_then(|position| answers.get_mut(position));
			if let Some(answer) = parent {
				answer.push(row);
			}
		}
		Ok(answers.into_iter().map(Rows::from).collect())
	}
}

impl Loader<ParentStatement> for StatementLoader {
	/// What each statement came to: one that fails fails the fields that asked for it, and not
	/// the others that share its batch, so the loader itself never fails.
	type Value = async_graphql::Result<Rows>;
	type Error = async_graphql::Error;

	async fn load(
		&self,
		keys: &[ParentStatement],
	) -> Result<HashMap<ParentStatement, Self::Value>, Self::Error> {
		crate::metrics::record_dataloader_batch_size(keys.len());

		// The groups in the order they were first seen in `keys`, which the dataloader takes from a
		// set: the order varies from one batch to the next, and does not matter.
		let mut positions: HashMap<(&str, String, usize, Reads), usize> = HashMap::new();
		let mut groups: Vec<Vec<&ParentStatement>> = Vec::new();
		for key in keys {
			let position = *positions.entry(key.group()).or_insert_with(|| {
				groups.push(Vec::new());
				groups.len() - 1
			});
			groups[position].push(key);
		}

		let mut found = HashMap::with_capacity(keys.len());
		for group in groups {
			let answers = self.run(&group).await;
			for (position, key) in group.into_iter().enumerate() {
				let rows = match &answers {
					Ok(answers) => Ok(answers[position].clone()),
					Err(error) => Err(error.clone()),
				};
				found.insert(key.clone(), rows);
			}
		}
		Ok(found)
	}
}

/// The rows of each of `statements`. They are batched with every statement that is asked for in
/// the same instant, by the fields of the other parents.
pub async fn load_many(
	ctx: &ResolverContext<'_>,
	statements: impl IntoIterator<Item = ParentStatement>,
) -> async_graphql::Result<HashMap<ParentStatement, Rows>> {
	let loader = ctx
		.data::<DataLoader<StatementLoader>>()
		.map_err(|_| async_graphql::Error::new("Missing DataLoader in context"))?;
	loader
		.load_many(statements)
		.await?
		.into_iter()
		.map(|(key, rows)| Ok((key, rows?)))
		.collect()
}

/// The rows of `statement` for its parent.
pub async fn load(
	ctx: &ResolverContext<'_>,
	statement: ParentStatement,
) -> async_graphql::Result<Rows> {
	let mut found = load_many(ctx, [statement.clone()]).await?;
	found.remove(&statement).ok_or_else(|| {
		async_graphql::Error::new("internal: the dataloader gave no answer for a statement")
	})
}

/// A row of a batch as JSON, without the key that says which parent it answers.
pub fn row_json(row: &Row) -> Value {
	let mut node = row_to_json(row);
	if let Some(map) = node.as_object_mut() {
		map.remove(KEY_COLUMN);
	}
	node
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use async_graphql::dataloader::Loader;
	use axum::http::Method;
	use serde_json::json;

	use super::{
		ONE_ROW_PARENTS_PER_STATEMENT, ParentStatement, Reads, StatementLoader, parent_value,
	};
	use crate::{
		db::RequestClient,
		pipeline::apollo::{ApqCache, Ctx, run_http_query},
		schema::testing::{Scratch, database_schema},
	};

	/// A request holds the connection of its first statement while it waits for the loader, so a
	/// loader that took a connection of its own left every connection of a small pool held by a
	/// request that waited for a second one: nothing finished until the request deadline.
	#[tokio::test]
	async fn more_requests_than_connections_can_each_load_a_forward_relation() {
		let Some(pool) = crate::db::pool::database_pool(2).await else { return };
		let pool = Arc::new(pool);
		let flags = ["--unsafe", "--query-limit", "1000", "--query-timeout", "2000"];
		let Some((schema, cfg)) = database_schema(&pool, "omniplex", &flags).await else { return };
		let apq = ApqCache::default();
		let ctx = Ctx { schema, cfg: &cfg, pool: Some(&pool), apq: &apq };

		let body = json!({ "query": "{ iOrderV3Fills(first: 3) { nodes { id order { id } } } }" });
		let replies = futures::future::join_all(
			(0..6).map(|_| run_http_query(&ctx, &Method::POST, body.clone())),
		)
		.await;
		for reply in replies {
			assert_eq!(reply.status, 200, "{}", reply.body);
			let answer: serde_json::Value = serde_json::from_str(&reply.body).unwrap();
			let nodes = answer["data"]["iOrderV3Fills"]["nodes"].as_array().expect("nodes");
			assert_eq!(nodes.len(), 3, "{answer}");
			assert!(nodes.iter().all(|node| node["order"]["id"].is_string()), "{answer}");
		}
		// Every connection is back, and none was added for the loaders.
		assert_eq!(pool.status().size, 2);
		assert_eq!(pool.status().available, 2);
	}

	fn statement(sql: &str, values: &[Option<&str>]) -> ParentStatement {
		ParentStatement {
			sql: sql.to_string(),
			params: vec![],
			values: values.iter().map(|value| value.map(str::to_string)).collect(),
			reads: Reads::Page,
		}
	}

	fn loader(pool: &deadpool_postgres::Pool) -> StatementLoader {
		StatementLoader { client: Arc::new(RequestClient::new(pool)) }
	}

	/// The client gets PostgreSQL's message, as from every other resolver, not the `db error` that
	/// the driver prints for an error that came from the server. A statement that fails fails its
	/// own parents only: the others that were batched with it are answered.
	#[tokio::test]
	async fn a_failing_statement_reports_the_message_of_postgresql_and_fails_alone() {
		let Some(pool) = crate::db::pool::database_pool(1).await else { return };
		let loader = loader(&pool);
		let missing = statement("SELECT 1 FROM omniplex.no_such_table", &[Some("1")]);
		let fine = statement(&format!("SELECT {}", parent_value(1, "text")), &[Some("1")]);
		let found = loader.load(&[missing.clone(), fine.clone()]).await.unwrap();
		let error = found[&missing].as_ref().unwrap_err();
		assert_eq!(error.message, "relation \"omniplex.no_such_table\" does not exist");
		assert_eq!(found[&fine].as_ref().unwrap().len(), 1);
	}

	/// The rows of a parent are its own, in the order its statement gave them: a parent with no
	/// rows has none, and neither has one whose value is `NULL`.
	#[tokio::test]
	async fn each_parent_gets_its_own_rows_in_order() {
		let Some(pool) = crate::db::pool::database_pool(1).await else { return };
		let loader = loader(&pool);
		let counting = |n: Option<&str>| {
			let sql = format!(
				"SELECT g, {} AS m FROM generate_series(1, {}) g ORDER BY g DESC",
				parent_value(2, "int"),
				parent_value(1, "int")
			);
			statement(&sql, &[n, Some("7")])
		};
		let parents = [Some("3"), Some("0"), None, Some("2")];
		let keys: Vec<ParentStatement> = parents.iter().map(|n| counting(*n)).collect();
		let found = loader.load(&keys).await.unwrap();
		assert_eq!(found.len(), 4);
		let rows = |n: Option<&str>| -> Vec<(i32, i32)> {
			found[&counting(n)]
				.as_ref()
				.unwrap()
				.iter()
				.map(|row| (row.get("g"), row.get("m")))
				.collect()
		};
		assert_eq!(rows(Some("3")), [(3, 7), (2, 7), (1, 7)]);
		assert_eq!(rows(Some("0")), []);
		assert_eq!(rows(None), []);
		assert_eq!(rows(Some("2")), [(2, 7), (1, 7)]);
	}

	/// A nested connection costs the same statements for a page of one parent and for a page of
	/// a hundred: the statements of its rows and its count, once for the whole page, whatever the
	/// number of parents. The query is the one of issue 40, which ran `2 + 8 × orders + 2 × fills`
	/// statements: two for the page, and two for each of its five nested connections.
	///
	/// The page is of orders that have fills, so that the connection under the fills is asked too.
	/// The fields of one parent are resolved one after another, so a page whose parents differ
	/// (some have fills, and some have not) reaches the last field of those with fills one round
	/// later, and the loader runs it for them in a statement of its own: what it costs is the
	/// number of fields and of kinds of parent, never the number of parents.
	///
	/// It runs on the scheduler that the server has, and the request in a task of a worker, as the
	/// server's is: what the loader spawns is run by the worker when the request is idle. On the
	/// scheduler of a test, which has one thread, the batch could not be cut at all.
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn a_nested_query_costs_the_same_statements_for_any_page_size() {
		use crate::schema::testing::query_counting;

		let Some(pool) = crate::db::pool::database_pool(2).await else { return };
		let pool = Arc::new(pool);
		let flags = ["--unsafe", "--query-limit", "1000"];
		let Some(schema) = database_schema(&pool, "omniplex", &flags).await else { return };

		let query = |first: usize, filter: &str| {
			format!(
				"{{ iOrderV3s(first: {first}{filter}) {{ totalCount nodes {{ id \
				 inputAssets(first: 100) {{ totalCount nodes {{ token amount index }} }} \
				 outputAssets(first: 100) {{ totalCount nodes {{ token amount index beneficiary filled }} }} \
				 fills(first: 100) {{ totalCount nodes {{ chain timestamp blockNumber transactionHash \
				   outputAssets(first: 100) {{ totalCount nodes {{ token amount index amountReceived }} }} }} }} \
				 partialFills(first: 100) {{ totalCount nodes {{ id }} }} }} }} }}"
			)
		};
		let with_fills = ", filter: { fillsExist: true }";
		// Orders that have fills, one and all there are (fewer than a hundred), and then pages of
		// every kind of order: a hundred, and all 320.
		let queries =
			[query(1, with_fills), query(100, with_fills), query(100, ""), query(320, "")];
		let counted = tokio::spawn(async move {
			let mut counted = Vec::new();
			for query in &queries {
				counted.push(query_counting(&pool, &schema, query).await);
			}
			counted
		})
		.await
		.unwrap();
		for (answer, _) in &counted {
			assert!(answer["errors"].is_null(), "{answer}");
		}
		let [(one, one_count), (many, many_count), (hundred, hundred_count), (all, all_count)] =
			&counted[..]
		else {
			unreachable!("four queries")
		};
		let fills_under = |answer: &serde_json::Value, orders: usize| {
			let nodes = answer["data"]["iOrderV3s"]["nodes"].as_array().expect("nodes");
			assert_eq!(nodes.len(), orders, "{answer}");
			let fills: Vec<&serde_json::Value> = nodes
				.iter()
				.flat_map(|node| node["fills"]["nodes"].as_array().expect("fills").iter())
				.collect();
			assert!(!fills.is_empty(), "orders with fills: {answer}");
			assert!(fills.iter().all(|fill| fill["outputAssets"]["totalCount"].is_u64()));
		};
		fills_under(one, 1);
		let orders = many["data"]["iOrderV3s"]["nodes"].as_array().map_or(0, Vec::len);
		assert!(orders > 1, "{orders} orders with fills");
		fills_under(many, orders);
		assert_eq!((*one_count, *many_count), (12, 12));
		// The same for pages of every kind of order, whatever their size.
		assert_eq!(hundred["data"]["iOrderV3s"]["nodes"].as_array().map(Vec::len), Some(100));
		assert_eq!(all["data"]["iOrderV3s"]["nodes"].as_array().map(Vec::len), Some(320));
		assert_eq!(hundred_count, all_count);
	}

	type Built = (async_graphql::dynamic::Schema, Arc<crate::config::Config>);

	/// Owners with the rows that belong to them, by every kind of relation. Owners 5 and 9 have no
	/// `code`, the unique column that `badges` reference, and badge 100 has no owner: a `NULL` key
	/// matches no row. Some owners have none of the rows of a relation. The `ref` of an owner is a
	/// `char(7)` that `chips`, a `char(3)`, refer to: the key of owner 2 (`abcdefg`) starts as the
	/// key of owner 1 (`abc`), and is not it. `logs` have no key, `marks`
	/// may link an owner to a tag more than once, `accounts` and `entries` are historical.
	const NESTED: &str = r#"CREATE TABLE {s}.owners (id int PRIMARY KEY, code text UNIQUE, name text, ref char(7) UNIQUE);
CREATE TABLE {s}.chips (id int PRIMARY KEY, owner_ref char(3) REFERENCES {s}.owners (ref));
CREATE TABLE {s}.pets (id int PRIMARY KEY, owner_id int NOT NULL REFERENCES {s}.owners (id), size int NOT NULL, price numeric);
CREATE TABLE {s}.badges (id int PRIMARY KEY, owner_code text REFERENCES {s}.owners (code), level int NOT NULL);
CREATE TABLE {s}.logs (owner_id int NOT NULL REFERENCES {s}.owners (id), n int NOT NULL);
CREATE TABLE {s}.profiles (id int PRIMARY KEY, owner_id int NOT NULL UNIQUE REFERENCES {s}.owners (id), bio text);
CREATE TABLE {s}.tags (id int PRIMARY KEY, label text);
CREATE TABLE {s}.owner_tags (owner_id int NOT NULL REFERENCES {s}.owners (id), tag_id int NOT NULL REFERENCES {s}.tags (id), weight int NOT NULL, PRIMARY KEY (owner_id, tag_id));
CREATE TABLE {s}.marks (id int PRIMARY KEY, owner_id int NOT NULL REFERENCES {s}.owners (id), tag_id int NOT NULL REFERENCES {s}.tags (id), note text);
CREATE TABLE {s}.accounts (_id uuid PRIMARY KEY DEFAULT gen_random_uuid(), id text NOT NULL, label text NOT NULL, _block_range int8range NOT NULL);
CREATE TABLE {s}.entries (_id uuid PRIMARY KEY DEFAULT gen_random_uuid(), id text NOT NULL, account_id text NOT NULL, amount int NOT NULL, _block_range int8range NOT NULL);
COMMENT ON TABLE {s}.entries IS '@foreignKey (account_id) REFERENCES accounts (id)|@foreignFieldName entries';
INSERT INTO {s}.owners (id, code, name) SELECT g, CASE WHEN g IN (5, 9) THEN NULL ELSE 'c' || g END, 'o' || g FROM generate_series(1, 12) g;
UPDATE {s}.owners SET ref = CASE id WHEN 1 THEN 'abc' WHEN 2 THEN 'abcdefg' ELSE 'abd' END WHERE id <= 3;
INSERT INTO {s}.chips VALUES (1, 'abc'), (2, 'abc'), (3, 'abd');
INSERT INTO {s}.pets SELECT row_number() OVER (ORDER BY o.id, k), o.id, 1 + (o.id * 3 + k * 5) % 4, 1.5 * k FROM {s}.owners o, generate_series(1, 4) k WHERE k <= o.id % 5 ORDER BY o.id, k;
INSERT INTO {s}.badges SELECT row_number() OVER (ORDER BY o.id, k), o.code, k FROM {s}.owners o, generate_series(1, 3) k WHERE k <= o.id % 4 AND o.code IS NOT NULL ORDER BY o.id, k;
INSERT INTO {s}.badges VALUES (100, NULL, 9);
INSERT INTO {s}.logs SELECT o.id, k FROM {s}.owners o, generate_series(1, 4) k WHERE k <= o.id % 4 ORDER BY k, o.id;
INSERT INTO {s}.profiles SELECT id, id, 'bio' || id FROM {s}.owners WHERE id % 2 = 1;
INSERT INTO {s}.tags SELECT g, 'tag' || g FROM generate_series(1, 5) g;
INSERT INTO {s}.owner_tags SELECT o.id, 1 + (o.id + k) % 5, o.id * 10 + k FROM {s}.owners o, generate_series(0, 3) k WHERE k < o.id % 4;
INSERT INTO {s}.marks SELECT row_number() OVER (ORDER BY o.id, k), o.id, 1 + (o.id + k / 2) % 5, 'note' || k FROM {s}.owners o, generate_series(0, 3) k WHERE k < o.id % 4 ORDER BY o.id, k;
INSERT INTO {s}.accounts (id, label, _block_range) VALUES ('a1', 'a1 v1', int8range(1, 10)), ('a1', 'a1 v2', int8range(10, NULL)), ('a2', 'a2', int8range(1, NULL)), ('a3', 'a3', int8range(12, NULL));
INSERT INTO {s}.entries (id, account_id, amount, _block_range) VALUES ('e1', 'a1', 1, int8range(1, NULL)), ('e2', 'a1', 2, int8range(1, 10)), ('e3', 'a1', 3, int8range(10, NULL)), ('e4', 'a2', 4, int8range(1, NULL)), ('e5', 'a2', 5, int8range(11, NULL)), ('e6', 'a1', 6, int8range(20, NULL));
"#;

	/// The `data` of an answer that has no errors.
	async fn data(scratch: &Scratch, schema: &Built, query: &str) -> serde_json::Value {
		let answer = scratch.query(schema, query).await;
		assert!(answer["errors"].is_null(), "{query}: {answer}");
		answer["data"].clone()
	}

	/// A connection under an owner, and the root connection of the same rows.
	struct Link {
		/// The field of an owner.
		field: &'static str,
		/// The root field of the rows.
		root: &'static str,
		/// The column of the owner that the rows belong by.
		key: &'static str,
		/// What the rows are filtered by to belong to an owner: `{}` is its key.
		anchor: &'static str,
		/// What no row meets, for an owner whose key is `NULL`.
		none: &'static str,
		/// What is read of the connection.
		selection: &'static str,
	}

	/// `(args)`, or nothing when there are none.
	fn arguments(parts: &[&str]) -> String {
		let parts: Vec<&str> = parts.iter().copied().filter(|part| !part.is_empty()).collect();
		if parts.is_empty() { String::new() } else { format!("({})", parts.join(", ")) }
	}

	/// The connection of every owner, asked for in one query with `window` and `filter` for the
	/// page, is what the root connection of its rows says for that owner alone. The root
	/// connection runs its statements on its own, for one connection, as every connection did
	/// before they were run for a page of parents at once.
	async fn assert_as_alone(
		scratch: &Scratch,
		schema: &Built,
		link: &Link,
		window: &str,
		filter: Option<&str>,
	) {
		let filter_arg = filter.map(|filter| format!("filter: {filter}")).unwrap_or_default();
		let args = arguments(&[window, &filter_arg]);
		let query = format!(
			"{{ owners(orderBy: ID_ASC) {{ nodes {{ id code ref rows: {}{args} {{ {} }} }} }} }}",
			link.field, link.selection
		);
		let owners = data(scratch, schema, &query).await;
		let owners = owners["owners"]["nodes"].as_array().expect("owners");
		assert_eq!(owners.len(), 12);
		for owner in owners {
			let key = &owner[link.key];
			let anchor = match key.is_null() {
				true => link.none.to_string(),
				false => link.anchor.replace("{}", &key.to_string()),
			};
			let anchored = match filter {
				Some(filter) => format!("{{ and: [{{ {anchor} }}, {filter}] }}"),
				None => format!("{{ {anchor} }}"),
			};
			let root_args = arguments(&[window, &format!("filter: {anchored}")]);
			let query = format!("{{ {}{root_args} {{ {} }} }}", link.root, link.selection);
			let alone = data(scratch, schema, &query).await;
			assert_eq!(
				owner["rows"], alone[link.root],
				"{}{args} of owner {}\n{query}",
				link.field, owner["id"]
			);
		}
	}

	/// The cursor of the row of `root` at `offset`, in the order `order`.
	async fn cursor_at(
		scratch: &Scratch,
		schema: &Built,
		root: &str,
		order: &str,
		offset: usize,
	) -> String {
		let query = format!(
			"{{ {root}{} {{ edges {{ cursor }} }} }}",
			arguments(&[order, &format!("first: 1, offset: {offset}")])
		);
		let rows = data(scratch, schema, &query).await;
		rows[root]["edges"][0]["cursor"].as_str().expect("a cursor").to_string()
	}

	/// The pages to ask for: the arguments a client combines, with the cursor of a row in the
	/// middle, in the order `order` (which may be none).
	fn windows(
		order: &str,
		cursor: &str,
		filter: &'static str,
	) -> Vec<(String, Option<&'static str>)> {
		let with = |window: &str| match (order.is_empty(), window.is_empty()) {
			(_, true) => order.to_string(),
			(true, false) => window.to_string(),
			(false, false) => format!("{order}, {window}"),
		};
		let mut pages: Vec<(String, Option<&'static str>)> = [
			"",
			"first: 2",
			"first: 2, offset: 1",
			"offset: 1",
			"last: 2",
			&format!("first: 2, after: \"{cursor}\""),
			&format!("after: \"{cursor}\""),
			&format!("last: 2, before: \"{cursor}\""),
			&format!("before: \"{cursor}\""),
		]
		.iter()
		.map(|window| (with(window), None))
		.collect();
		pages.push((with("first: 2"), Some(filter)));
		pages.push((with("last: 1"), Some(filter)));
		pages
	}

	/// Every kind of nested connection gives each parent of a page the answer it would get alone:
	/// the rows of `first` and `offset`, `last`, cursors before and after (by key, and by row
	/// number where the rows have none), `orderBy`, `filter`, the count, `pageInfo`, and the
	/// aggregates. And an owner without rows, and one whose key is `NULL`, are answered as such.
	#[tokio::test]
	async fn every_parent_of_a_page_is_answered_as_it_would_be_alone() {
		use crate::schema::cursor::encode_value;
		let Some(scratch) = Scratch::create("nested", NESTED, 2).await else { return };
		let schema = scratch.schema(&[]).await;

		let pets = Link {
			field: "pets",
			root: "pets",
			key: "id",
			anchor: "ownerId: { equalTo: {} }",
			none: "id: { equalTo: -1 }",
			selection: "totalCount nodes { id size price } edges { cursor node { id } } \
				pageInfo { hasNextPage hasPreviousPage startCursor endCursor } \
				aggregates { count sum { size } } groupedAggregates(groupBy: [SIZE]) { keys count }",
		};
		let badges = Link {
			field: "badgesByOwnerCode",
			root: "badges",
			key: "code",
			anchor: "ownerCode: { equalTo: {} }",
			none: "id: { equalTo: -1 }",
			selection: "totalCount nodes { id level } edges { cursor } \
				pageInfo { hasNextPage hasPreviousPage startCursor endCursor } \
				aggregates { count sum { level } } groupedAggregates(groupBy: [LEVEL]) { keys count }",
		};
		let chips = Link {
			field: "chipsByOwnerRef",
			root: "chips",
			key: "ref",
			anchor: "ownerRef: { equalTo: {} }",
			none: "id: { equalTo: -1 }",
			selection: "totalCount nodes { id } edges { cursor } \
				pageInfo { hasNextPage hasPreviousPage startCursor endCursor } \
				aggregates { count }",
		};
		let tags = Link {
			field: "tagsByOwnerTagOwnerIdAndTagId",
			root: "tags",
			key: "id",
			anchor: "ownerTags: { some: { ownerId: { equalTo: {} } } }",
			none: "id: { equalTo: -1 }",
			selection: "totalCount nodes { id label } edges { cursor node { id } } \
				pageInfo { hasNextPage hasPreviousPage startCursor endCursor } \
				aggregates { count } groupedAggregates(groupBy: [LABEL]) { keys count }",
		};
		let logs = Link {
			field: "logs",
			root: "logs",
			key: "id",
			anchor: "ownerId: { equalTo: {} }",
			none: "n: { equalTo: -1 }",
			selection: "totalCount nodes { n } edges { cursor } \
				pageInfo { hasNextPage hasPreviousPage startCursor endCursor } \
				aggregates { count sum { n } } groupedAggregates(groupBy: [N]) { keys count }",
		};

		for (link, order, filter, row) in [
			(&pets, "", "{ size: { greaterThan: 1 } }", 3),
			(&pets, "orderBy: [SIZE_DESC, ID_ASC]", "{ size: { lessThan: 4 } }", 3),
			(&badges, "", "{ level: { greaterThan: 1 } }", 3),
			(&badges, "orderBy: [LEVEL_DESC, ID_ASC]", "{ level: { lessThan: 3 } }", 3),
			(&chips, "", "{ id: { greaterThan: 1 } }", 1),
			(&tags, "", "{ id: { greaterThan: 1 } }", 3),
			(&tags, "orderBy: [LABEL_DESC]", "{ id: { lessThan: 5 } }", 3),
		] {
			let cursor = cursor_at(&scratch, &schema, link.root, order, row).await;
			for (window, filter) in windows(order, &cursor, filter) {
				assert_as_alone(&scratch, &schema, link, &window, filter).await;
			}
		}

		// The rows of a table with no key are numbered, and their cursors are the numbers.
		let at = |n: usize| encode_value(&json!(["natural", n]));
		for (window, filter) in [
			("".to_string(), None),
			("first: 2".to_string(), None),
			("first: 2, offset: 1".to_string(), None),
			("offset: 1".to_string(), None),
			(format!("first: 2, after: \"{}\"", at(1)), None),
			(format!("after: \"{}\"", at(2)), None),
			(format!("before: \"{}\"", at(3)), None),
			(format!("after: \"{}\", before: \"{}\"", at(1), at(4)), None),
			("first: 2".to_string(), Some("{ n: { greaterThan: 1 } }")),
		] {
			assert_as_alone(&scratch, &schema, &logs, &window, filter).await;
		}

		// A parent with rows is not given another's, and one with none is told so.
		let count = data(
			&scratch,
			&schema,
			"{ owners(orderBy: ID_ASC) { nodes { id pets { totalCount } badgesByOwnerCode { totalCount } } } }",
		)
		.await;
		let counts: Vec<(i64, i64)> = count["owners"]["nodes"]
			.as_array()
			.unwrap()
			.iter()
			.map(|owner| {
				(
					owner["pets"]["totalCount"].as_i64().unwrap(),
					owner["badgesByOwnerCode"]["totalCount"].as_i64().unwrap(),
				)
			})
			.collect();
		// Pets: `id % 5`. Badges: `id % 4`, none for the two owners without a code.
		let expected: Vec<(i64, i64)> = (1..=12)
			.map(|id| (id % 5, if id == 5 || id == 9 { 0 } else { id % 4 }))
			.collect();
		assert_eq!(counts, expected);

		// A key is cast to a type that holds it whole: the `char(7)` of owner 2 was cut to `abc`,
		// and had the chips of owner 1.
		let chips = data(
			&scratch,
			&schema,
			"{ owners(orderBy: ID_ASC) { nodes { id chipsByOwnerRef { totalCount } } } }",
		)
		.await;
		let chips: Vec<i64> = chips["owners"]["nodes"]
			.as_array()
			.unwrap()
			.iter()
			.map(|owner| owner["chipsByOwnerRef"]["totalCount"].as_i64().unwrap())
			.collect();
		assert_eq!(chips, [2, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0]);

		// The columns of the junction row between an owner and a tag, read from the edges.
		let owners = data(
			&scratch,
			&schema,
			"{ owners(orderBy: ID_ASC) { nodes { id tagsByOwnerTagOwnerIdAndTagId { \
			 edges { weight node { id } } } } } }",
		)
		.await;
		let database = scratch.pool.get().await.unwrap();
		for owner in owners["owners"]["nodes"].as_array().unwrap() {
			let id = owner["id"].as_i64().unwrap() as i32;
			let rows = database
				.query(
					&format!(
						"SELECT tag_id, weight FROM {}.owner_tags WHERE owner_id = $1 ORDER BY tag_id",
						scratch.name
					),
					&[&id],
				)
				.await
				.unwrap();
			let expected: Vec<(i64, i64)> = rows
				.iter()
				.map(|row| (row.get::<_, i32>(0) as i64, row.get::<_, i32>(1) as i64))
				.collect();
			let edges: Vec<(i64, i64)> = owner["tagsByOwnerTagOwnerIdAndTagId"]["edges"]
				.as_array()
				.unwrap()
				.iter()
				.map(|edge| {
					(edge["node"]["id"].as_i64().unwrap(), edge["weight"].as_i64().unwrap())
				})
				.collect();
			assert_eq!(edges, expected, "owner {id}");
		}
		drop(database);

		// The junction rows between an owner and a tag, when there may be several.
		let query = |nested: &str| {
			format!(
				"{{ owners(orderBy: ID_ASC) {{ nodes {{ id tagsByMarkOwnerIdAndTagId {{ edges {{ \
				 node {{ id }} {nested} }} }} }} }} }}"
			)
		};
		let marks = "totalCount nodes { id note } pageInfo { hasNextPage hasPreviousPage }";
		let owners = data(
			&scratch,
			&schema,
			&query(&format!("marks(orderBy: ID_ASC, first: 2) {{ {marks} }}")),
		)
		.await;
		let mut seen = 0;
		for owner in owners["owners"]["nodes"].as_array().unwrap() {
			for edge in owner["tagsByMarkOwnerIdAndTagId"]["edges"].as_array().unwrap() {
				let (owner_id, tag_id) = (&owner["id"], &edge["node"]["id"]);
				let alone = data(
					&scratch,
					&schema,
					&format!(
						"{{ marks(orderBy: ID_ASC, first: 2, filter: {{ and: [{{ ownerId: {{ equalTo: {owner_id} }} }}, \
						 {{ tagId: {{ equalTo: {tag_id} }} }}] }}) {{ {marks} }} }}"
					),
				)
				.await;
				assert_eq!(edge["marks"], alone["marks"], "owner {owner_id}, tag {tag_id}");
				seen += 1;
			}
		}
		assert!(seen > 10, "{seen} edges");
		scratch.remove().await;
	}

	/// A relation to one row, in either direction, answers each parent of a page with its own row:
	/// the row of a one-to-one relation, the row a key refers to (and none for a key that is
	/// `NULL`), and, in a historical table, the version that was current at the height the page is
	/// read at.
	#[tokio::test]
	async fn relations_to_one_row_answer_each_parent_with_its_own() {
		let Some(scratch) = Scratch::create("single", NESTED, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let ask = |query: String| {
			let (scratch, schema) = (&scratch, &schema);
			async move { data(scratch, schema, &query).await }
		};
		let first = |connection: &serde_json::Value| connection["nodes"][0].clone();

		// One-to-one, backwards: owners with an odd id have a profile.
		let owners =
			ask("{ owners(orderBy: ID_ASC) { nodes { id profile { id bio } } } }".into()).await;
		for owner in owners["owners"]["nodes"].as_array().unwrap() {
			let id = &owner["id"];
			let alone = ask(format!(
				"{{ profiles(filter: {{ ownerId: {{ equalTo: {id} }} }}) {{ nodes {{ id bio }} }} }}"
			))
			.await;
			assert_eq!(owner["profile"], first(&alone["profiles"]), "owner {id}");
		}

		// Forwards, by the key of the row and by a unique column that can be `NULL`.
		let pets =
			ask("{ pets(orderBy: ID_ASC) { nodes { id ownerId owner { id name } } } }".into())
				.await;
		let pets = pets["pets"]["nodes"].as_array().unwrap();
		assert!(pets.len() > 10);
		for pet in pets {
			let owner = &pet["ownerId"];
			let alone = ask(format!(
				"{{ owners(filter: {{ id: {{ equalTo: {owner} }} }}) {{ nodes {{ id name }} }} }}"
			))
			.await;
			assert_eq!(pet["owner"], first(&alone["owners"]), "pet {}", pet["id"]);
		}
		let badges = ask(
			"{ badges(orderBy: ID_ASC) { nodes { id ownerCode ownerByOwnerCode { id code } } } }"
				.into(),
		)
		.await;
		let (mut owned, mut orphans) = (0, 0);
		for badge in badges["badges"]["nodes"].as_array().unwrap() {
			let code = &badge["ownerCode"];
			if code.is_null() {
				assert!(badge["ownerByOwnerCode"].is_null(), "{badge}");
				orphans += 1;
				continue;
			}
			let alone = ask(format!(
				"{{ owners(filter: {{ code: {{ equalTo: {code} }} }}) {{ nodes {{ id code }} }} }}"
			))
			.await;
			assert_eq!(badge["ownerByOwnerCode"], first(&alone["owners"]), "badge {}", badge["id"]);
			owned += 1;
		}
		assert!(owned > 5 && orphans == 1, "{owned} badges of an owner, {orphans} of none");

		// History: each version of an account has the entries that were current at the same height.
		let page = "totalCount nodes { id amount } pageInfo { hasNextPage hasPreviousPage } \
		            aggregates { count sum { amount } }";
		for height in ["1", "5", "10", "12", "25"] {
			let accounts = ask(format!(
				"{{ accounts(blockHeight: \"{height}\", orderBy: ID_ASC) {{ nodes {{ id label \
				 entries(orderBy: AMOUNT_ASC) {{ {page} }} }} }} }}"
			))
			.await;
			for account in accounts["accounts"]["nodes"].as_array().unwrap() {
				let id = &account["id"];
				let alone = ask(format!(
					"{{ entries(blockHeight: \"{height}\", orderBy: AMOUNT_ASC, \
					 filter: {{ accountId: {{ equalTo: {id} }} }}) {{ {page} }} }}"
				))
				.await;
				assert_eq!(account["entries"], alone["entries"], "account {id} at {height}");
			}
			let entries = ask(format!(
				"{{ entries(blockHeight: \"{height}\", orderBy: AMOUNT_ASC) {{ nodes {{ id accountId \
				 account {{ id label }} }} }} }}"
			))
			.await;
			for entry in entries["entries"]["nodes"].as_array().unwrap() {
				let account = &entry["accountId"];
				let alone = ask(format!(
					"{{ accounts(blockHeight: \"{height}\", filter: {{ id: {{ equalTo: {account} }} }}) \
					 {{ nodes {{ id label }} }} }}"
				))
				.await;
				assert_eq!(
					entry["account"],
					first(&alone["accounts"]),
					"entry {} at {height}",
					entry["id"]
				);
			}
		}
		// And the versions differ with the height, so that this tells them apart.
		let early =
			ask("{ accounts(blockHeight: \"5\", orderBy: ID_ASC) { nodes { label } } }".into())
				.await;
		let late =
			ask("{ accounts(blockHeight: \"12\", orderBy: ID_ASC) { nodes { label } } }".into())
				.await;
		assert_ne!(early, late);
		scratch.remove().await;
	}

	/// A statement that PostgreSQL refuses fails the fields that asked for it, and not the others
	/// that were batched with it: `bad` asks the pets of every owner with a price that is not a
	/// number, and `good` asks them as they are.
	#[tokio::test]
	async fn a_statement_that_fails_does_not_fail_the_fields_that_share_its_batch() {
		let Some(scratch) = Scratch::create("isolated", NESTED, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let answer = scratch
			.query(
				&schema,
				"{ bad: owners(orderBy: ID_ASC) { nodes { id pets(filter: { price: { equalTo: \"x\" } }) { totalCount } } } \
				 good: owners(orderBy: ID_ASC) { nodes { id pets { totalCount } } } }",
			)
			.await;
		let errors = answer["errors"].as_array().expect("an error");
		assert_eq!(errors.len(), 1, "{answer}");
		assert!(
			errors[0]["message"]
				.as_str()
				.unwrap()
				.contains("invalid input syntax for type numeric"),
			"{answer}"
		);
		assert_eq!(errors[0]["path"], json!(["bad"]));
		assert_eq!(answer["data"]["bad"], json!(null));
		let counts: Vec<i64> = answer["data"]["good"]["nodes"]
			.as_array()
			.expect("the other field answers")
			.iter()
			.map(|owner| owner["pets"]["totalCount"].as_i64().unwrap())
			.collect();
		assert_eq!(counts, (1..=12).map(|id| id % 5).collect::<Vec<i64>>());
		scratch.remove().await;
	}

	/// What a request may read stays bounded: a statement for a page of parents counts as one for
	/// each parent, so a nested query whose parents of every level pass the bound is refused before
	/// the statement that would read them runs, and one under the bound answers. In 2.0.0 each
	/// parent had a statement of its own, and the bound was on what they read together.
	#[tokio::test]
	async fn a_statement_for_more_parents_than_the_request_has_left_is_refused_before_it_runs() {
		use crate::schema::testing::query_bounded;
		let ddl = "CREATE TABLE {s}.owners (id int PRIMARY KEY); \
			CREATE TABLE {s}.pets (id int PRIMARY KEY, owner_id int NOT NULL REFERENCES {s}.owners (id)); \
			CREATE TABLE {s}.toys (id int PRIMARY KEY, pet_id int NOT NULL REFERENCES {s}.pets (id)); \
			INSERT INTO {s}.owners SELECT g FROM generate_series(1, 10) g; \
			INSERT INTO {s}.pets SELECT g, 1 + g % 10 FROM generate_series(1, 100) g; \
			INSERT INTO {s}.toys SELECT g, 1 + g % 100 FROM generate_series(1, 300) g;";
		let Some(scratch) = Scratch::create("bounded", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let query = "{ owners(orderBy: ID_ASC) { nodes { id pets { nodes { id toys { nodes { id } } } } } } }";

		// The owners (1), the pets of 10 owners (10), the toys of 100 pets (100).
		let (answer, sent, charged) = query_bounded(&scratch.pool, &schema, query, 111).await;
		assert!(answer["errors"].is_null(), "{answer}");
		assert_eq!((sent, charged), (3, 111));
		let owners = answer["data"]["owners"]["nodes"].as_array().unwrap();
		let toys: usize = owners
			.iter()
			.flat_map(|owner| owner["pets"]["nodes"].as_array().unwrap())
			.map(|pet| pet["toys"]["nodes"].as_array().unwrap().len())
			.sum();
		assert_eq!(toys, 300);

		// One too few: the toys are refused whole, the statement is not sent, and costs nothing.
		let (answer, sent, charged) = query_bounded(&scratch.pool, &schema, query, 110).await;
		assert_eq!(
			answer["errors"][0]["message"], "The request ran more than 110 statements.",
			"{answer}"
		);
		assert_eq!((sent, charged), (2, 11));
		scratch.remove().await;
	}

	/// A statement is charged by what it reads for each of its parents: as many statements as it
	/// has parents for a page of rows, and one for each thousand parents for one row.
	#[test]
	fn a_statement_is_charged_by_what_it_reads_for_its_parents() {
		let step = ONE_ROW_PARENTS_PER_STATEMENT;
		for parents in [1, 7, step, step + 1, 10 * step, 10 * step + 1] {
			assert_eq!(Reads::Page.charge(parents), parents);
			assert_eq!(Reads::OneRow.charge(parents), parents.div_ceil(step));
		}
		assert_eq!(Reads::OneRow.charge(1), 1);
		assert_eq!(Reads::OneRow.charge(step), 1);
		assert_eq!(Reads::OneRow.charge(step + 1), 2);
	}

	/// What a group is charged by is the same for all of it, so two statements that are alike but
	/// for it are two groups, and two statements.
	#[tokio::test]
	async fn statements_that_are_charged_differently_are_not_one_group() {
		let Some(pool) = crate::db::pool::database_pool(1).await else { return };
		let loader = loader(&pool);
		let page = statement("SELECT 1 AS one WHERE __parent.v1 IS NOT NULL", &[Some("1")]);
		let row = ParentStatement { reads: Reads::OneRow, ..page.clone() };
		assert_ne!(page, row);
		let found = loader.load(&[page.clone(), row.clone()]).await.unwrap();
		assert_eq!((found.len(), loader.client.round_trips()), (2, 2));
		assert_eq!(found[&page].as_ref().unwrap().len(), 1);
		assert_eq!(found[&row].as_ref().unwrap().len(), 1);
		// Alike, they are one.
		let other = ParentStatement { values: vec![Some("2".to_string())], ..page.clone() };
		loader.load(&[page, other]).await.unwrap();
		assert_eq!(loader.client.round_trips(), 3);
	}

	/// A statement that reads one row for each of its parents is charged one statement for each
	/// thousand of them, as the relations were in 2.0.0, and not one for each: a page of a hundred
	/// owners with a hundred tags each (ten thousand edges) answers the weights of its edges, where
	/// charging every edge refused them and nulled the page. A connection's rows stay charged for
	/// each parent.
	#[tokio::test]
	async fn relations_to_one_row_cost_one_statement_for_each_thousand_parents() {
		use crate::{db::MAX_STATEMENTS, schema::testing::query_bounded};
		let ddl = "CREATE TABLE {s}.owners (id int PRIMARY KEY); \
			CREATE TABLE {s}.tags (id int PRIMARY KEY); \
			CREATE TABLE {s}.owner_tags (owner_id int NOT NULL REFERENCES {s}.owners (id), \
			  tag_id int NOT NULL REFERENCES {s}.tags (id), weight int NOT NULL, \
			  PRIMARY KEY (owner_id, tag_id)); \
			CREATE TABLE {s}.profiles (id int PRIMARY KEY, owner_id int NOT NULL UNIQUE REFERENCES {s}.owners (id)); \
			CREATE TABLE {s}.pets (id int PRIMARY KEY, owner_id int NOT NULL REFERENCES {s}.owners (id)); \
			INSERT INTO {s}.owners SELECT g FROM generate_series(1, 100) g; \
			INSERT INTO {s}.tags SELECT g FROM generate_series(1, 100) g; \
			INSERT INTO {s}.owner_tags SELECT o, t, o * t FROM generate_series(1, 100) o, generate_series(1, 100) t; \
			INSERT INTO {s}.profiles SELECT g, g FROM generate_series(1, 100) g; \
			INSERT INTO {s}.pets SELECT g, g FROM generate_series(1, 100) g;";
		let Some(scratch) = Scratch::create("onerow", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;

		// The owners (1), their tags (100 parents), and the weights of 10,000 edges (10).
		let query = "{ owners(orderBy: ID_ASC, first: 100) { nodes { id \
			tagsByOwnerTagOwnerIdAndTagId(first: 100) { edges { weight node { id } } } } } }";
		let (answer, sent, charged) =
			query_bounded(&scratch.pool, &schema, query, MAX_STATEMENTS).await;
		assert!(answer["errors"].is_null(), "{answer}");
		assert_eq!((sent, charged), (3, 1 + 100 + 10));
		let owners = answer["data"]["owners"]["nodes"].as_array().unwrap();
		let edges: usize = owners
			.iter()
			.map(|owner| owner["tagsByOwnerTagOwnerIdAndTagId"]["edges"].as_array().unwrap().len())
			.sum();
		assert_eq!(edges, 10_000);
		let weight = &owners[6]["tagsByOwnerTagOwnerIdAndTagId"]["edges"][4];
		assert_eq!((&weight["node"]["id"], &weight["weight"]), (&json!(5), &json!(35)));

		// The same for a forward relation and a one-to-one relation of a page of a hundred: the
		// page, and one statement for the relation.
		for query in [
			"{ pets(orderBy: ID_ASC, first: 100) { nodes { id owner { id } } } }",
			"{ owners(orderBy: ID_ASC, first: 100) { nodes { id profile { id } } } }",
		] {
			let (answer, sent, charged) = query_bounded(&scratch.pool, &schema, query, 2).await;
			assert!(answer["errors"].is_null(), "{query}: {answer}");
			assert_eq!((sent, charged), (2, 2), "{query}");
		}
		scratch.remove().await;
	}

	/// The text of the statement does not depend on the number of parents, so a batch of any size
	/// finds its statement prepared on the connection.
	#[tokio::test]
	async fn a_batch_is_one_prepared_statement_whatever_its_size() {
		let Some(pool) = crate::db::pool::database_pool(1).await else { return };
		let ids: Vec<String> = {
			let connection = pool.get().await.unwrap();
			let rows = connection
				.query("SELECT id FROM omniplex.i_order_v3s ORDER BY id LIMIT 30", &[])
				.await
				.unwrap();
			rows.iter().map(|row| row.get(0)).collect()
		};
		if ids.len() < 30 {
			assert!(std::env::var("CI").is_err(), "the omniplex schema is missing and CI is set");
			eprintln!("SKIP: no omniplex rows");
			return;
		}
		let loader = loader(&pool);
		let sql = format!(
			"SELECT t.id FROM omniplex.i_order_v3s AS t WHERE t.id = {}",
			parent_value(1, "text")
		);
		for size in [1, 2, 7, 30] {
			let keys: Vec<ParentStatement> =
				ids[..size].iter().map(|id| statement(&sql, &[Some(id)])).collect();
			let found = loader.load(&keys).await.unwrap();
			assert_eq!(found.len(), size);
			assert!(found.values().all(|rows| rows.as_ref().unwrap().len() == 1));
		}
		// The loader held the only connection of the pool; now it is idle, and is the one asked.
		drop(loader);
		let session = pool.get().await.unwrap();
		let prepared: i64 = session
			.query_one(
				"SELECT count(*) FROM pg_prepared_statements WHERE statement LIKE '%unnest($1::text[])%' AND statement NOT LIKE '%pg_prepared%'",
				&[],
			)
			.await
			.unwrap()
			.get(0);
		assert_eq!(prepared, 1);
	}
}
