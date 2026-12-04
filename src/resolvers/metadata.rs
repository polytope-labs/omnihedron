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

//! Metadata resolver — `_metadata` and `_metadatas` query fields.
//!
//! A port of `GetMetadataPlugin.ts`. Each SubQuery indexer keeps a `_metadata` key/value table
//! (`_metadata_0x<hash of the chain id>` in a multi-chain project); these resolvers read the keys
//! the schema exposes and keep a value only when it has the type the schema expects. Without a
//! metadata table, the `--indexer` URL is a fallback.

use std::{
	collections::{HashMap, HashSet},
	sync::{Arc, LazyLock, Mutex, PoisonError},
	time::{Duration, Instant},
};

use async_graphql::dynamic::ResolverContext;
use serde_json::{Map, Value, json};
use tokio::sync::OnceCell;
use tracing::{debug, warn};

use super::pg_to_gql_error;
use crate::{
	config::Config,
	db::{
		RequestClient,
		hash::{blake2_as_hex_64, keccak_as_hex_64},
	},
	sql::{filter::FilterContext, qualified, quote},
};

/// What `typeof` a stored value must be for the schema to expose it (`METADATA_TYPES`).
#[derive(Clone, Copy)]
enum Kind {
	Number,
	String,
	Boolean,
	/// A JSON object, array or `null`: JavaScript calls all three `object`.
	Object,
}

impl Kind {
	fn matches(self, value: &Value) -> bool {
		matches!(
			(self, value),
			(Kind::Number, Value::Number(_)) |
				(Kind::String, Value::String(_)) |
				(Kind::Boolean, Value::Bool(_)) |
				(Kind::Object, Value::Object(_) | Value::Array(_) | Value::Null)
		)
	}
}

/// The keys read from a metadata table, with the type each must have. A key of another type is
/// treated as absent.
const METADATA_TYPES: &[(&str, Kind)] = &[
	("lastProcessedHeight", Kind::Number),
	("lastProcessedBlockTimestamp", Kind::Number),
	("lastProcessedTimestamp", Kind::Number),
	("targetHeight", Kind::Number),
	("lastFinalizedVerifiedHeight", Kind::Number),
	("unfinalizedBlocks", Kind::String),
	("chain", Kind::String),
	("specName", Kind::String),
	("genesisHash", Kind::String),
	("indexerHealthy", Kind::Boolean),
	("indexerNodeVersion", Kind::String),
	("queryNodeVersion", Kind::String),
	("dynamicDatasources", Kind::Object),
	("startHeight", Kind::Number),
	("evmChainId", Kind::String),
	("deployments", Kind::String),
	("lastCreatedPoiHeight", Kind::Number),
	("latestSyncedPoiHeight", Kind::Number),
	("dbSize", Kind::String),
	("historicalStateEnabled", Kind::String),
];

/// Keys stored as a string that holds JSON, which is parsed (`META_JSON_FIELDS`).
const META_JSON_FIELDS: &[&str] = &["deployments"];

/// Number keys that are also read when stored as the same digits in a string. SubQuery stores
/// `lastProcessedTimestamp` as a number; Omniplex stores a string, because omnihedron 1.x served
/// the key only then. Either way a client gets the same value.
const NUMBERS_ALSO_AS_TEXT: &[&str] = &["lastProcessedTimestamp"];

/// The stored `value` of `key`, with the digits of a [`NUMBERS_ALSO_AS_TEXT`] key read as the
/// number they spell.
fn number_from_text(key: &str, value: &Value) -> Value {
	match value {
		Value::String(digits) if NUMBERS_ALSO_AS_TEXT.contains(&key) =>
			digits.parse::<u64>().map_or_else(|_| value.clone(), Value::from),
		value => value.clone(),
	}
}

/// `METADATA_REGEX` or `MULTI_METADATA_REGEX`: `_metadata`, or `_metadata_` and one or more
/// letters, digits and dashes.
fn is_metadata_table(name: &str) -> bool {
	name == "_metadata" ||
		name.strip_prefix("_metadata_").is_some_and(|rest| {
			!rest.is_empty() && rest.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
		})
}

/// `getMetadataTableName`: the metadata table of a chain, named after the 64-bit BLAKE2b hash of
/// its chain id (the genesis hash on Substrate chains, the chain id on EVM chains).
fn metadata_table_name(chain_id: &str) -> String {
	format!("_metadata_{}", blake2_as_hex_64(chain_id))
}

/// The metadata table of the chain `chain_id`: the one SubQuery names after it, or the one Omniplex
/// names after it when the schema holds only that. Omniplex was built against omnihedron 1.x, which
/// found a chain's table by the `chain` key inside it, and names its tables after its own hash of
/// that key. No SubQuery table has such a name, so a SubQuery database is read exactly as before.
/// When neither table exists the answer is SubQuery's name, and reading it fails as it does in
/// the TypeScript service.
async fn chain_metadata_table(
	client: &RequestClient,
	schema: &str,
	chain_id: &str,
) -> async_graphql::Result<String> {
	let subquery = metadata_table_name(chain_id);
	let omniplex = format!("_metadata_{}", keccak_as_hex_64(chain_id));
	let only_omniplex: bool = client
		.query_one(
			"SELECT to_regclass($1) IS NULL AND to_regclass($2) IS NOT NULL",
			&[&qualified(schema, &subquery), &qualified(schema, &omniplex)],
		)
		.await
		.map_err(pg_to_gql_error)?
		.get(0);
	Ok(if only_omniplex { omniplex } else { subquery })
}

/// The table `_metadata` reads without a `chainId`, found by the first call that needs it and kept
/// for the life of the schema, as the TypeScript service keeps it for the life of the process. A
/// schema that is built again, as a reload does, finds it again; "no table" is kept too, so a
/// schema without one does not ask the database on every call. One lives in each schema's data.
#[derive(Default)]
pub struct DefaultTable(OnceCell<Option<String>>);

impl DefaultTable {
	/// The table, which the first call looks up. Calls that come while it is being looked up wait
	/// for that one answer; no lock is held once it is known. A lookup that fails is not kept.
	async fn get(
		&self,
		client: &RequestClient,
		schema: &str,
	) -> async_graphql::Result<Option<String>> {
		self.0.get_or_try_init(|| find_default_table(client, schema)).await.cloned()
	}
}

/// The metadata table used when no chain is named: the first metadata table of the schema by name,
/// which is `_metadata` when there is one, else the lowest `_metadata_…`. The TypeScript service
/// takes the first one PostgreSQL lists, in no order that anything promises, so a database with
/// several (one for each chain) answered for another chain after a restore or a dump. `None` when
/// the schema has none.
///
/// Both `_metadata` and the historical argument name read through this, so they agree.
async fn find_default_table(
	client: &RequestClient,
	schema: &str,
) -> async_graphql::Result<Option<String>> {
	let rows = client
		.query(
			"SELECT table_name::text FROM information_schema.tables WHERE table_schema = $1 \
			 AND table_name::text LIKE '\\_metadata%' ORDER BY table_name::text COLLATE \"C\"",
			&[&schema],
		)
		.await
		.map_err(pg_to_gql_error)?;
	Ok(rows
		.iter()
		.map(|row| row.get::<_, String>(0))
		.find(|name| is_metadata_table(name)))
}

/// Read the keys of one metadata table, as `fetchMetadataFromTable` does. `estimates_for` adds the
/// row count estimate of the given tables: the ones the schema exposes. The reference lists every
/// table of the schema, `_metadata_*` and those tagged `@omit` included.
async fn read_metadata(
	client: &RequestClient,
	schema: &str,
	table: &str,
	estimates_for: Option<&[&str]>,
) -> async_graphql::Result<Map<String, Value>> {
	let keys: Vec<&str> = METADATA_TYPES.iter().map(|(key, _)| *key).collect();
	let sql =
		format!("SELECT key, value FROM {}.{} WHERE key = ANY ($1)", quote(schema), quote(table));
	let rows = client.query(&sql, &[&keys]).await.map_err(pg_to_gql_error)?;
	let stored: Map<String, Value> = rows
		.iter()
		.map(|row| {
			let key = row.get::<_, String>(0);
			// A value that cannot be read (a number past a double) is absent from the answer,
			// like one of the wrong type; the log says why.
			let value = row.try_get::<_, Option<Value>>(1).unwrap_or_else(|error| {
				report_unreadable(&key, &error);
				None
			});
			(key, value.unwrap_or(Value::Null))
		})
		.collect();

	let mut metadata = Map::new();
	for (key, kind) in METADATA_TYPES {
		let value = stored.get(*key).map(|value| number_from_text(key, value));
		let Some(value) = value.as_ref().filter(|value| kind.matches(value)) else { continue };
		if META_JSON_FIELDS.contains(key) {
			let parsed = value.as_str().map(serde_json::from_str::<Value>).transpose();
			metadata.insert(
				key.to_string(),
				parsed
					.map_err(|e| async_graphql::Error::new(e.to_string()))?
					.unwrap_or(Value::Null),
			);
		} else {
			metadata.insert(key.to_string(), value.clone());
		}
	}
	metadata.insert("queryNodeVersion".to_string(), json!(env!("CARGO_PKG_VERSION")));

	if let Some(tables) = estimates_for {
		let estimates = client
			.query(
				"select relname as table , reltuples::bigint as estimate from pg_class \
				 where relnamespace in (select oid from pg_namespace where nspname = $1) \
				 and relname in (select table_name from information_schema.tables where \
				 table_schema = $1)",
				&[&schema],
			)
			.await
			.map_err(|e| {
				async_graphql::Error::new(format!(
					"Unable to estimate table row count: {}",
					super::pg_error_detail(&e)
				))
			})?;
		// `reltuples::bigint` reaches JavaScript as text, which the `Int` field then converts. The
		// rows are kept in the order PostgreSQL returns them, which the reference's are too: a
		// condition on the table names in the statement would change its plan, and that order.
		let estimates = estimates.iter().filter(|row| tables.contains(&row.get::<_, &str>(0))).map(
			|row| json!({ "table": row.get::<_, String>(0), "estimate": row.get::<_, i64>(1).to_string() }),
		);
		metadata.insert("rowCountEstimate".to_string(), Value::Array(estimates.collect()));
	}
	Ok(metadata)
}

/// Why a stored value could not be read: the decoder's reason, when it has one.
fn unreadable_reason(error: &tokio_postgres::Error) -> String {
	std::error::Error::source(error).map_or_else(|| error.to_string(), ToString::to_string)
}

/// Say that the value stored under `key` cannot be read, the first time: the answer leaves it out,
/// which a client reads as "not there", and every request that asks for it would say so again.
fn report_unreadable(key: &str, error: &tokio_postgres::Error) {
	static REPORTED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);
	let first = REPORTED.lock().unwrap_or_else(PoisonError::into_inner).insert(key.to_string());
	if first {
		// What the database holds is not written as it is: it may have a line break in it.
		warn!(
			key = ?key,
			reason = ?unreadable_reason(error),
			"A metadata value cannot be read — it is left out of the answer (said once for each key)"
		);
	}
}

/// How long what the `--indexer` URL reported is kept. The TypeScript service polls it every ten
/// seconds and answers from what it has.
const INDEXER_TTL: Duration = Duration::from_secs(10);

/// What the indexer reported, for each URL, and when. Every `_metadata` of a request, and of the
/// requests that come within [`INDEXER_TTL`], reads the answer of one pair of calls to it.
static INDEXER: LazyLock<Mutex<HashMap<String, (Instant, Arc<OnceCell<Map<String, Value>>>)>>> =
	LazyLock::new(Mutex::default);

/// One client for every call to the indexer: it keeps its connections.
static INDEXER_CLIENT: LazyLock<Option<reqwest::Client>> =
	LazyLock::new(|| reqwest::Client::builder().timeout(Duration::from_secs(5)).build().ok());

/// What `_metadata` returns when the schema has no metadata table: what the `--indexer` URL
/// reports, or nothing without one.
async fn indexer_metadata(cfg: &Config) -> Option<Map<String, Value>> {
	let indexer_url = cfg.indexer.as_deref()?;
	// The lock is held to take or make the entry, and never while the indexer is asked: callers
	// that come while it is asked wait on the entry, which is one answer.
	let entry = {
		let mut answers = INDEXER.lock().unwrap_or_else(PoisonError::into_inner);
		let entry = answers
			.entry(indexer_url.to_string())
			.or_insert_with(|| (Instant::now(), Arc::new(OnceCell::new())));
		if entry.0.elapsed() > INDEXER_TTL {
			*entry = (Instant::now(), Arc::new(OnceCell::new()));
		}
		entry.1.clone()
	};
	let meta = entry
		.get_or_init(|| async {
			let mut meta = Map::new();
			meta.insert("queryNodeVersion".to_string(), json!(env!("CARGO_PKG_VERSION")));
			merge_indexer_metadata(&mut meta, indexer_url).await;
			meta
		})
		.await;
	Some(meta.clone())
}

/// The tables the schema exposes, by name.
fn exposed_tables<'a>(ctx: &ResolverContext<'a>) -> async_graphql::Result<Vec<&'a str>> {
	Ok(ctx.data::<Arc<FilterContext>>()?.infos.keys().map(String::as_str).collect())
}

pub async fn resolve_metadata(
	ctx: &ResolverContext<'_>,
	cfg: &Config,
) -> async_graphql::Result<Option<Value>> {
	let schema = &cfg.name;
	let client = ctx
		.data::<Arc<RequestClient>>()
		.map_err(|_| async_graphql::Error::new("Missing RequestClient in context"))?;

	// An empty `chainId` is no `chainId`.
	let chain_id = ctx
		.args
		.get("chainId")
		.and_then(|v| v.string().ok())
		.filter(|chain_id| !chain_id.is_empty());

	// Without any metadata table there is nothing to read, whatever the chain.
	let Some(default_table) = ctx.data::<Arc<DefaultTable>>()?.get(client, schema).await? else {
		return Ok(indexer_metadata(cfg).await.map(Value::Object));
	};
	let table = match chain_id {
		Some(chain_id) => chain_metadata_table(client, schema, chain_id).await?,
		None => default_table,
	};
	debug!(table = %table, "Fetching metadata from table");

	let exposed = exposed_tables(ctx)?;
	let estimates_for = ctx.look_ahead().field("rowCountEstimate").exists().then_some(&exposed[..]);
	Ok(Some(Value::Object(read_metadata(client, schema, &table, estimates_for).await?)))
}

pub async fn resolve_metadatas(
	ctx: &ResolverContext<'_>,
	cfg: &Config,
) -> async_graphql::Result<Option<Value>> {
	let schema = &cfg.name;
	let client = ctx
		.data::<Arc<RequestClient>>()
		.map_err(|_| async_graphql::Error::new("Missing RequestClient in context"))?;

	// PostGraphile lists the tables in the order of its introspection: by class OID.
	let rows = client
		.query(
			"SELECT c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
			 WHERE n.nspname = $1 AND c.relpersistence = 'p' AND c.relkind IN ('r', 'v', 'm', 'c', \
			 'f') AND c.relname LIKE '\\_metadata%' ORDER BY c.oid",
			&[&schema.as_str()],
		)
		.await
		.map_err(pg_to_gql_error)?;
	let tables: Vec<String> = rows
		.iter()
		.map(|row| row.get::<_, String>(0))
		.filter(|name| is_metadata_table(name))
		.collect();

	let exposed = exposed_tables(ctx)?;
	let estimates_for = ctx
		.look_ahead()
		.field("nodes")
		.field("rowCountEstimate")
		.exists()
		.then_some(&exposed[..]);
	let mut nodes = Vec::with_capacity(tables.len());
	for table in &tables {
		nodes.push(Value::Object(read_metadata(client, schema, table, estimates_for).await?));
	}

	Ok(Some(json!({ "totalCount": tables.len(), "nodes": nodes })))
}

/// Fetch metadata from the indexer HTTP API into `meta`.
/// Matches TS `GetMetadataPlugin.ts` behaviour: GET `{indexer_url}/meta` and `/health`.
/// Both requests run concurrently.
async fn merge_indexer_metadata(meta: &mut Map<String, Value>, indexer_url: &str) {
	let Some(client) = INDEXER_CLIENT.as_ref() else { return };

	let base = indexer_url.trim_end_matches('/');
	let meta_url = format!("{base}/meta");
	let health_url = format!("{base}/health");

	let (meta_resp, health_resp) =
		tokio::join!(client.get(&meta_url).send(), client.get(&health_url).send(),);

	// What `/meta` reports replaces what is there, as `Object.assign` does.
	if let Ok(resp) = meta_resp {
		if let Ok(Value::Object(body)) = resp.json::<Value>().await {
			meta.extend(body);
		}
	}

	// `/health` decides `indexerHealthy`.
	let healthy = health_resp.is_ok_and(|resp| resp.status().is_success());
	meta.insert("indexerHealthy".to_string(), json!(healthy));
}

/// Name of the argument that historical tables take: `"timestamp"` when the project
/// keeps history by timestamp (`historicalStateEnabled = "timestamp"` in the metadata
/// table), otherwise `"blockHeight"`.
///
/// `PgBlockHeightPlugin.ts` reads it from the same default metadata table `_metadata` uses
/// without a `chainId`, so a multi-chain project (`_metadata_0x…`) is found too. A schema without
/// a metadata table, or without the key, has `"blockHeight"`. A database that cannot be read is
/// an error: the schema of a timestamp project built without its `timestamp` argument would be
/// wrong until the next reload, and nothing would say so. This is the single definition; startup
/// and hot reload both call it, and a reload looks the default table up again.
pub async fn historical_arg_name(
	pool: &deadpool_postgres::Pool,
	schema: &str,
) -> anyhow::Result<String> {
	let client = RequestClient::new(pool);
	let Some(table) = find_default_table(&client, schema)
		.await
		.map_err(|e| anyhow::anyhow!("The metadata table cannot be found: {}", e.message))?
	else {
		return Ok("blockHeight".to_string());
	};
	// Only this key is read: `read_metadata` parses the others, and one that does not parse is
	// nothing to refuse a schema over.
	let rows = client
		.query(
			&format!(
				"SELECT value FROM {}.{} WHERE key = 'historicalStateEnabled'",
				quote(schema),
				quote(&table)
			),
			&[],
		)
		.await
		.map_err(|e| {
			anyhow::anyhow!("The history mode cannot be read: {}", super::pg_error_detail(&e))
		})?;
	// A value that cannot be read is not "no value": the schema would have the wrong argument.
	let mode = rows
		.first()
		.map(|row| row.try_get::<_, Option<Value>>(0))
		.transpose()
		.map_err(|e| anyhow::anyhow!("The history mode cannot be read: {}", unreadable_reason(&e)))?
		.flatten();
	let timestamp = mode.as_ref().and_then(Value::as_str) == Some("timestamp");
	Ok(if timestamp { "timestamp" } else { "blockHeight" }.to_string())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn table_names_come_from_the_chain_id_hash() {
		// Table names `@subql/query` asks PostgreSQL for.
		assert_eq!(metadata_table_name("does-not-exist"), "_metadata_0xa46e3f10f30a6d5b");
		assert_eq!(metadata_table_name("KILT Peregrine"), "_metadata_0xab2bbd2619bbbc48");
		// A Substrate genesis hash is hashed as the bytes it spells, not as text.
		assert_eq!(
			metadata_table_name(
				"0xada44fd8d2ecab8b08f256af07ad3e777f17fb434f8f8e678b312f576212ba9a"
			),
			"_metadata_0x7cbd61a3ca48fd4c"
		);
	}

	#[test]
	fn metadata_table_names_match_the_typescript_patterns() {
		assert!(is_metadata_table("_metadata"));
		assert!(is_metadata_table("_metadata_0xabc"));
		assert!(is_metadata_table("_metadata_a-B-1"));
		assert!(!is_metadata_table("_metadata_"));
		assert!(!is_metadata_table("_metadata_a_b"));
		assert!(!is_metadata_table("_metadatas"));
		assert!(!is_metadata_table("_multi_metadata_x"));
		assert!(!is_metadata_table("metadata"));
	}

	#[test]
	fn a_timestamp_stored_as_text_is_the_number_it_spells() {
		let read = |key, value| number_from_text(key, &value);
		assert_eq!(read("lastProcessedTimestamp", json!("1796298912795")), json!(1796298912795u64));
		assert_eq!(
			read("lastProcessedTimestamp", json!(1796298912795u64)),
			json!(1796298912795u64)
		);
		// Text that is not a whole number stays text, and is then absent like any wrong type.
		assert_eq!(read("lastProcessedTimestamp", json!("soon")), json!("soon"));
		assert_eq!(read("lastProcessedTimestamp", json!("-5")), json!("-5"));
		// Only that key: SubQuery never stores the others as text.
		assert_eq!(read("lastProcessedHeight", json!("12")), json!("12"));
		assert_eq!(read("chain", json!("137")), json!("137"));
	}

	#[test]
	fn a_stored_value_of_the_wrong_type_is_absent() {
		assert!(Kind::Number.matches(&json!(5)));
		assert!(!Kind::Number.matches(&json!("5")));
		assert!(Kind::String.matches(&json!("x")));
		assert!(!Kind::Boolean.matches(&json!("true")));
		// JavaScript's `typeof` calls objects, arrays and null alike `object`.
		assert!(Kind::Object.matches(&json!([])));
		assert!(Kind::Object.matches(&json!({})));
		assert!(Kind::Object.matches(&Value::Null));
		assert!(!Kind::Object.matches(&json!("[]")));
	}

	/// Whatever type the key column of a metadata table has, reading it is an answer or an error,
	/// never a panic. The statement types its parameter by the column (`key = ANY ($1)`), so a key
	/// that is not text is refused before a row is read; one that is text-like is read; a row with
	/// a NULL key is not selected.
	#[tokio::test]
	async fn a_metadata_key_of_any_type_is_an_answer_or_an_error() {
		use crate::schema::testing::Scratch;
		let cases = [
			("integer", "(1, '\"x\"')", false),
			("uuid", "('00000000-0000-0000-0000-000000000001', '\"x\"')", false),
			("text[]", "('{chain}', '\"1\"')", false),
			("json", "('\"chain\"', '\"1\"')", false),
			("text", "(NULL, '\"x\"'), ('chain', '\"1\"')", true),
			("char(5)", "('chain', '\"1\"')", true),
			("name", "('chain', '\"1\"')", true),
		];
		for (ty, rows, readable) in cases {
			let ddl = format!(
				"CREATE TABLE {{s}}._metadata (key {ty}, value jsonb); \
				 INSERT INTO {{s}}._metadata VALUES {rows}; \
				 CREATE TABLE {{s}}.shown (id text PRIMARY KEY);"
			);
			let Some(scratch) = Scratch::create("metakey", &ddl, 2).await else { return };
			let schema = scratch.schema(&[]).await;
			let answer = scratch.query(&schema, "{ _metadata { chain } }").await;
			scratch.remove().await;
			if readable {
				assert_eq!(answer["data"]["_metadata"], json!({ "chain": "1" }), "{ty}: {answer}");
			} else {
				assert!(answer["data"]["_metadata"].is_null(), "{ty}: {answer}");
				assert!(answer["errors"][0]["message"].is_string(), "{ty}: {answer}");
			}
		}
	}

	/// A stored value that cannot be read (a number past a double) is left out of the answer with a
	/// word in the log, once for the key, and not silently; the history mode that cannot be read
	/// is an error, not `blockHeight`.
	#[tokio::test]
	async fn a_metadata_value_that_cannot_be_read_is_said() {
		use crate::schema::testing::{Logs, Scratch};
		let ddl = "CREATE TABLE {s}._metadata (key varchar(255) PRIMARY KEY, value jsonb); \
			INSERT INTO {s}._metadata VALUES ('chain', '\"1\"'), ('lastProcessedHeight', '1e400'), \
			('historicalStateEnabled', '1e400'); \
			CREATE TABLE {s}.shown (id text PRIMARY KEY);";
		let logs = Logs::capture();
		let Some(scratch) = Scratch::create("metaunread", ddl, 2).await else { return };
		let history = historical_arg_name(&scratch.pool, &scratch.name).await;
		let schema = scratch.schema(&[]).await;
		let mut answers = Vec::new();
		for _ in 0..2 {
			answers
				.push(scratch.query(&schema, "{ _metadata { chain lastProcessedHeight } }").await);
		}
		scratch.remove().await;
		let error = history.expect_err("the history mode cannot be read");
		assert!(error.to_string().contains("The history mode cannot be read"), "{error}");
		for answer in answers {
			assert_eq!(
				answer["data"]["_metadata"],
				json!({ "chain": "1", "lastProcessedHeight": null }),
				"{answer}"
			);
		}
		let log = logs.text();
		// One word for each key that cannot be read, however many requests read it.
		assert_eq!(log.matches("key=\"lastProcessedHeight\"").count(), 1, "{log}");
		assert_eq!(log.matches("A metadata value cannot be read").count(), 2, "{log}");
	}

	/// `rowCountEstimate` lists the tables the schema exposes. The reference lists every table of
	/// the schema: the metadata tables, those tagged `@omit`, and the ones that are not entities.
	#[tokio::test]
	async fn the_row_count_estimate_lists_the_exposed_tables_only() {
		use crate::schema::testing::Scratch;
		let ddl = "CREATE TABLE {s}._metadata (key varchar(255) PRIMARY KEY, value jsonb); \
			CREATE TABLE {s}.shown (id text PRIMARY KEY); \
			CREATE TABLE {s}.also_shown (id text PRIMARY KEY); \
			CREATE TABLE {s}.secret (id text PRIMARY KEY); \
			COMMENT ON TABLE {s}.secret IS '@omit'; \
			CREATE TABLE {s}.lookup (id text PRIMARY KEY); \
			COMMENT ON TABLE {s}.lookup IS '@enum';";
		let Some(scratch) = Scratch::create("estimates", ddl, 2).await else { return };
		let schema = scratch.schema(&[]).await;
		let answer = scratch
			.query(
				&schema,
				"{ _metadata { rowCountEstimate { table } } _metadatas { nodes { rowCountEstimate { table } } } }",
			)
			.await;
		scratch.remove().await;
		let tables = |value: &Value| -> Vec<String> {
			let mut tables: Vec<String> = value
				.as_array()
				.unwrap_or_else(|| panic!("{answer}"))
				.iter()
				.map(|e| e["table"].as_str().unwrap().to_string())
				.collect();
			tables.sort_unstable();
			tables
		};
		assert_eq!(
			tables(&answer["data"]["_metadata"]["rowCountEstimate"]),
			["also_shown", "shown"]
		);
		let nodes = &answer["data"]["_metadatas"]["nodes"][0]["rowCountEstimate"];
		assert_eq!(tables(nodes), ["also_shown", "shown"]);
	}

	/// The metadata table of a schema with several (one for each chain) that `_metadata` reads
	/// without a `chainId` is the first by name, and not the first the catalog lists, which is the
	/// one created first here. A plain `_metadata` is before them all. It is looked up once for
	/// each schema, "no table" included, and a schema that is built again looks again.
	#[tokio::test]
	async fn the_default_table_is_the_first_by_name_and_is_found_once_for_each_schema() {
		use crate::schema::testing::Scratch;
		let table = |name: &str, chain: &str| {
			format!(
				"CREATE TABLE {{s}}.{name} (key varchar(255) PRIMARY KEY, value jsonb); \
				 INSERT INTO {{s}}.{name} VALUES ('chain', '\"{chain}\"');"
			)
		};
		let ddl = format!(
			"CREATE TABLE {{s}}.t (id text PRIMARY KEY); {} {}",
			table("_metadata_0xbb", "B"),
			table("_metadata_0xcc", "C")
		);
		let Some(scratch) = Scratch::create("metadefault", &ddl, 2).await else { return };
		async fn chain(
			scratch: &Scratch,
			schema: &(async_graphql::dynamic::Schema, Arc<Config>),
		) -> Value {
			let answer = scratch.query(schema, "{ _metadata { chain } }").await;
			assert!(answer["errors"].is_null(), "{answer}");
			answer["data"]["_metadata"]["chain"].clone()
		}
		// Created after `bb` and `cc`, so the catalog lists it last.
		scratch.execute(&table("_metadata_0xaa", "A")).await;
		let schema = scratch.schema(&[]).await;
		assert_eq!(chain(&scratch, &schema).await, json!("A"));
		// Found once: a table that comes before it, created now, is not read by this schema.
		scratch.execute(&table("_metadata", "plain")).await;
		assert_eq!(chain(&scratch, &schema).await, json!("A"));
		// A schema that is built again looks again, and `_metadata` is before every other.
		let rebuilt = scratch.schema(&[]).await;
		assert_eq!(chain(&scratch, &rebuilt).await, json!("plain"));
		scratch.remove().await;

		// No table is kept too: the schema asks the database once, whatever the number of calls.
		let Some(scratch) =
			Scratch::create("metanone", "CREATE TABLE {s}.t (id text PRIMARY KEY);", 2).await
		else {
			return;
		};
		let schema = scratch.schema(&[]).await;
		assert_eq!(chain(&scratch, &schema).await, Value::Null);
		scratch.execute(&table("_metadata", "late")).await;
		assert_eq!(chain(&scratch, &schema).await, Value::Null);
		scratch.remove().await;
	}

	/// With no metadata table and an `--indexer`, every `_metadata` of a request is one pair of
	/// calls to the indexer, shared, and the next requests read what it said for a while. It was
	/// two calls for each alias, each from a client of its own.
	#[tokio::test]
	async fn the_indexer_is_asked_once_for_all_the_metadata_of_a_request() {
		use std::sync::atomic::{AtomicUsize, Ordering};

		use axum::{Router, routing::get};

		use crate::schema::testing::Scratch;
		let (metas, healths) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
		let app = Router::new()
			.route(
				"/meta",
				get({
					let metas = metas.clone();
					move || async move {
						metas.fetch_add(1, Ordering::SeqCst);
						axum::Json(json!({ "chain": "served by the indexer" }))
					}
				}),
			)
			.route(
				"/health",
				get({
					let healths = healths.clone();
					move || async move {
						healths.fetch_add(1, Ordering::SeqCst);
						"ok"
					}
				}),
			);
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let url = format!("http://{}", listener.local_addr().unwrap());
		let server = tokio::spawn(async move { axum::serve(listener, app).await });

		let Some(scratch) =
			Scratch::create("metaindexer", "CREATE TABLE {s}.t (id text PRIMARY KEY);", 2).await
		else {
			return;
		};
		let schema = scratch.schema(&["--indexer", &url]).await;
		let aliases: String = (0..20)
			.map(|i| format!("a{i}: _metadata {{ chain indexerHealthy }} "))
			.collect();
		let query = format!("{{ {aliases} }}");
		for _ in 0..2 {
			let answer = scratch.query(&schema, &query).await;
			for i in 0..20 {
				assert_eq!(
					answer["data"][format!("a{i}")],
					json!({ "chain": "served by the indexer", "indexerHealthy": true }),
					"{answer}"
				);
			}
		}
		assert_eq!((metas.load(Ordering::SeqCst), healths.load(Ordering::SeqCst)), (1, 1));
		server.abort();
		scratch.remove().await;
	}
}
