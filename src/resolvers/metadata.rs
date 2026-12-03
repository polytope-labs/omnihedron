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

use std::sync::{Arc, LazyLock};

use async_graphql::dynamic::ResolverContext;
use serde_json::{Map, Value, json};
use tokio::sync::Mutex;
use tracing::debug;

use super::pg_to_gql_error;
use crate::{
	config::Config,
	db::{RequestClient, hash::blake2_as_hex_64},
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

fn quote(identifier: &str) -> String {
	format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// The metadata table of the chain `chain_id`: the one SubQuery names after it or, when the schema
/// has no such table, the one whose `chain` key is `chain_id`. Omniplex names its tables after its
/// own hash of the chain's name, so only what they hold tells them apart. When neither exists the
/// answer is SubQuery's name, and reading it fails as it does in the TypeScript service.
async fn chain_metadata_table(
	client: &RequestClient,
	schema: &str,
	chain_id: &str,
) -> async_graphql::Result<String> {
	let named = metadata_table_name(chain_id);
	let tables = metadata_tables(client, schema).await?;
	if tables.contains(&named) {
		return Ok(named);
	}
	for table in tables {
		let sql = format!(r#"SELECT value FROM "{schema}".{} WHERE key = 'chain'"#, quote(&table));
		let row = client.query_opt(&sql, &[]).await.map_err(pg_to_gql_error)?;
		let chain = row.and_then(|row| row.try_get::<_, Option<Value>>(0).ok().flatten());
		if chain.as_ref().and_then(Value::as_str) == Some(chain_id) {
			return Ok(table);
		}
	}
	Ok(named)
}

/// Every metadata table of the schema, in the order PostGraphile lists them: by class OID.
async fn metadata_tables(
	client: &RequestClient,
	schema: &str,
) -> async_graphql::Result<Vec<String>> {
	let rows = client
		.query(
			"SELECT c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
			 WHERE n.nspname = $1 AND c.relpersistence = 'p' AND c.relkind IN ('r', 'v', 'm', 'c', \
			 'f') AND c.relname LIKE '\\_metadata%' ORDER BY c.oid",
			&[&schema],
		)
		.await
		.map_err(pg_to_gql_error)?;
	Ok(rows
		.iter()
		.map(|row| row.get::<_, String>(0))
		.filter(|name| is_metadata_table(name))
		.collect())
}

/// The table `_metadata` reads without a `chainId`, kept after the first lookup as the
/// TypeScript service does.
static DEFAULT_TABLE: LazyLock<Mutex<Option<String>>> = LazyLock::new(|| Mutex::new(None));

/// The metadata table used when no chain is named: the first metadata table PostgreSQL lists
/// for the schema. The list has no `ORDER BY`, so the answer is whichever table comes first, and
/// the same query gives the same answer as PostGraphile's. `None` when the schema has none.
///
/// Both `_metadata` and the historical argument name read through this, so they agree.
pub async fn default_metadata_table(
	client: &RequestClient,
	schema: &str,
) -> async_graphql::Result<Option<String>> {
	let mut cached = DEFAULT_TABLE.lock().await;
	if let Some(table) = cached.as_ref() {
		return Ok(Some(table.clone()));
	}
	let rows = client
		.query(
			"SELECT table_name FROM information_schema.tables WHERE table_schema = $1",
			&[&schema],
		)
		.await
		.map_err(pg_to_gql_error)?;
	let table = rows
		.iter()
		.map(|row| row.get::<_, String>(0))
		.find(|name| is_metadata_table(name));
	cached.clone_from(&table);
	Ok(table)
}

/// Read the keys of one metadata table, as `fetchMetadataFromTable` does. `with_estimates` adds
/// the row count estimate of every table of the schema.
async fn read_metadata(
	client: &RequestClient,
	schema: &str,
	table: &str,
	with_estimates: bool,
) -> async_graphql::Result<Map<String, Value>> {
	let keys: Vec<&str> = METADATA_TYPES.iter().map(|(key, _)| *key).collect();
	let sql = format!(r#"SELECT key, value FROM "{schema}".{} WHERE key = ANY ($1)"#, quote(table));
	let rows = client.query(&sql, &[&keys]).await.map_err(pg_to_gql_error)?;
	let stored: Map<String, Value> = rows
		.iter()
		.map(|row| {
			let value = row.try_get::<_, Option<Value>>(1).ok().flatten();
			(row.get::<_, String>(0), value.unwrap_or(Value::Null))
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

	if with_estimates {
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
		// `reltuples::bigint` reaches JavaScript as text, which the `Int` field then converts.
		let estimates = estimates.iter().map(
			|row| json!({ "table": row.get::<_, String>(0), "estimate": row.get::<_, i64>(1).to_string() }),
		);
		metadata.insert("rowCountEstimate".to_string(), Value::Array(estimates.collect()));
	}
	Ok(metadata)
}

/// What `_metadata` returns when the schema has no metadata table: what the `--indexer` URL
/// reports, or nothing without one.
async fn indexer_metadata(cfg: &Config) -> Option<Map<String, Value>> {
	let indexer_url = cfg.indexer.as_deref()?;
	let mut meta = Map::new();
	meta.insert("queryNodeVersion".to_string(), json!(env!("CARGO_PKG_VERSION")));
	merge_indexer_metadata(&mut meta, indexer_url).await;
	Some(meta)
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
	let Some(default_table) = default_metadata_table(client, schema).await? else {
		return Ok(indexer_metadata(cfg).await.map(Value::Object));
	};
	let table = match chain_id {
		Some(chain_id) => chain_metadata_table(client, schema, chain_id).await?,
		None => default_table,
	};
	debug!(table = %table, "Fetching metadata from table");

	let with_estimates = ctx.look_ahead().field("rowCountEstimate").exists();
	Ok(Some(Value::Object(read_metadata(client, schema, &table, with_estimates).await?)))
}

pub async fn resolve_metadatas(
	ctx: &ResolverContext<'_>,
	cfg: &Config,
) -> async_graphql::Result<Option<Value>> {
	let schema = &cfg.name;
	let client = ctx
		.data::<Arc<RequestClient>>()
		.map_err(|_| async_graphql::Error::new("Missing RequestClient in context"))?;

	let tables = metadata_tables(client, schema).await?;

	let with_estimates = ctx.look_ahead().field("nodes").field("rowCountEstimate").exists();
	let mut nodes = Vec::with_capacity(tables.len());
	for table in &tables {
		nodes.push(Value::Object(read_metadata(client, schema, table, with_estimates).await?));
	}

	Ok(Some(json!({ "totalCount": tables.len(), "nodes": nodes })))
}

/// Fetch metadata from the indexer HTTP API into `meta`.
/// Matches TS `GetMetadataPlugin.ts` behaviour: GET `{indexer_url}/meta` and `/health`.
/// Both requests run concurrently.
async fn merge_indexer_metadata(meta: &mut Map<String, Value>, indexer_url: &str) {
	let client = match reqwest::Client::builder().timeout(std::time::Duration::from_secs(5)).build()
	{
		Ok(c) => c,
		Err(_) => return,
	};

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
/// without a `chainId`, so a multi-chain project (`_metadata_0x…`) is found too. Any failure
/// means `"blockHeight"`. This is the single definition; startup and hot reload both call it,
/// and a reload looks the default table up again.
pub async fn historical_arg_name(pool: &deadpool_postgres::Pool, schema: &str) -> String {
	*DEFAULT_TABLE.lock().await = None;
	let timestamp = async {
		let client = RequestClient::new(pool).await.ok()?;
		let table = default_metadata_table(&client, schema).await.ok()??;
		let metadata = read_metadata(&client, schema, &table, false).await.ok()?;
		Some(metadata.get("historicalStateEnabled").and_then(Value::as_str) == Some("timestamp"))
	};
	if timestamp.await == Some(true) { "timestamp" } else { "blockHeight" }.to_string()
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
}
