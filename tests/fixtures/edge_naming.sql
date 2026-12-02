-- edge_naming.sql — extra tables of schema `edge` for the naming tests: keys, lookups and node ids.
-- Loaded after edge.sql (idempotent). Everything is non-historical (no `_id`, no `_block_range`):
--   * a primary key that is not `id`: composite, camelCase, bigint, none at all
--   * unique constraints, and a unique index that is not a constraint (a one-to-one relation)
--   * relations whose names follow the simplify inflector: `author_id`, no suffix, a smart tag
--   * views: plain, with `@primaryKey`, materialized
--   * column tags: `@omit`, `@deprecated`, `@notNull`; a table tagged `@omit`
--   * a full-text search function

DROP MATERIALIZED VIEW IF EXISTS edge.naming_creator_stats;
DROP VIEW IF EXISTS edge.naming_keyed_view;
DROP VIEW IF EXISTS edge.naming_plain_view;
DROP FUNCTION IF EXISTS edge.search_naming_books(text);
DROP TABLE IF EXISTS edge.naming_books, edge.naming_hidden, edge.naming_declared,
  edge.naming_codes, edge.naming_big_ids, edge.naming_logs, edge."naming_chainStates",
  edge.naming_positions, edge.naming_badges, edge.naming_profiles, edge.naming_pieces,
  edge.naming_creators CASCADE;

CREATE TABLE edge.naming_creators (
  id text PRIMARY KEY,
  name text NOT NULL,
  secret text,
  legacy text,
  nick text
);
COMMENT ON COLUMN edge.naming_creators.secret IS E'@omit';
COMMENT ON COLUMN edge.naming_creators.legacy IS E'@deprecated use name instead';
COMMENT ON COLUMN edge.naming_creators.nick IS E'@notNull';
INSERT INTO edge.naming_creators VALUES
  ('c-1', 'Ada', 's1', 'old ada', 'ada'),
  ('c-2', 'Bob', 's2', NULL, NULL),
  ('c-3', 'Cy', NULL, NULL, NULL);

-- `author_id` / `editor_id` have an opposite name (`authored…`, `edited…`); `creator` has no suffix.
CREATE TABLE edge.naming_pieces (
  id text PRIMARY KEY,
  author_id text NOT NULL REFERENCES edge.naming_creators (id),
  editor_id text REFERENCES edge.naming_creators (id),
  creator text REFERENCES edge.naming_creators (id)
);
CREATE INDEX ON edge.naming_pieces (author_id);
CREATE INDEX ON edge.naming_pieces (editor_id);
CREATE INDEX ON edge.naming_pieces (creator);
INSERT INTO edge.naming_pieces VALUES
  ('p-1', 'c-1', 'c-2', 'c-3'), ('p-2', 'c-1', NULL, NULL), ('p-3', 'c-2', 'c-1', 'c-1');

-- One-to-one by a unique index that is not a constraint, which is how SubQuery makes one.
CREATE TABLE edge.naming_profiles (
  id text PRIMARY KEY,
  creator_id text REFERENCES edge.naming_creators (id),
  bio text
);
CREATE UNIQUE INDEX naming_profiles_creator_uindex ON edge.naming_profiles (creator_id);
INSERT INTO edge.naming_profiles VALUES ('pr-1', 'c-1', 'writes'), ('pr-2', 'c-2', 'reads');

-- One-to-one by a unique constraint, with a tag on the foreign key.
CREATE TABLE edge.naming_badges (
  id text PRIMARY KEY,
  creator_id text CONSTRAINT naming_badges_creator_id_fkey REFERENCES edge.naming_creators (id)
    CONSTRAINT naming_badges_creator_id_key UNIQUE
);
COMMENT ON CONSTRAINT naming_badges_creator_id_fkey ON edge.naming_badges
  IS E'@foreignSingleFieldName badge\n@foreignFieldName badges';
INSERT INTO edge.naming_badges VALUES ('b-1', 'c-1');

-- A relation declared in the table comment, as SubQuery does it, on a table with a real primary key.
CREATE TABLE edge.naming_declared (id text PRIMARY KEY, creator_id text);
COMMENT ON TABLE edge.naming_declared IS
  E'@foreignKey (creator_id) REFERENCES naming_creators (id)|@foreignFieldName declaredBy';
INSERT INTO edge.naming_declared VALUES ('d-1', 'c-1'), ('d-2', 'c-1');

-- Composite primary key.
CREATE TABLE edge.naming_positions (
  chain_id text NOT NULL,
  owner_name text NOT NULL,
  amount numeric NOT NULL,
  PRIMARY KEY (chain_id, owner_name)
);
INSERT INTO edge.naming_positions VALUES ('1', 'alice', 10), ('1', 'bob', 20), ('2', 'alice', 30);

-- A camelCase primary key, like SubQuery's `_global`.
CREATE TABLE edge."naming_chainStates" ("chainId" text PRIMARY KEY, height int NOT NULL);
INSERT INTO edge."naming_chainStates" VALUES ('1', 100), ('2', 200);

-- No key at all: no `nodeId`, no lookup, not a `Node`.
CREATE TABLE edge.naming_logs (at timestamptz NOT NULL, message text NOT NULL);
INSERT INTO edge.naming_logs VALUES ('2024-01-01T00:00:00Z', 'one'), ('2024-01-02T00:00:00Z', 'two');

-- A bigint key: in a `nodeId` it is a number up to 2^53 - 1 and a string beyond.
CREATE TABLE edge.naming_big_ids (id bigint PRIMARY KEY, label text NOT NULL);
INSERT INTO edge.naming_big_ids VALUES
  (1, 'one'), (9007199254740991, 'max safe'), (9007199254740993, 'beyond'), (-5, 'negative');

-- Unique constraints besides the primary key: two columns, and one column.
CREATE TABLE edge.naming_codes (
  id text PRIMARY KEY,
  a text NOT NULL,
  b text NOT NULL,
  UNIQUE (a, b),
  UNIQUE (b)
);
INSERT INTO edge.naming_codes VALUES ('k-1', 'x', 'p'), ('k-2', 'x', 'q'), ('k-3', 'y', 'r');

CREATE TABLE edge.naming_hidden (id text PRIMARY KEY);
COMMENT ON TABLE edge.naming_hidden IS E'@omit';

-- Views.
CREATE VIEW edge.naming_plain_view AS SELECT id, name FROM edge.naming_creators;
CREATE VIEW edge.naming_keyed_view AS SELECT id, name FROM edge.naming_creators;
COMMENT ON VIEW edge.naming_keyed_view IS E'@primaryKey id';
CREATE MATERIALIZED VIEW edge.naming_creator_stats AS
  SELECT id, name, length(name) AS name_length FROM edge.naming_creators;

-- Full-text search, as SubQuery's `@fullText` creates it, on a historical table (the reference
-- service adds the `_block_range` condition to every search).
CREATE TABLE edge.naming_books (
  _id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  id text NOT NULL,
  title text NOT NULL,
  _block_range int8range NOT NULL DEFAULT int8range(0, NULL),
  _tsv tsvector GENERATED ALWAYS AS (to_tsvector('pg_catalog.english', coalesce(title, ''))) STORED
);
CREATE INDEX naming_books_fulltext_idx ON edge.naming_books USING gist (_tsv);
INSERT INTO edge.naming_books (id, title) VALUES ('bk-1', 'Naming things'), ('bk-2', 'Names and keys');
CREATE FUNCTION edge.search_naming_books(search text) RETURNS SETOF edge.naming_books AS $$
  SELECT * FROM edge.naming_books AS "table" WHERE "table"."_tsv" @@ to_tsquery(search)
$$ LANGUAGE sql STABLE;
COMMENT ON FUNCTION edge.search_naming_books(text) IS '@name search_naming_books';
