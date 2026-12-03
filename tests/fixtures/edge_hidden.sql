-- edge_hidden.sql — tables of schema `edge` for what the schema hides: tests/test_hidden.rs, and the
-- schema comparison in tests/parity_schema.rs (the reference service shares some of the leaks that
-- this service closes, see `ACCEPTED` there).
--
-- Loaded after edge.sql; idempotent. Two groups:
--   * hidden_things / hidden_parts: historical tables (`_id` and `_block_range` are hidden) with
--     columns tagged `@omit`, of every type an aggregate, `having`, `distinct` or `orderBy` can
--     read, and a child table with a hidden column of its own
--   * omit_*: what `@omit filter`, `@omit order`, `@omit many` and `@omit all` take away, on a
--     column, on a table and on a foreign key. None of them hides the data: only `@omit` (`read`)
--     does.
-- The last statement bumps `schemaMigrationCount`, whose trigger notifies the services that serve
-- this schema to read it again.

DROP TABLE IF EXISTS edge.hidden_parts, edge.hidden_things, edge.omit_kids, edge.omit_kids_many,
  edge.omit_kids_filter, edge.omit_kids_key, edge.omit_columns, edge.omit_no_order,
  edge.omit_no_all, edge.omit_no_filter, edge.omit_parents CASCADE;

CREATE TABLE edge.hidden_things (
  id text NOT NULL,
  label text,
  score int,
  secret_amount numeric,
  secret_level int,
  secret_seen timestamp,
  secret_note text,
  "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY,
  "_block_range" int8range NOT NULL
);
COMMENT ON COLUMN edge.hidden_things.secret_amount IS E'@omit';
COMMENT ON COLUMN edge.hidden_things.secret_level IS E'@omit';
COMMENT ON COLUMN edge.hidden_things.secret_seen IS E'@omit';
COMMENT ON COLUMN edge.hidden_things.secret_note IS E'@omit';
INSERT INTO edge.hidden_things (id, label, score, secret_amount, secret_level, secret_seen, secret_note, _block_range) VALUES
  ('ht-1', 'one', 10, 111.5, 7, '2024-01-02 03:04:05', 'hidden one', '[1,)'),
  ('ht-2', 'two', 20, 222.5, 8, '2024-02-03 04:05:06', 'hidden two', '[1,)'),
  ('ht-3', 'three', 30, 333.5, 9, '2024-03-04 05:06:07', 'hidden three', '[1,)');

CREATE TABLE edge.hidden_parts (
  id text NOT NULL,
  thing_id text NOT NULL,
  weight int,
  secret_weight int,
  "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY,
  "_block_range" int8range NOT NULL
);
COMMENT ON TABLE edge.hidden_parts IS E'@foreignKey (thing_id) REFERENCES hidden_things (id)|@foreignFieldName parts';
COMMENT ON COLUMN edge.hidden_parts.secret_weight IS E'@omit';
INSERT INTO edge.hidden_parts (id, thing_id, weight, secret_weight, _block_range) VALUES
  ('hp-1', 'ht-1', 1, 41, '[1,)'), ('hp-2', 'ht-1', 2, 42, '[1,)'), ('hp-3', 'ht-2', 3, 43, '[1,)');

-- What each form of `@omit` takes away. The children reference `omit_parents`.
CREATE TABLE edge.omit_parents (id text PRIMARY KEY, label text);
INSERT INTO edge.omit_parents VALUES ('op-1', 'first'), ('op-2', 'second');

CREATE TABLE edge.omit_columns (
  id text PRIMARY KEY,
  plain int,
  no_filter int,
  no_order int,
  no_either int
);
COMMENT ON COLUMN edge.omit_columns.no_filter IS E'@omit filter';
COMMENT ON COLUMN edge.omit_columns.no_order IS E'@omit order';
COMMENT ON COLUMN edge.omit_columns.no_either IS E'@omit filter,order';
INSERT INTO edge.omit_columns VALUES ('oc-1', 1, 2, 3, 4), ('oc-2', 5, 6, 7, 8);

CREATE TABLE edge.omit_kids (id text PRIMARY KEY, parent_id text REFERENCES edge.omit_parents (id), n int);
CREATE INDEX ON edge.omit_kids (parent_id);
INSERT INTO edge.omit_kids VALUES ('ok-1', 'op-1', 1), ('ok-2', 'op-1', 2);

CREATE TABLE edge.omit_kids_many (id text PRIMARY KEY, parent_id text REFERENCES edge.omit_parents (id), n int);
CREATE INDEX ON edge.omit_kids_many (parent_id);
COMMENT ON TABLE edge.omit_kids_many IS E'@omit many';
INSERT INTO edge.omit_kids_many VALUES ('om-1', 'op-1', 1);

CREATE TABLE edge.omit_kids_filter (id text PRIMARY KEY, parent_id text REFERENCES edge.omit_parents (id), n int);
CREATE INDEX ON edge.omit_kids_filter (parent_id);
COMMENT ON TABLE edge.omit_kids_filter IS E'@omit filter';
INSERT INTO edge.omit_kids_filter VALUES ('of-1', 'op-2', 1);

-- The same on the foreign key: one constraint omits `many`, the other `filter`.
CREATE TABLE edge.omit_kids_key (
  id text PRIMARY KEY,
  many_id text,
  filter_id text,
  CONSTRAINT omit_kids_key_many_fkey FOREIGN KEY (many_id) REFERENCES edge.omit_parents (id),
  CONSTRAINT omit_kids_key_filter_fkey FOREIGN KEY (filter_id) REFERENCES edge.omit_parents (id)
);
CREATE INDEX ON edge.omit_kids_key (many_id);
CREATE INDEX ON edge.omit_kids_key (filter_id);
COMMENT ON CONSTRAINT omit_kids_key_many_fkey ON edge.omit_kids_key IS E'@omit many';
COMMENT ON CONSTRAINT omit_kids_key_filter_fkey ON edge.omit_kids_key IS E'@omit filter';
INSERT INTO edge.omit_kids_key VALUES ('ok-k1', 'op-1', 'op-2');

CREATE TABLE edge.omit_no_filter (id text PRIMARY KEY, n int);
COMMENT ON TABLE edge.omit_no_filter IS E'@omit filter';
INSERT INTO edge.omit_no_filter VALUES ('nf-1', 1), ('nf-2', 2);

CREATE TABLE edge.omit_no_order (id text PRIMARY KEY, n int);
COMMENT ON TABLE edge.omit_no_order IS E'@omit order';
INSERT INTO edge.omit_no_order VALUES ('no-1', 1), ('no-2', 2);

CREATE TABLE edge.omit_no_all (id text PRIMARY KEY, n int);
COMMENT ON TABLE edge.omit_no_all IS E'@omit all';
INSERT INTO edge.omit_no_all VALUES ('na-1', 1), ('na-2', 2);

UPDATE edge._metadata
   SET value = to_jsonb(coalesce((value #>> '{}')::int, 0) + 1)
 WHERE key = 'schemaMigrationCount';
