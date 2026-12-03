-- edge_connection.sql — rows and tables of schema `edge` for tests/parity_connection.rs.
--
-- Loaded after edge.sql; idempotent. All tables are historical like the rest of `edge`.
--   * conn_parents / conn_kids: ordering a parent by its children must count the versions of a
--     child that are visible at the requested height, not every stored version
--   * conn_tags / conn_owner_tags: a many-to-many relation (owners ⇄ tags) whose junction is
--     unique on its two keys, so the junction's own column (`weight`) is a field of the edge

DROP TABLE IF EXISTS edge.conn_kids, edge.conn_parents, edge.conn_owner_tags, edge.conn_tags CASCADE;

CREATE TABLE edge.conn_parents (
  id text NOT NULL, label text,
  "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge.conn_kids (
  id text NOT NULL, parent_id text NOT NULL, n integer,
  "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
COMMENT ON TABLE edge.conn_kids IS E'@foreignKey (parent_id) REFERENCES conn_parents (id)|@foreignFieldName kids';

INSERT INTO edge.conn_parents (id, label, _block_range) VALUES
  ('cp-a', 'A', '[1,)'), ('cp-b', 'B', '[1,)'), ('cp-c', 'C', '[1,)');
-- cp-a has one kid that was rewritten twice (3 stored versions, 1 current); cp-b has two current
-- kids, cp-c none. By stored rows cp-a (3) is ahead of cp-b (2); by visible rows cp-b is.
INSERT INTO edge.conn_kids (id, parent_id, n, _block_range) VALUES
  ('ck-a1', 'cp-a', 1, '[1,3)'), ('ck-a1', 'cp-a', 2, '[3,6)'), ('ck-a1', 'cp-a', 3, '[6,)'),
  ('ck-b1', 'cp-b', 10, '[1,)'), ('ck-b2', 'cp-b', 20, '[1,)');

CREATE TABLE edge.conn_tags (
  id text NOT NULL, label text,
  "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge.conn_owner_tags (
  id text NOT NULL, owner_id text NOT NULL, tag_id text NOT NULL, weight integer,
  "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL,
  UNIQUE (owner_id, tag_id));
COMMENT ON TABLE edge.conn_owner_tags IS E'@foreignKey (owner_id) REFERENCES owners (id)|@foreignFieldName ownerTagLinks\n@foreignKey (tag_id) REFERENCES conn_tags (id)|@foreignFieldName tagOwnerLinks';

INSERT INTO edge.conn_tags (id, label, _block_range) VALUES
  ('tag-1', 'one', '[1,)'), ('tag-2', 'two', '[1,)'), ('tag-3', 'three', '[1,)'), ('tag-4', 'four', '[1,)');
INSERT INTO edge.conn_owner_tags (id, owner_id, tag_id, weight, _block_range) VALUES
  ('l-1', 'o-2', 'tag-1', 5, '[1,)'), ('l-2', 'o-2', 'tag-2', 3, '[1,)'),
  ('l-3', 'o-2', 'tag-3', NULL, '[1,)'), ('l-4', 'o-3', 'tag-1', 7, '[1,)'),
  ('l-5', 'o-3', 'tag-4', 1, '[1,)');
