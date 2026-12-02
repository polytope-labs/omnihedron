-- edge_filters.sql — columns the other fixtures have none of, for tests/parity_filters.rs.
--
-- Loaded into schema `edge` after edge.sql; idempotent. `citext` is a contrib extension, so the
-- database needs `postgresql-contrib` (the official image has it).

CREATE EXTENSION IF NOT EXISTS citext;

DROP TABLE IF EXISTS edge.filter_notes;

-- `label` and `tags` compare case-insensitively on their own: the case-sensitive operators cast
-- them to `text` first, the insensitive ones leave them alone.
CREATE TABLE edge.filter_notes (
  id text NOT NULL,
  label citext,
  tags citext[],
  note text,
  "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY,
  "_block_range" int8range NOT NULL
);

INSERT INTO edge.filter_notes (id, label, tags, note, _block_range) VALUES
  ('n-1', 'Hello', '{Alpha,beta}', 'x', '[1,)'),
  ('n-2', 'hello', '{ALPHA}', 'y', '[1,)'),
  ('n-3', 'World', NULL, NULL, '[1,)'),
  ('n-4', NULL, '{}', 'x', '[1,)'),
  ('n-5', '50%_off', '{a_b,A_B}', 'z', '[1,)'),
  ('n-6', 'HELLO', '{Beta}', 'y', '[1,)');
