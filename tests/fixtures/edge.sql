-- edge.sql — second test schema (`edge`) in the layout SubQuery really creates:
--   * one `_metadata` table (single-chain), block-height history
--   * relations declared in table comments (`@foreignKey …`), as SubQuery does for historical tables
--   * SubQuery's own schema-change and subscription trigger functions
--   * rows the main fixture lacks: several versions of one entity, deleted entities, NULLs and ties in
--     sort columns, uint256 numerics, fractional timestamps, arrays with NULLs, reserved-word columns,
--     a parent with 230 children, and a battery of irregular table names for inflection.
-- Loaded after test_db.sql. Served by a second TS/Rust pair in the integration tests.

DROP SCHEMA IF EXISTS edge CASCADE;
CREATE SCHEMA edge;
CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE edge._metadata (
  key varchar(255) PRIMARY KEY, value jsonb,
  "createdAt" timestamptz NOT NULL DEFAULT now(), "updatedAt" timestamptz NOT NULL DEFAULT now());
INSERT INTO edge._metadata (key, value) VALUES
 ('genesisHash', '"0xabc0000000000000000000000000000000000000000000000000000000000def"'),
 ('chain', '"Edge Chain"'), ('specName', '"edge"'), ('indexerNodeVersion', '"6.4.9"'),
 ('startHeight', '1'), ('dynamicDatasources', '[{"templateName":"T","startBlock":5,"args":{"a":1}}]'),
 ('deployments', '"{\"1\":\"QmEdge\"}"'), ('indexerHealthy', 'true'),
 ('lastProcessedHeight', '1000'), ('targetHeight', '1005'), ('lastProcessedTimestamp', '1772737038422'),
 ('lastProcessedBlockTimestamp', '1772737032000'), ('lastFinalizedVerifiedHeight', '990'),
 ('unfinalizedBlocks', '"[]"'), ('historicalStateEnabled', '"height"'), ('evmChainId', '"1"'),
 ('lastCreatedPoiHeight', '900'), ('latestSyncedPoiHeight', '890'), ('dbSize', '"123456789012"'),
 ('schemaMigrationCount', '1'), ('processedBlockCount', '1000'),
 ('runnerNode', '"@subql/node"'), ('runnerQuery', '"@subql/query"');
CREATE FUNCTION edge.schema_notification() RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN PERFORM pg_notify('0xbf10d136fe0348a3', 'schema_updated'); RETURN NULL; END; $$;
CREATE TRIGGER "0xschema" AFTER UPDATE ON edge._metadata FOR EACH ROW
  WHEN (new.key = 'schemaMigrationCount') EXECUTE FUNCTION edge.schema_notification();

CREATE OR REPLACE FUNCTION "edge".send_notification()
    RETURNS trigger AS $$
DECLARE
    channel TEXT;
    table_name TEXT;
    row RECORD;
    payload JSONB;
    prev_entity BOOLEAN;
    next_entity BOOLEAN;
BEGIN
    channel:= TG_ARGV[0];
    table_name:= TG_TABLE_NAME;
    IF (TG_OP = 'DELETE') THEN
        row = OLD;
    ELSE
        row = NEW;
    END IF;
    payload = jsonb_build_object(
            'id', row.id,
            'mutation_type', TG_OP,
            '_entity', row);
    IF payload -> '_entity' ? '_block_range' then
        payload = payload #- '{"_entity","_block_range"}';
        payload = payload || jsonb_build_object('_block_height', lower(row._block_range));
        IF NOT upper_inf(row._block_range) then
          -- Check if a newer version of the entity exists to determine operation
          EXECUTE FORMAT(
            'SELECT EXISTS (SELECT 1 FROM "edge".%I WHERE id = $1 AND lower(_block_range) = upper($2))',
            TG_TABLE_NAME
          )
          INTO next_entity
          USING row.id, row._block_range;

          IF NOT next_entity THEN
            payload = payload || '{"mutation_type": "DELETE"}';
          ELSE
            RETURN NULL;
          END IF;
        ELSE
          -- Because of the oerder of operations with historical, we cannot determine if this is an update or insert
          payload = payload || '{"mutation_type": "UPDATE"}';
          -- EXECUTE FORMAT(
          --   'SELECT EXISTS (SELECT 1 FROM "edge".%I WHERE id = $1 AND upper(_block_range) = lower($2))',
          --   TG_TABLE_NAME
          -- )
          -- INTO prev_entity
          -- USING row.id, row._block_range;
          -- IF NOT prev_entity THEN
          --   payload = payload || '{"mutation_type": "INSERT"}';
          -- ELSE
          --   payload = payload || '{"mutation_type": "UPDATE"}';
          -- END IF;
        END IF;
    END IF;
    IF (octet_length(payload::text) >= 8000) THEN
        payload = payload || '{"_entity": null}';
    END IF;
    PERFORM pg_notify(
            channel::text,
            payload::text);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TYPE edge."a1b2c3d4e5" AS ENUM ('ACTIVE','INACTIVE','PENDING');
CREATE TYPE edge."0f9e8d7c6b" AS ENUM ('Small','mediumSize','LARGE','x_y');
COMMENT ON TYPE edge."0f9e8d7c6b" IS E'@enum\n@enumName ItemKind';


CREATE TABLE edge.owners (id text NOT NULL, name text, rank integer, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE INDEX ON edge.owners USING gist (id, _block_range);
INSERT INTO edge.owners (id, name, rank, _block_range) VALUES
 ('o-1', 'Old Name', 1, '[1,10)'), ('o-1', 'New Name', 1, '[10,)'),
 ('o-2', 'Bob', 2, '[1,)'), ('o-3', 'carol', NULL, '[5,)'), ('o-4', NULL, 2, '[1,)'),
 ('o-deleted', 'Ghost', 9, '[1,5)'), ('o-empty', 'No Items', 3, '[1,)');

CREATE TABLE edge.items (
  id text NOT NULL, owner_id text, name text, score integer, big bigint, amount numeric,
  ratio double precision, ratio4 real, flag boolean,
  created_at timestamp, created_tz timestamptz, day date,
  meta jsonb, meta_json json, tags text[], nums bigint[],
  status edge."a1b2c3d4e5", kind edge."0f9e8d7c6b", data bytea, uid uuid, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE INDEX ON edge.items USING gist (id, _block_range);
COMMENT ON TABLE edge.items IS E'@foreignKey (owner_id) REFERENCES owners (id)|@foreignFieldName items';

INSERT INTO edge.items (id, owner_id, name, score, big, amount, ratio, ratio4, flag, created_at, created_tz, day, meta, meta_json, tags, nums, status, kind, data, uid, _block_range) VALUES
 ('i-01','o-1','Alpha',10, 1, 1.5, 0.1, 3.14, true, '2024-01-15 10:30:00.123456','2024-01-15 10:30:00.123456+00','2024-01-15','{"a":1,"b":{"c":[1,2,3]}}','{"b": 1,  "a": 2}','{a,b}','{1,2}','ACTIVE','Small','\xdeadbeef','a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11','[1,)'),
 ('i-02','o-1','alpha',10, -1, 1.500, 0.30000000000000004, 16777217, false,'2024-01-15 10:30:00','2024-01-15 12:30:00+02','2024-02-29','[1,"two",null]','[1, "two", null]','{}','{}','INACTIVE','mediumSize','\x','00000000-0000-0000-0000-000000000000','[1,)'),
 ('i-03','o-2','ALPHA',20, 9223372036854775807, 115792089237316195423570985008687907853269984665640564039457584007913129639935, 'NaN', 'NaN', NULL,'2024-01-15 10:30:00','2023-12-31 23:59:59.999999-11','0001-01-01','"just a string"','"just a string"','{"a,b","c d","e\"f",NULL}','{9223372036854775807,-9223372036854775808,NULL}','PENDING','LARGE','\x00ff','ffffffff-ffff-ffff-ffff-ffffffffffff','[1,)'),
 ('i-04','o-2','a%b',20, -9223372036854775808, -0.000000000000000000000000000000000001, 'Infinity', 'Infinity', true,'1999-12-31 23:59:59.999','1999-12-31 23:59:59.999+00','1999-12-31','42','42',NULL,NULL,'ACTIVE','x_y',NULL,NULL,'[1,)'),
 ('i-05','o-3','a_b',NULL, 0, 0, '-Infinity', '-Infinity', false,'2030-06-01 00:00:00','2030-06-01 00:00:00+05:30','2030-06-01','null','null','{NULL}','{0}',NULL,NULL,'\x01',NULL,'[1,)'),
 ('i-06','o-3','a\b',NULL, 42, 12345678901234567890123456789.123456789, 1e21, 1e21, NULL,NULL,NULL,NULL,NULL,NULL,'{x}','{42}','ACTIVE','Small',NULL,NULL,'[1,)'),
 ('i-07',NULL,'O''Reilly',30, 42, 1e-20, 1e-7, 1e-7, true,'2024-03-10 02:30:00','2024-03-10 02:30:00-08','2024-03-10','true','true','{"O''Reilly"}','{1}','INACTIVE','LARGE',NULL,NULL,'[1,)'),
 ('i-08','o-missing','Ünïcödé 日本語 🎉',30, 7, 100, -0.0, -0.0, false,'2024-07-04 12:00:00','2024-07-04 12:00:00+00','2024-07-04','{"n":12345678901234567890,"f":1.0,"e":1e3,"u":"é"}','{"n":12345678901234567890,"f":1.0,"e":1e3}','{日本,é}','{7}','PENDING','mediumSize',NULL,NULL,'[1,)'),
 ('i-09','o-4','',0, 7, 100.00, 2.5, 2.5, true,'2024-07-04 12:00:00','2024-07-04 12:00:00+00','2024-07-04','{}','{}','{""}','{7}','ACTIVE','Small',NULL,NULL,'[1,)'),
 ('i-10','o-4',NULL,-5, NULL, NULL, NULL, NULL, NULL,'2024-07-04 12:00:00',NULL,NULL,'[]','[]',NULL,NULL,'ACTIVE','Small',NULL,NULL,'[1,)'),
 ('i-11','o-deleted','with "quotes"',5, 5, 5, 5, 5, true,'2024-07-04 12:00:01','2024-07-04 12:00:01+00','2024-07-05','{"k":"v"}','{"k":"v"}','{k}','{5}','ACTIVE','LARGE',NULL,NULL,'[1,)'),
 ('i-12','o-2','  padded  ',5, 5, 5.0, 5, 5, false,'2024-07-04 12:00:01','2024-07-04 12:00:01+00','2024-07-05','{"k":"v","K":"V"}','{"k":"v"}','{k,K}','{5,5}','INACTIVE','LARGE',NULL,NULL,'[1,)'),
 -- three versions of one entity
 ('i-multi','o-1','v1',1, 1, 1, 1, 1, true,'2024-01-01 00:00:00','2024-01-01 00:00:00+00','2024-01-01','{"v":1}','{"v":1}','{v1}','{1}','PENDING','Small',NULL,NULL,'[1,10)'),
 ('i-multi','o-2','v2',2, 2, 2, 2, 2, true,'2024-01-02 00:00:00','2024-01-02 00:00:00+00','2024-01-02','{"v":2}','{"v":2}','{v2}','{2}','ACTIVE','Small',NULL,NULL,'[10,20)'),
 ('i-multi','o-2','v3',3, 3, 3, 3, 3, true,'2024-01-03 00:00:00','2024-01-03 00:00:00+00','2024-01-03','{"v":3}','{"v":3}','{v3}','{3}','INACTIVE','Small',NULL,NULL,'[20,)'),
 -- deleted entity (no open-ended version) and one created later
 ('i-deleted','o-1','gone',99, 99, 99, 99, 99, true,'2024-01-01 00:00:00','2024-01-01 00:00:00+00','2024-01-01','{}','{}','{}','{}','ACTIVE','Small',NULL,NULL,'[1,5)'),
 ('i-late','o-1','late',50, 50, 50, 50, 50, true,'2025-01-01 00:00:00','2025-01-01 00:00:00+00','2025-01-01','{}','{}','{}','{}','ACTIVE','Small',NULL,NULL,'[500,)');

CREATE TABLE edge.owner_profiles (id text NOT NULL, owner_id text NOT NULL, bio text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
COMMENT ON TABLE edge.owner_profiles IS E'@foreignKey (owner_id) REFERENCES owners (id)|@singleForeignFieldName profile';
INSERT INTO edge.owner_profiles (id, owner_id, bio, _block_range) VALUES
 ('p-1','o-1','old bio','[1,10)'), ('p-1','o-1','new bio','[10,)'), ('p-2','o-2','bob bio','[1,)');

-- a table with two relations to the same parent (comment lines separated by \n)
CREATE TABLE edge.transfers (id text NOT NULL, from_id text NOT NULL, to_id text, "value" numeric NOT NULL, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
COMMENT ON TABLE edge.transfers IS E'@foreignKey (from_id) REFERENCES owners (id)|@foreignFieldName sentTransfers\n@foreignKey (to_id) REFERENCES owners (id)|@foreignFieldName receivedTransfers';
INSERT INTO edge.transfers (id, from_id, to_id, "value", _block_range) VALUES
 ('t-1','o-1','o-2',10,'[1,)'), ('t-2','o-1','o-3',20,'[2,)'), ('t-3','o-2','o-1',30,'[3,)'),
 ('t-4','o-2',NULL,40,'[4,)'), ('t-5','o-3','o-1',50,'[5,8)'), ('t-5','o-3','o-2',55,'[8,)');


CREATE TABLE edge.events (id text NOT NULL, seq integer NOT NULL, grp integer, label text, val numeric, ts timestamp, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL, owner_id text);
CREATE INDEX ON edge.events USING gist (id, _block_range);
-- 230 children for one parent (o-2) so nested-list limits can be compared
COMMENT ON TABLE edge.events IS E'@foreignKey (owner_id) REFERENCES owners (id)|@foreignFieldName events';
INSERT INTO edge.events (id, seq, grp, label, val, ts, _block_range, owner_id)
SELECT 'e-' || lpad(g::text, 3, '0'), g, CASE WHEN g % 17 = 0 THEN NULL ELSE g % 7 END,
       CASE WHEN g % 11 = 0 THEN NULL ELSE chr(97 + (g % 5)) END,
       (g * 1.25)::numeric, timestamp '2024-01-01' + (g % 50) * interval '37 minutes', int8range(g::bigint, NULL),
       CASE WHEN g <= 230 THEN 'o-2' ELSE 'o-3' END
FROM generate_series(1, 250) g;


CREATE TABLE edge.plain_parents (id text PRIMARY KEY, title text NOT NULL, code integer UNIQUE);
CREATE TABLE edge.plain_children (id text PRIMARY KEY, parent_id text REFERENCES edge.plain_parents(id), note text,
  CONSTRAINT plain_children_parent_fk_check CHECK (true));
COMMENT ON CONSTRAINT plain_children_parent_id_fkey ON edge.plain_children IS E'@foreignFieldName children';
INSERT INTO edge.plain_parents VALUES ('pp-1','One',1), ('pp-2','Two',2), ('pp-3','Three',NULL);
INSERT INTO edge.plain_children VALUES ('pc-1','pp-1','a'), ('pc-2','pp-1','b'), ('pc-3','pp-2','c'), ('pc-4',NULL,'orphan');


CREATE TABLE edge.reserved_words (id text NOT NULL, "from" text, "to" text, "order" integer, "group" text, "user" text,
  "type" text, "limit" integer, "offset" integer, "select" text, "desc" text, "end" timestamp, "table" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
INSERT INTO edge.reserved_words (id, "from", "to", "order", "group", "user", "type", "limit", "offset", "select", "desc", "end", "table", _block_range) VALUES
 ('r-1','a','b',1,'g1','u1','t1',10,0,'s','d','2024-01-01 00:00:00','x','[1,)'),
 ('r-2','b','a',2,'g1','u2','t2',20,5,'s','d','2024-01-02 00:00:00','y','[1,)'),
 ('r-3','c',NULL,3,'g2','u1','t1',NULL,NULL,NULL,NULL,NULL,NULL,'[1,)');

CREATE TABLE edge."people" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."children" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."men" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."mice" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."geese" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."indices" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."matrices" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."statuses" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."aliases" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."buses" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."analyses" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."criteria" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."media" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."data" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."series" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."species" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."sheep" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."fish" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."news" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."boxes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."quizzes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."wolves" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."lives" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."halves" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."heroes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."potatoes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."photos" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."addresses" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."processes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."caches" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."leaves" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."staff" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."equipment" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."information" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."kyc_infos" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."swap_v3s" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."e_r_c20_tokens" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."e_r_c721_transfers" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."n_f_t_metadata" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."pool_day_data" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."a_b_cs" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."u_r_ls" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."account_balances" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."tx_statuses" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."daily_stats_v2s" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."user_op_events" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."l2_blocks" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."l_p_tokens" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."position_snapshots" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."vault_a_p_ys" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."historical_prices" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."price_feeds" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."batches" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."taxes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."cookies" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."movies" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."activities" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."keys" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."days" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."bonuses" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."viruses" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."axes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."oxen" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."feet" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."teeth" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."knives" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."shelves" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."churches" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."dishes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."classes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."kisses" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."campus_tours" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."crises" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."theses" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."phenomena" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."dao_proposals" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."x_c_m_messages" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."cross_chain_txes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."hashes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."branches" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."watches" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."foxes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."wishes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."echoes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."vetoes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."logos" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."pianos" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TABLE edge."zeroes" (id text NOT NULL, u_r_l text, token_i_d numeric, amount_u_s_d numeric, is_active boolean, created_at_block integer, value2 text, x1 integer, a_b_c text, "camelCase" text, "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL);
CREATE TRIGGER "0xcba1c4c42d6fc136" AFTER INSERT OR UPDATE OR DELETE ON edge."owners"
  FOR EACH ROW EXECUTE FUNCTION edge.send_notification('0x0aa7aae68d88e617');
CREATE TRIGGER "0xaab86f89d4c45431" AFTER INSERT OR UPDATE OR DELETE ON edge."items"
  FOR EACH ROW EXECUTE FUNCTION edge.send_notification('0x2675374927aececa');
CREATE TRIGGER "0xbbd8d23814c9a625" AFTER INSERT OR UPDATE OR DELETE ON edge."events"
  FOR EACH ROW EXECUTE FUNCTION edge.send_notification('0x3af03234f864302a');
CREATE TRIGGER "0xa062fa307cd3ed48" AFTER INSERT OR UPDATE OR DELETE ON edge."plain_parents"
  FOR EACH ROW EXECUTE FUNCTION edge.send_notification('0x37abdeabb137ce0a');
ANALYZE;
