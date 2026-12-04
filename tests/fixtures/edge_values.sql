-- edge_values.sql — one table with a column of (nearly) every PostgreSQL type, and rows holding the
-- values whose rendering differs between a hand-written decoder and PostgreSQL itself.
--
-- Loaded into schema `edge` after edge.sql; idempotent. Used by tests/parity_values.rs to compare
-- the Rust service with the TypeScript one value by value.

DROP TABLE IF EXISTS edge.value_rows;
DROP TYPE IF EXISTS edge."7e6d5c4b3a";

CREATE TYPE edge."7e6d5c4b3a" AS ENUM ('open','half_open','CLOSED','x_y');
COMMENT ON TYPE edge."7e6d5c4b3a" IS E'@enum\n@enumName CaseState';

CREATE TABLE edge.value_rows (
  id text NOT NULL,
  huge numeric NOT NULL,
  amount numeric,
  c_timetz timetz, c_time time, c_ts timestamp, c_tstz timestamptz, c_date date,
  c_inet inet, c_cidr cidr, c_mac macaddr, c_mac8 macaddr8,
  c_money money, c_oid oid, c_char "char", c_regclass regclass, c_xml xml, c_tsv tsvector,
  c_box box, c_line line, c_lseg lseg, c_path path, c_polygon polygon, c_circle circle,
  c_interval interval, c_point point, c_bit bit(8), c_varbit varbit(16), c_bytea bytea,
  c_float4 real, c_float8 double precision,
  r_int int4range, r_big int8range, r_num numrange, r_ts tsrange, r_tstz tstzrange, r_date daterange,
  a_int_grid integer[], a_text_grid text[], a_interval interval[], a_point point[], a_money money[],
  a_oid oid[], a_timetz timetz[], a_cidr cidr[], a_bit bit(4)[], a_char "char"[], a_range int4range[],
  a_state edge."7e6d5c4b3a"[], a_float4 real[], a_bytea bytea[], a_num numeric[], a_date date[],
  a_tstz timestamptz[], a_ts timestamp[], a_json json[], a_bool boolean[], a_uuid uuid[], a_inet inet[],
  state edge."7e6d5c4b3a",
  "_id" uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, "_block_range" int8range NOT NULL
);
CREATE INDEX ON edge.value_rows USING gist (id, _block_range);

INSERT INTO edge.value_rows (
  id, huge, amount,
  c_timetz, c_time, c_ts, c_tstz, c_date, c_inet, c_cidr, c_mac, c_mac8, c_money, c_oid, c_char, c_regclass,
  c_xml, c_tsv, c_box, c_line, c_lseg, c_path, c_polygon, c_circle, c_interval, c_point, c_bit, c_varbit,
  c_bytea, c_float4, c_float8, r_int, r_big, r_num, r_ts, r_tstz, r_date,
  a_int_grid, a_text_grid, a_interval, a_point, a_money, a_oid, a_timetz, a_cidr, a_bit, a_char, a_range, a_state,
  a_float4, a_bytea, a_num, a_date, a_tstz, a_ts, a_json, a_bool, a_uuid, a_inet, state, _block_range
) VALUES
 ('vr-01', 115792089237316195423570985008687907853269984665640564039457584007913129639935, 12345678901234567890123456789.123456789,
  '14:30:00+02', '14:30:00.5', '2024-01-15 10:30:00.5', '2024-01-15 10:30:00.5+00', '2024-01-15',
  '192.168.1.5/24', '2001:db8::/32', '08:00:2b:01:02:03', '08:00:2b:01:02:03:04:05', '12.34', 12345, 'A', 'pg_class',
  '<a>b</a>', 'book:1 one:2', '(3,4),(0,0)', '{1,2,3}', '[(0,0),(1,1)]', '((0,0),(1,1),(2,0))', '((0,0),(1,1),(2,0))', '<(1,2),3>',
  '1 year 2 mons 3 days 04:05:06.5', '(1.5,-2)', B'10101010', B'101', '\xdeadbeef', 3.14, 0.1,
  '[1,10)', '[1,)', '(0.5,2.5]', '[2024-01-15 10:00:00,2024-01-15 11:00:00)', '[2024-01-15 10:00:00+00,)', '[2024-01-01,2024-02-01)',
  '{{1,2},{3,4}}', '{{"a","b,c"},{"d","e\"f"}}', '{"1 day","-02:03:04.5"}', '{"(1,2)","(3.5,4)"}', '{1.50,2}',
  '{12345,4294967295}', '{"14:30:00+02","00:00:00-05"}', '{"10.0.0.0/8","2001:db8::/32"}', '{"1010","0001"}', '{A,B}',
  '{"[1,5)","[7,)"}', '{open,half_open}',
  '{1.1,2.2}', '{"\\xcafe","\\xbabe"}', '{12345678901234567890123456789.1,-0.5}', '{2024-01-15,0044-03-15 BC}',
  '{"2024-01-15 10:30:00.5+00"}', '{"2024-01-15 10:30:00.5"}', '{"{\"b\":1,\"a\":2}","[1]"}', '{true,NULL,false}',
  '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}', '{"192.168.1.5/24","::1"}', 'half_open', '[1,)'),
 ('vr-02', -1, 'NaN',
  '24:00:00+00', '24:00:00', 'infinity', '-infinity', 'infinity',
  '::1', '10.1.2.0/24', 'ff:ff:ff:ff:ff:ff', 'ffffffffffffffff', '-92233720368547758.08', 4294967295, '\', 'pg_catalog.pg_type',
  NULL, '''quoted word'':1 ''x'':2,3', '(1,1),(1,1)', '{0,1,-1}', '[(-1,-1),(1,1)]', '(0,0),(1,1)', '((0,0))', '<(0,0),0>',
  '-1 days -02:03:04.5', '(0,0)', B'00000000', B'', '\x', 'NaN', 'Infinity',
  'empty', '(,)', 'empty', '(,)', '[2024-01-15 10:00:00+05:30,2024-01-16 10:00:00+05:30]', '(,)',
  '{{1,NULL},{NULL,4}}', '{NULL}', '{NULL,"00:00:00"}', '{NULL}', '{NULL}',
  '{NULL}', '{NULL}', '{NULL}', '{NULL}', '{NULL}', '{NULL}', '{NULL}',
  '{NULL}', '{NULL}', '{NULL}', '{infinity,0001-01-01}', '{infinity}', '{-infinity}', '{NULL}', '{}', '{NULL}', '{NULL}', 'CLOSED', '[1,)'),
 ('vr-03', 0, NULL,
  NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
  NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
  NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
  NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
  NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '[1,)'),
 ('vr-04', 9999999999999999999999999999999999.9999999999999999999999999999999999, -0.000000000000000000000000000000000001,
  '00:00:00.000001-08', '23:59:59.999999', '0001-01-01 00:00:00', '2030-06-01 00:00:00+05:30', '5874897-12-31',
  '255.255.255.255/32', '0.0.0.0/0', '00-00-00-00-00-00', '0000000000000000', '0.01', 0, 'x', 'pg_class',
  '', '', '(0,0),(0,0)', '{1,0,0}', '[(0,0),(0,0)]', '[(0,0)]', '((1,1))', '<(5,5),0.5>',
  '00:00:00', '(1e+300,-1e-300)', B'11111111', B'1', '\x00ff00', 16777216, 1e21,
  '[-2147483648,2147483647)', '[-9223372036854775808,9223372036854775806)', '[-1.5,1.5]', '(,2024-01-01 00:00:00)', '[,2024-01-01 00:00:00+00]', '[0001-01-01,9999-12-31)',
  '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', 'open', '[1,)');
