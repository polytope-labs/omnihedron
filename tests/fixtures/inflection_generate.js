// Generates the expected names in `inflection_tables.tsv`, `inflection_columns.tsv` and
// `inflection_relations.tsv` with the real libraries: the inflection object of @subql/query 2.25.0
// (PostGraphile's base inflectors, graphile-build, `pluralize`, lodash, the simplify inflector and
// the inflectors of pg-order-by-related).
// No database is needed; the script must run where @subql/query is installed, e.g. in its image:
//
//   docker run --rm -i -v "$PWD/inflection_generate.js:/g.js:ro" --entrypoint node -w / \
//     subquerynetwork/subql-query:latest /g.js tables < tables.txt > inflection_tables.tsv
//
//   tables     stdin: one table name per line
//   columns    stdin: one column name per line
//   relations  stdin: "<child table>\t<fk column>\t<parent table>\t<constraint tags as JSON, or empty>"
//
// A name the reference itself rejects (it throws) is left out.
const {getBuilder} = require('graphile-build');
const PgBasicsPlugin = require('@subql/x-graphile-build-pg/node8plus/plugins/PgBasicsPlugin').default;
const simplify = require('@graphile-contrib/pg-simplify-inflector');
const orderByRelated = require('@graphile-contrib/pg-order-by-related');
const core = require('@subql/x-postgraphile-core');
const {makeAddInflectorsPlugin} = require('graphile-utils');

let INF;
const capture = (builder) =>
  builder.hook('inflection', (inflection) => {
    INF = inflection;
    throw new Error('captured');
  });

// The plugin of @subql/query that keeps enum values as they are.
const enumPlugin = makeAddInflectorsPlugin((inflectors) => {
  const {constantCase: oldConstantCase} = inflectors;
  const enumValues = new Set();
  return {
    enumName: (v) => {
      enumValues.add(v);
      return v;
    },
    constantCase: (v) => (enumValues.has(v) ? v : oldConstantCase(v)),
  };
}, true);

const table = (name) => ({kind: 'class', name, tags: {}, type: {tags: {}}});
const attr = (name) => ({kind: 'attribute', name, tags: {}});

(async () => {
  const builder = await getBuilder(
    [PgBasicsPlugin, simplify, enumPlugin, core.PostGraphileInflectionPlugin, orderByRelated, capture],
    {}
  );
  try {
    builder.createBuild();
  } catch (e) {
    if (!String(e.message).includes('captured')) throw e;
  }
  const inf = INF;
  const mode = process.argv[2];
  const rows = {
    tables: (name) => {
      const t = table(name);
      const type = inf.tableType(t);
      return [
        name,
        type,
        inf.connection(type),
        inf.edge(type),
        inf.orderByType(type),
        inf.allRows(t),
        inf.rowByUniqueKeys([attr('id')], t, {type: 'p', tags: {}}),
        inf.tableNode(t),
        inf.rowByUniqueKeys([attr('id'), attr('chain_id')], t, {type: 'u', tags: {}}),
        inf.pluralize(name),
        inf.singularize(name),
        inf.pluralize(name),
        inf.distinctPluralize(name),
        inf.camelCase(name),
        inf.upperCamelCase(name),
        inf.constantCase(name),
        // Ordering another table's rows by a column, and by the number, of this table's rows.
        inf.orderByRelatedColumnEnum(attr('id'), true, t, [attr('owner_id')]),
        inf.orderByRelatedCountEnum(true, t, [attr('owner_id')]),
      ];
    },
    columns: (name) => {
      const a = attr(name);
      return [name, inf.column(a), inf.orderByColumnEnum(a, true), inf.orderByColumnEnum(a, false), inf.constantCase(inf._columnName(a))];
    },
    relations: (line) => {
      const [child, col, parent, tagsJson] = line.split('\t');
      const tags = tagsJson ? JSON.parse(tagsJson) : {};
      const [c, p, keys, constraint] = [table(child), table(parent), [attr(col)], {tags}];
      return [
        child,
        col,
        parent,
        tagsJson || '',
        inf.singleRelationByKeys(keys, p, c, constraint),
        inf.singleRelationByKeysBackwards(keys, c, p, constraint),
        inf.manyRelationByKeys(keys, c, p, constraint),
      ];
    },
  }[mode];
  const header = {
    tables:
      'table type connection edge order_by all single by_node_id by_unique alias singular plural distinct_plural camel upper_camel constant related_column related_count',
    columns: 'column field order_asc order_desc constant',
    relations: 'child column parent tags forward backward_single backward_many',
  }[mode];
  console.log(header.split(' ').join('\t'));
  for (const line of require('fs').readFileSync(0, 'utf8').split('\n').filter((l) => l.length)) {
    try {
      console.log(rows(line).join('\t'));
    } catch (e) {
      // The reference refuses this name (e.g. the singular of `s` is empty).
    }
  }
})();
