import test from 'node:test';
import assert from 'node:assert/strict';
import DuckDBConnector from '../dist/index.js';

test('builds a WHERE with a large IN list in linear time', () => {
  const connector = new DuckDBConnector();
  const resource = {
    dataSourceColumns: [
      { name: 'id', _underlineType: 'varchar' },
      { name: 'price', _underlineType: 'integer' },
    ],
  } as any;
  const ids = Array.from({ length: 48000 }, (_, i) => `id${i}`);

  const started = Date.now();
  const { sql, nextParameter, values } = connector.whereClauseAndValues(resource, {
    operator: 'and',
    subFilters: [
      { field: 'id', operator: 'in', value: ids },
      { field: 'price', operator: 'gt', value: 5 },
    ],
  } as any);

  assert.ok(Date.now() - started < 1000);
  assert.ok(sql.startsWith('WHERE ("id" IN ($1, $2, '));
  assert.ok(sql.endsWith('$47999, $48000) AND "price" > $48001)'));
  assert.equal(values.length, 48001);
  assert.equal(nextParameter, 48002);
});
