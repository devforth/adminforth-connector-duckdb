import test from 'node:test';
import assert from 'node:assert/strict';
import { Filters, buildFilterContractResource, filterContractRows, matchesFilter, runFilterContract } from 'adminforth';
import DuckDBConnector from '../dist/index.js';

// the connector declares every filter capability, so no case is skipped
const expectedSkipped: string[] = [];

async function kitTable() {
  const connector = new DuckDBConnector();
  await connector.setupClient('duckdb://:memory:');
  await connector.client.run(`CREATE TABLE filter_contract (
    id INTEGER PRIMARY KEY, name VARCHAR(255), note TEXT, qty INTEGER, price DOUBLE,
    active BOOLEAN, created_at TIMESTAMP, tags VARCHAR[], nums INTEGER[]
  )`);
  const resource = await buildFilterContractResource(connector);
  for (const record of filterContractRows) {
    await connector.createRecord({ resource, record, adminUser: null });
  }
  return { connector, resource };
}

test('filter contract', async () => {
  const { connector, resource } = await kitTable();

  const results = await runFilterContract({ connector, resource });

  assert.deepEqual(results.filter((result) => 'ok' in result && !result.ok), []);
  assert.deepEqual(results.filter((result) => 'skipped' in result).map((result) => result.name), expectedSkipped);
  await connector.close();
});

test('aggregate with filters', async () => {
  const { connector, resource } = await kitTable();

  const [row] = await connector.aggregate({
    resource,
    filters: Filters.AND(Filters.IN('tags', ['red']), Filters.NEQ('name', 'Alpha')),
    aggregations: { rows: { operation: 'count' }, qty: { operation: 'sum', field: 'qty' } },
  });

  assert.deepEqual({ rows: Number(row.rows), qty: Number(row.qty) }, { rows: 1, qty: 5 });
  await connector.close();
});

test('string items match a numeric array column', async () => {
  const { connector, resource } = await kitTable();

  const { data } = await connector.getData({
    resource, filters: Filters.AND(Filters.IN('nums', ['3'])), limit: 10, offset: 0, sort: [], getTotals: false,
  });

  assert.deepEqual(data.map((record) => record.id).sort(), [2, 7]);
  await connector.close();
});

test('values with more decimals than a DECIMAL column are not rounded', async () => {
  const connector = new DuckDBConnector();
  await connector.setupClient('duckdb://:memory:');
  await connector.client.run('CREATE TABLE d (id INTEGER PRIMARY KEY, price DECIMAL(10,2), prices DECIMAL(10,2)[])');
  await connector.client.run(`INSERT INTO d VALUES
    (1, 1.49, [1.49]), (2, 1.50, [1.50, 2.50]), (3, 1.51, [1.51]), (4, 2.49, [2.49]), (5, 2.50, []), (6, -3.25, [-3.25])`);
  const discovered = await connector.discoverFields({ table: 'd' } as any, {} as any);
  const columns = Object.entries(discovered).map(([name, column]) => ({ ...column, name }));
  const resource = { resourceId: 'd', table: 'd', columns, dataSourceColumns: columns } as any;
  const { data: rows } = await connector.getData({ resource, filters: Filters.AND(), limit: 10, offset: 0, sort: [], getTotals: false });

  for (const filter of [
    Filters.EQ('price', '1.509'), Filters.EQ('price', 1.495), Filters.EQ('price', 1.5), Filters.NEQ('price', '2.5000001'),
    Filters.GT('price', '2.499'), Filters.GTE('price', '1.501'), Filters.LT('price', '1.505'), Filters.LTE('price', -3.251),
    Filters.IN('price', [1.509, '2.495']), Filters.NOT_IN('price', ['1.495']),
    Filters.IN('prices', ['1.509', '2.495']), Filters.IN('prices', ['1.51']), Filters.NOT_IN('prices', [1.505]),
  ]) {
    const expected = rows.filter((row) => matchesFilter(row, filter, resource)).map((row) => row.id);
    const { data, total } = await connector.getData({
      resource, filters: Filters.AND(filter), limit: 10, offset: 0, sort: [{ field: 'id', direction: 'asc' }], getTotals: true,
    });
    const [{ count }] = await connector.aggregate({
      resource, filters: Filters.AND(filter), aggregations: { count: { operation: 'count' } },
    });
    assert.deepEqual(
      { ids: data.map((record) => record.id), total, count: Number(count) },
      { ids: expected, total: expected.length, count: expected.length },
      JSON.stringify(filter),
    );
  }

  // array items are passed as they are, so the number 1.5 is bound as a DOUBLE; it still matches the stored 1.50
  const { data } = await connector.getData({
    resource, filters: Filters.AND(Filters.IN('prices', [1.5])), limit: 10, offset: 0, sort: [], getTotals: false,
  });
  assert.deepEqual(data.map((record) => record.id), [2]);
  await connector.close();
});

test('a column name with a dot names that column, not table.column', async () => {
  const connector = new DuckDBConnector();
  await connector.setupClient('duckdb://:memory:');
  await connector.client.run(`CREATE TABLE t (id INTEGER PRIMARY KEY, secret VARCHAR, "t.secret" VARCHAR)`);
  await connector.client.run(`INSERT INTO t VALUES (1, 'hunter2', 'public-b'), (2, 'pw2', 'public-a')`);
  const discovered = await connector.discoverFields({ table: 't' } as any, {} as any);
  const columns = Object.entries(discovered).map(([name, column]) => ({ ...column, name }));
  const resource = { resourceId: 't', table: 't', columns, dataSourceColumns: columns } as any;

  const { data } = await connector.getData({
    resource, filters: Filters.AND(Filters.LIKE('t.secret', 'public')), limit: 10, offset: 0,
    sort: [{ field: 't.secret', direction: 'asc' }], getTotals: false,
  });
  const [row] = await connector.aggregate({
    resource, filters: Filters.AND(Filters.EQ('t.secret', 'public-b')), aggregations: { top: { operation: 'max', field: 't.secret' } },
  });

  assert.deepEqual(data, [{ id: 2, secret: 'pw2', 't.secret': 'public-a' }, { id: 1, secret: 'hunter2', 't.secret': 'public-b' }]);
  assert.equal(row.top, 'public-b');
  await connector.close();
});

test('create, read, update and delete a record', async () => {
  const { connector, resource } = await kitTable();
  const record = {
    id: 100, name: 'Smoke', note: 'n', qty: 1, price: 1.5, active: true,
    created_at: '2024-05-05T05:05:05.000Z', tags: ['a', 'b'], nums: [7],
  };

  const created = await connector.createRecord({ resource, record, adminUser: null });
  assert.equal(created.ok, true);
  assert.deepEqual(await connector.getRecordByPrimaryKey(resource, '100'), record);

  // updateRecord of core needs a running AdminForth instance to publish the change
  await connector.updateRecordOriginalValues({ resource, recordId: '100', newValues: { name: 'Smoke 2', tags: ['c'], qty: null } });
  assert.deepEqual(await connector.getRecordByPrimaryKey(resource, '100'), { ...record, name: 'Smoke 2', tags: ['c'], qty: null });

  assert.equal(await connector.deleteRecord({ resource, recordId: '100' }), true);
  assert.equal(await connector.getRecordByPrimaryKey(resource, '100'), null);
  assert.equal(await connector.getCount({ resource, filters: Filters.AND() }), filterContractRows.length);
  await connector.close();
});
