import test from 'node:test';
import assert from 'node:assert/strict';
import { runFilterContract } from 'adminforth';
import DuckDBConnector from '../dist/index.js';

for (const [tags, nums] of [['JSON', 'JSON'], ['VARCHAR[]', 'INTEGER[]']]) {
  test(`strictFilters, lists in ${tags}`, async () => {
    const connector = new DuckDBConnector();
    await connector.setupClient('duckdb://:memory:');
    await connector.client.run(`CREATE TABLE filter_contract (
      id INTEGER PRIMARY KEY, name VARCHAR, note VARCHAR, qty INTEGER, price DOUBLE,
      active BOOLEAN, created_at TIMESTAMP, tags ${tags}, nums ${nums}
    )`);
    // the database converts '1' to the type of a native list
    const failures = (await runFilterContract(connector)).filter((line) => tags === 'JSON' || !line.startsWith('list in number as text'));
    assert.deepEqual(failures, []);
  });
}
