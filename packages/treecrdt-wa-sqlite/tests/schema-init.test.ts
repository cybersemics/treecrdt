import { expect, test, vi } from 'vitest';
import { createTreecrdtClient, loadWaSqliteNode } from '../dist/index.node.js';
import { createDatabase } from '../src/db.js';
import { openTreecrdtDbWithLoader } from '../src/open-core.js';
import { buildDirectClient } from '../src/client.js';
import type { PayloadSchema } from '../src/types.js';

const payloadSchema = {
  id: 'notes',
  setupSql: 'ALTER TABLE tree_nodes ADD COLUMN title TEXT',
  projectionSql: 'UPDATE tree_nodes SET title = CAST(?2 AS TEXT) WHERE node = ?1',
};

const functionsSchema = {
  ...payloadSchema,
  functionsModule: new URL('../e2e/public/sqlite-functions.mjs', import.meta.url).href,
  projectionSql: 'UPDATE tree_nodes SET title = app_title(CAST(?2 AS TEXT)) WHERE node = ?1',
};

test('reopening binds the installed schema and its functions before pending replay', async () => {
  const loaded = await loadWaSqliteNode();
  const open = loaded.sqlite3.open_v2.bind(loaded.sqlite3);
  vi.spyOn(loaded.sqlite3, 'open_v2').mockImplementation(() => open('/projection.db'));
  const connect = (schema?: PayloadSchema) =>
    buildDirectClient({ storage: 'memory', docId: 'projection', payloadSchema: schema }, (opts) =>
      openTreecrdtDbWithLoader(opts, async () => loaded),
    );

  const replica = new Uint8Array(32).fill(1);
  const pear = new TextEncoder().encode('Pear');
  const original = await connect(functionsSchema);
  try {
    await original.local.payload(replica, original.tree.root.id, pear);
    // Force replay from the start and make a skipped projection observable.
    await original.runner.exec(`
      UPDATE tree_nodes SET title = NULL WHERE node = zeroblob(16);
      UPDATE tree_meta SET replay_lamport = 0, replay_replica = X'', replay_counter = 0 WHERE id = 1;
    `);
  } finally {
    await original.close();
  }
  await expect(connect()).rejects.toThrow('Database uses payload schema notes');
  await expect(connect({ ...payloadSchema, id: 'other' })).rejects.toThrow(
    'Database uses payload schema notes',
  );

  const client = await connect(functionsSchema);
  try {
    const title = () =>
      client.runner.getText('SELECT title FROM tree_nodes WHERE node = zeroblob(16)');
    expect(await title()).toBe('PEAR');

    await expect(
      client.local.payload(replica, client.tree.root.id, new TextEncoder().encode('reject')),
    ).rejects.toThrow();
    expect(await client.ops.all()).toHaveLength(1);
    expect(await client.tree.root.payload()).toEqual(pear);

    await client.ops.append({
      meta: { id: { replica: new Uint8Array(32).fill(2), counter: 1 }, lamport: 2 },
      kind: {
        type: 'payload',
        node: client.tree.root.id,
        payload: new TextEncoder().encode('Apple'),
      },
    });
    expect(await title()).toBe('APPLE');
  } finally {
    await client.close();
  }
});

test('scalar functions preserve SQLite values and reject unsupported results', async () => {
  const client = await createTreecrdtClient({ docId: 'functions', payloadSchema: functionsSchema });
  try {
    expect(
      await client.runner.getText(`
        WITH samples(v) AS (VALUES (NULL), (1.5), (9223372036854775807), (X'00FF'), (X''), ('🍎'))
        SELECT count(*) FROM samples WHERE app_echo(v) IS NOT v`),
    ).toBe('0');
    for (const sql of [
      "SELECT app_echo('a' || char(0) || 'b')",
      'SELECT app_echo(1e999)',
      'SELECT app_rejected_promise()',
    ]) {
      await expect(client.runner.getText(sql)).rejects.toThrow('Invalid result');
    }
  } finally {
    await client.close();
  }
});

test('a configured database rejects writes without its connection-local projection', async () => {
  const client = await createTreecrdtClient({ docId: 'unbound' });
  try {
    // Model a connection opened before another client configured this database.
    await client.runner.run("INSERT INTO meta(key, value) VALUES ('payload_schema_id', ?1)", [
      payloadSchema.id,
    ]);
    await expect(
      client.local.payload(
        new Uint8Array(32).fill(1),
        client.tree.root.id,
        new TextEncoder().encode('Pear'),
      ),
    ).rejects.toThrow();
    expect(await client.ops.all()).toHaveLength(0);
  } finally {
    await client.close();
  }
});

test('invalid projection rolls back setup and releases the handle for a retry', async () => {
  const loaded = await loadWaSqliteNode();
  const open = loaded.sqlite3.open_v2.bind(loaded.sqlite3);
  vi.spyOn(loaded.sqlite3, 'open_v2').mockImplementation(() => open('/retry.db'));
  const close = vi.spyOn(loaded.sqlite3, 'close');
  const connect = (projectionSql: string, id = payloadSchema.id) =>
    openTreecrdtDbWithLoader(
      { storage: 'memory', docId: 'retry', payloadSchema: { ...payloadSchema, id, projectionSql } },
      async () => loaded,
    );

  for (const parameter of ['?1', '?2']) {
    await expect(connect(`UPDATE tree_nodes SET title = ${parameter}`)).rejects.toThrow(
      'two projection parameters',
    );
  }
  await expect(connect(payloadSchema.projectionSql + '; SELECT 1')).rejects.toThrow(
    'one projection statement',
  );
  expect(close).toHaveBeenCalledTimes(3);
  const { db } = await connect(payloadSchema.projectionSql, 'corrected');
  await db.close?.();
});

test('registration provides schema SQL without creating tables', async () => {
  const { sqlite3, module } = await loadWaSqliteNode();
  const handle = await sqlite3.open_v2(':memory:');
  try {
    expect(module._treecrdt_sqlite_init(handle)).toBe(0);
    const db = createDatabase(sqlite3, handle);
    expect(await db.getText('SELECT treecrdt_schema()')).toBeTruthy();
    expect(await db.getText('SELECT count(*) FROM sqlite_schema')).toBe('0');
  } finally {
    await sqlite3.close(handle);
  }
});

test('failed schema initialization rolls back changes and closes the handle', async () => {
  const loaded = await loadWaSqliteNode();
  const { sqlite3 } = loaded;
  const open = sqlite3.open_v2.bind(sqlite3);
  const columnText = sqlite3.column_text.bind(sqlite3);
  const close = vi.spyOn(sqlite3, 'close');
  // Keep the database in the memory filesystem so rollback can be inspected after close.
  vi.spyOn(sqlite3, 'open_v2').mockImplementation(() => open('/failed-schema.db'));
  vi.spyOn(sqlite3, 'column_text').mockImplementation((stmt: number, column: number) => {
    const text = columnText(stmt, column);
    return typeof text === 'string' && text.includes('CREATE TABLE IF NOT EXISTS meta')
      ? text + '\nINSERT INTO missing_table VALUES (1);'
      : text;
  });
  await expect(
    openTreecrdtDbWithLoader({ storage: 'memory', docId: 'schema-failure' }, async () => loaded),
  ).rejects.toThrow(/missing_table/);
  expect(close).toHaveBeenCalledTimes(1);

  const handle = await open('/failed-schema.db');
  try {
    const db = createDatabase(sqlite3, handle);
    expect(await db.getText('SELECT count(*) FROM sqlite_schema')).toBe('0');
  } finally {
    await sqlite3.close(handle);
  }
});

test('a document ID mismatch after projection binding closes the handle and permits a retry', async () => {
  const loaded = await loadWaSqliteNode();
  const { sqlite3 } = loaded;
  const open = sqlite3.open_v2.bind(sqlite3);
  const close = vi.spyOn(sqlite3, 'close');
  vi.spyOn(sqlite3, 'open_v2').mockImplementation(() => open('/doc-id.db'));
  const openDocument = (docId: string, schema?: PayloadSchema) =>
    openTreecrdtDbWithLoader(
      { storage: 'memory', docId, payloadSchema: schema },
      async () => loaded,
    );
  const original = await openDocument('original');
  await original.db.close?.();
  close.mockClear();

  await expect(
    openDocument('different', {
      ...payloadSchema,
      projectionSql: 'UPDATE tree_nodes SET title = upper(?2) WHERE node = ?1',
    }),
  ).rejects.toThrow(/doc_id already set/);
  expect(close).toHaveBeenCalledTimes(1);

  const reopened = await openDocument('original', payloadSchema);
  try {
    expect(await reopened.db.getText('SELECT treecrdt_doc_id()')).toBe('original');
    await reopened.db.run(
      "SELECT treecrdt_local_payload(X'01', zeroblob(16), CAST('Pear' AS BLOB))",
    );
    expect(
      await reopened.db.getText('SELECT title FROM tree_nodes WHERE node = zeroblob(16)'),
    ).toBe('Pear');
  } finally {
    await reopened.db.close?.();
  }
});
