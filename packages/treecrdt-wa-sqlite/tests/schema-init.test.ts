import { expect, test, vi } from 'vitest';
import { loadWaSqliteNode } from '../dist/node/load-wa-sqlite.js';
import { createDatabase } from '../src/db.js';
import { openTreecrdtDbWithLoader } from '../src/open-core.js';
import createTreecrdtSession from '../src/session.js';

test('reopening binds the payload projection without repeating setup', async () => {
  const loaded = await loadWaSqliteNode();
  const open = loaded.sqlite3.open_v2.bind(loaded.sqlite3);
  vi.spyOn(loaded.sqlite3, 'open_v2').mockImplementation(() => open('/projection.db'));
  const owner = createTreecrdtSession((opts) => openTreecrdtDbWithLoader(opts, async () => loaded));
  const { session } = owner;
  const config = { storage: 'memory', docId: 'projection' } as const;
  const schema = {
    id: 'notes',
    setupSql: 'ALTER TABLE tree_nodes ADD COLUMN title TEXT',
    projectionSql: 'UPDATE tree_nodes SET title = CAST(?2 AS TEXT) WHERE node = ?1',
  };
  try {
    await owner.open(config);
    await session.installPayloadSchema(schema);
    await owner.open(config);
    await expect(session.installPayloadSchema({ ...schema, id: 'other' })).rejects.toThrow(
      'Database uses payload schema notes',
    );
    await session.installPayloadSchema(schema);
    await session.operations.append({
      meta: { id: { replica: new Uint8Array(32).fill(1), counter: 1 }, lamport: 1 },
      kind: { type: 'payload', node: '0'.repeat(32), payload: new TextEncoder().encode('Apple') },
    });
    expect(await session.sqlGetText('SELECT title FROM tree_nodes WHERE node = zeroblob(16)')).toBe(
      'Apple',
    );
  } finally {
    await owner.closeDb();
  }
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

test('a document ID mismatch closes the database without replacing its data', async () => {
  const loaded = await loadWaSqliteNode();
  const { sqlite3 } = loaded;
  const open = sqlite3.open_v2.bind(sqlite3);
  const close = vi.spyOn(sqlite3, 'close');
  vi.spyOn(sqlite3, 'open_v2').mockImplementation(() => open('/doc-id.db'));
  const openDocument = (docId: string) =>
    openTreecrdtDbWithLoader({ storage: 'memory', docId }, async () => loaded);
  const original = await openDocument('original');
  await original.db.close?.();
  close.mockClear();

  await expect(openDocument('different')).rejects.toThrow(/doc_id already set/);
  expect(close).toHaveBeenCalledTimes(1);

  const reopened = await openDocument('original');
  try {
    expect(await reopened.db.getText('SELECT treecrdt_doc_id()')).toBe('original');
  } finally {
    await reopened.db.close?.();
  }
});
