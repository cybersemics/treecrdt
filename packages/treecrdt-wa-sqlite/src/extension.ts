import type { SqliteRunner } from '@treecrdt/interface/sqlite';
import type { PayloadSchema } from './types.js';

type WaSqliteModule = {
  _treecrdt_sqlite_init?: (handle: number) => number;
};

/** Initialize the statically linked TreeCRDT extension on an open wa-sqlite handle. */
export function initializeTreecrdtExtension(
  module: WaSqliteModule,
  handle: number,
  db: SqliteRunner,
  docId?: string,
): Promise<void> {
  return initializeDatabase(module, handle, db, docId);
}

export async function initializeDatabase(
  module: WaSqliteModule,
  handle: number,
  db: SqliteRunner,
  docId?: string,
  client?: { sqlite3: any; payloadSchema?: PayloadSchema },
): Promise<void> {
  if (typeof module?._treecrdt_sqlite_init !== 'function') {
    throw new Error('wa-sqlite module does not expose the TreeCRDT extension');
  }

  // Registration performs no I/O; only the SQL below needs asynchronous execution.
  const rc = module._treecrdt_sqlite_init(handle);
  if (rc !== 0) {
    throw new Error(`TreeCRDT SQLite extension init failed (rc=${rc})`);
  }

  const schema = await db.getText('SELECT treecrdt_schema()');
  if (!schema) throw new Error('TreeCRDT extension did not provide its schema');

  // Let wa-sqlite await each statement's VFS work on the already-open handle.
  // One transaction also prevents a failed initialization leaving a partial schema.
  await db.exec('BEGIN IMMEDIATE');
  try {
    await db.exec(schema);
    // Setting the document ID can replay pending operations, which need the projection.
    if (client) await initializePayloadSchema(db, client.sqlite3, handle, client.payloadSchema);
    if (docId !== undefined) await db.getText('SELECT treecrdt_set_doc_id(?1)', [docId]);
    await db.exec('COMMIT');
  } catch (error) {
    try {
      await db.exec('ROLLBACK');
    } catch {
      // Preserve the initialization error; the caller owns closing the handle.
    }
    throw error;
  }
}

async function initializePayloadSchema(
  db: SqliteRunner,
  sqlite3: any,
  handle: number,
  schema?: PayloadSchema,
): Promise<void> {
  const installedId = await db.getText("SELECT value FROM meta WHERE key = 'payload_schema_id'");
  if (installedId !== null && installedId !== schema?.id) {
    throw new Error(`Database uses payload schema ${installedId}`);
  }
  if (!schema) return;

  const { id, setupSql, projectionSql } = schema;
  if (!id || [id, setupSql, projectionSql].some((value) => value.includes('\0'))) {
    throw new Error('Invalid payload schema');
  }
  if (installedId === null) {
    await db.exec(setupSql);
    await db.run("INSERT INTO meta(key, value) VALUES ('payload_schema_id', ?1)", [id]);
  }

  // Compile against the installed columns. The scoped iterator finalizes each statement.
  let count = 0;
  for await (const stmt of sqlite3.statements(handle, projectionSql)) {
    count++;
    if (count > 1) throw new Error('Expected one projection statement');
    if (
      sqlite3.bind_parameter_count(stmt) !== 2 ||
      sqlite3.bind_parameter_name(stmt, 1) !== '?1' ||
      sqlite3.bind_parameter_name(stmt, 2) !== '?2'
    ) {
      throw new Error('Expected two projection parameters (?1 and ?2)');
    }
  }
  if (!count) throw new Error('Expected one projection statement');
  await db.run('SELECT treecrdt_set_payload_projection(?1)', [projectionSql]);
}
