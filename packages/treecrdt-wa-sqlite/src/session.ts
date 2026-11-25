import type {
  Operation,
  TreecrdtAdapter,
  TreecrdtChangedSinceQuery,
  TreecrdtReadRows,
} from '@treecrdt/interface';
import { nodeIdToBytes16, replicaIdToBytes } from '@treecrdt/interface/ids';
import type { MaterializationEvent, MaterializationOutcome } from '@treecrdt/interface/engine';
import { createTreecrdtSqliteAdapter } from '@treecrdt/interface/sqlite';
import * as Comlink from 'comlink';
import type { OpfsVfsKind } from './opfs.js';
import { clearOpfsStorage } from './opfs.js';
import type { OpenTreecrdtDbOptions, OpenTreecrdtDbResult } from './open-core.js';
import type { Database, PayloadSchema, StorageMode } from './types.js';

export type SessionOpenFn = (opts: OpenTreecrdtDbOptions) => Promise<OpenTreecrdtDbResult>;

export type BackendInitConfig = {
  baseUrl?: string;
  filename?: string;
  storage: StorageMode;
  docId: string;
  opfsVfs?: OpfsVfsKind;
};

export type BackendInitResult = {
  storage: StorageMode;
  filename: string;
};

export type MaterializationListener = (event: MaterializationEvent) => void;

export type SqlParam = number | string | null | Uint8Array;
/** Oplog append/query and op-log metadata. */
export interface TreecrdtSessionOperations {
  append: (op: Operation) => Promise<MaterializationOutcome>;
  appendMany: (ops: Operation[]) => Promise<MaterializationOutcome>;
  since: (lamport: number, root?: string) => Promise<unknown[]>;
  refsAll: () => Promise<unknown[]>;
  refsChildren: (parent: string) => Promise<unknown[]>;
  byRefs: (opRefs: Uint8Array[]) => Promise<unknown[]>;
  headLamport: () => Promise<number>;
  replicaMaxCounter: (replica: Uint8Array) => Promise<number>;
}

/** Flat materialized-tree primitives used by the public Node API. */
export interface TreecrdtSessionTree {
  children: (parent: string, offset: number | null, limit: number | null) => Promise<unknown[]>;
  dump: () => Promise<unknown[]>;
  changedSince: (query: TreecrdtChangedSinceQuery) => Promise<{ headSeq: number; rows: unknown[] }>;
  read: (nodes: string[], childPayloads: boolean) => Promise<TreecrdtReadRows>;
  payload: (node: string) => Promise<Uint8Array | null>;
  nodeCount: () => Promise<number>;
  parent: (node: string) => Promise<Uint8Array | null>;
  exists: (node: string) => Promise<boolean>;
}

/**
 * Runtime-agnostic SQLite / CRDT data API.
 * Same surface for every runtime; lifecycle lives on TreecrdtConnection.
 */
export interface TreecrdtSession {
  installPayloadSchema: (schema: PayloadSchema) => Promise<void>;
  sqlExec: (sql: string) => Promise<void>;
  sqlRun: (sql: string, params?: SqlParam[]) => Promise<void>;
  sqlGetText: (sql: string, params?: SqlParam[]) => Promise<string | null>;
  readonly operations: TreecrdtSessionOperations;
  readonly tree: TreecrdtSessionTree;
}

/** Open/close and materialization fan-out used only by connection implementations. */
export interface TreecrdtSessionLifecycle {
  open: (config: BackendInitConfig) => Promise<BackendInitResult>;
  closeDb: () => Promise<void>;
  dropStorage: () => Promise<void>;
  subscribeMaterialized: (listener: MaterializationListener) => void;
  unsubscribeMaterialized: (listener: MaterializationListener) => void;
  emitMaterialized: (event: MaterializationEvent, exclude?: MaterializationListener) => void;
}

/** Owns one DB: narrow lifecycle + the data surface as `session` (em-style composition). */
export type TreecrdtSessionOwner = TreecrdtSessionLifecycle & {
  readonly session: TreecrdtSession;
};

/** Creates one serialized SQLite / CRDT session owned by a connection. */
const createTreecrdtSession = (openDb: SessionOpenFn): TreecrdtSessionOwner => {
  let db: Database | null = null;
  let api: TreecrdtAdapter | null = null;
  let storedFilename: string | undefined;
  let storedStorage: StorageMode = 'memory';
  let queue: Promise<void> = Promise.resolve();
  const listeners = new Set<MaterializationListener>();

  /** Serializes session work so open/close/append cannot interleave. */
  const run = <T>(work: () => Promise<T>): Promise<T> => {
    const next = queue.then(work, work);
    queue = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  };

  const ensureApi = (): TreecrdtAdapter => {
    if (!db || !api) throw new Error('db not initialized');
    return api;
  };

  const ensureDb = (): Database => {
    if (!db) throw new Error('db not initialized');
    return db;
  };

  const closeDbUnlocked = async (): Promise<void> => {
    if (db?.close) await db.close();
    db = null;
    api = null;
    storedFilename = undefined;
    storedStorage = 'memory';
  };

  /** Fan out materialization; `exclude` skips the originating shared-worker port. */
  const emitMaterialized = (
    event: MaterializationEvent,
    exclude?: MaterializationListener,
  ): void => {
    if (event.changes.length === 0) return;
    for (const listener of listeners) {
      if (listener === exclude) continue;
      try {
        listener(event);
      } catch {
        // Listener failures must not break the session.
      }
    }
  };

  /** Open or replace the DB; used by connection implementations only. */
  const open = (config: BackendInitConfig): Promise<BackendInitResult> =>
    run(async () => {
      await closeDbUnlocked();
      const opened = await openDb({
        baseUrl: config.baseUrl,
        filename: config.filename,
        storage: config.storage,
        docId: config.docId,
        opfsVfs: config.opfsVfs,
      });
      db = opened.db;
      // CRDT SQL mapping lives on the session; open only returns a Database (SqliteRunner).
      api = createTreecrdtSqliteAdapter(opened.db, {
        onMaterialized: (event) => emitMaterialized(event),
      });
      storedFilename = opened.filename;
      storedStorage = opened.storage;
      return { storage: opened.storage, filename: opened.filename };
    });

  const closeDb = (): Promise<void> => run(() => closeDbUnlocked());

  /** Close the DB and clear OPFS when the session was on durable storage. */
  const dropStorage = (): Promise<void> =>
    run(async () => {
      const filename = storedFilename;
      const storage = storedStorage;
      await closeDbUnlocked();
      if (storage === 'opfs' && filename) {
        await clearOpfsStorage(filename);
      }
    });

  const operations: TreecrdtSessionOperations = {
    append: (op) => run(async () => ensureApi().appendOp(op, nodeIdToBytes16, replicaIdToBytes)),
    appendMany: (ops) =>
      run(async () => ensureApi().appendOps!(ops, nodeIdToBytes16, replicaIdToBytes)),
    since: (lamport, root?) => run(async () => ensureApi().opsSince(lamport, root)),
    refsAll: () => run(async () => ensureApi().opRefsAll()),
    refsChildren: (parent) => run(async () => ensureApi().opRefsChildren(nodeIdToBytes16(parent))),
    byRefs: (opRefs) => run(async () => ensureApi().opsByOpRefs(opRefs)),
    headLamport: () => run(async () => ensureApi().headLamport()),
    replicaMaxCounter: (replica) => run(async () => ensureApi().replicaMaxCounter(replica)),
  };

  const tree: TreecrdtSessionTree = {
    children: (parent, offset, limit) =>
      run(async () => ensureApi().treeChildren(nodeIdToBytes16(parent), offset, limit)),
    dump: () => run(async () => ensureApi().treeDump()),
    changedSince: (query) => run(async () => ensureApi().treeChangedSince!(query)),
    read: (nodes, childPayloads) => run(async () => ensureApi().treeRead!(nodes, childPayloads)),
    payload: (node) =>
      run(async () => transferBinary(await ensureApi().treePayload(nodeIdToBytes16(node)))),
    nodeCount: () => run(async () => ensureApi().treeNodeCount()),
    parent: (node) =>
      run(async () => transferBinary(await ensureApi().treeParent(nodeIdToBytes16(node)))),
    exists: (node) => run(async () => ensureApi().treeExists(nodeIdToBytes16(node))),
  };

  const session: TreecrdtSession = {
    installPayloadSchema: ({ id, version, setupSql, projectionSql }) =>
      run(async () => {
        const db = ensureDb();
        if (!id || !Number.isSafeInteger(version) || version < 1 || projectionSql.includes('\0')) {
          throw new Error('Invalid payload schema');
        }
        await db.exec('BEGIN IMMEDIATE');
        try {
          const installed = await db.getText(
            'SELECT json_array(schema_id, version) FROM tree_app_schema WHERE singleton = 1',
          );
          if (installed === null) {
            await db.exec(setupSql);
            await db.run('INSERT INTO tree_app_schema VALUES (1, ?1, ?2)', [id, version]);
          } else {
            const [installedId, installedVersion] = JSON.parse(installed);
            if (installedId !== id || installedVersion !== version) {
              throw new Error(
                `Database uses payload schema ${installedId} version ${installedVersion}`,
              );
            }
          }
          // Compile against the installed columns before accepting the configuration.
          await db.finalize(await db.prepare(projectionSql, { singleStatementParameters: 2 }));
          await db.run('INSERT OR REPLACE INTO temp.tree_payload_projection VALUES (1, ?1)', [
            projectionSql,
          ]);
          await db.exec('COMMIT');
        } catch (error) {
          await db.exec('ROLLBACK');
          throw error;
        }
      }),
    sqlExec: (sql) =>
      run(async () => {
        await ensureDb().exec(sql);
      }),
    sqlRun: (sql, params = []) => run(async () => ensureDb().run(sql, params)),
    sqlGetText: (sql, params = []) => run(async () => ensureDb().getText(sql, params)),
    operations,
    tree,
  };

  return {
    session,
    open,
    closeDb,
    dropStorage,
    subscribeMaterialized: (listener) => {
      listeners.add(listener);
    },
    unsubscribeMaterialized: (listener) => {
      listeners.delete(listener);
    },
    emitMaterialized,
  };
};

export default createTreecrdtSession;

/**
 * Copy off WASM / SharedArrayBuffer / subarray views, then mark the owned
 * ArrayBuffer for Comlink to transfer instead of structured-cloning.
 * Direct (same-thread) calls only set a WeakMap hint; the buffer is not detached.
 */
const transferBinary = (bytes: Uint8Array | null): Uint8Array | null => {
  if (bytes === null) return null;
  const { buffer } = bytes;
  if (
    buffer instanceof ArrayBuffer &&
    bytes.byteOffset === 0 &&
    bytes.byteLength === buffer.byteLength
  ) {
    return Comlink.transfer(bytes, [buffer]);
  }
  const copy = Uint8Array.from(bytes);
  return Comlink.transfer(copy, [copy.buffer]);
};
