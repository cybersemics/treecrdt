import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  appendSqliteChunks,
  createTreecrdtSqliteAdapter,
  createTreecrdtSqliteChangedSince,
  createTreecrdtSqliteMaterializationCursors,
  createTreecrdtSqliteRead,
  createTreecrdtSqliteWriter,
  decodeSqliteNodeIds,
  decodeSqliteOpRefs,
  decodeSqliteOps,
  decodeSqliteTreeRows,
  type SqliteRunner,
  type TreecrdtSqlitePlacement,
  type TreecrdtSqliteWriter,
} from '@treecrdt/interface/sqlite';
import {
  bytesToHex,
  nodeIdFromBytes16,
  nodeIdToBytes16,
  replicaIdToBytes,
} from '@treecrdt/interface/ids';
import type { Operation, ReplicaId, TreecrdtAdapter } from '@treecrdt/interface';
import {
  createDurableMaterialization,
  createMaterializationDispatcher,
  createTreecrdtEngineLocal,
  createTreecrdtTreeNodes,
} from '@treecrdt/interface/engine';
import type {
  LocalWriteOptions,
  TreecrdtEngine,
  TreecrdtEngineTree,
  WriteOptions,
} from '@treecrdt/interface/engine';
import {
  createTreecrdtSqliteAuthApi,
  type TreecrdtSqliteAuthApi,
} from '@treecrdt/sync-sqlite/auth';

export type LoadOptions = {
  extensionPath?: string;
  entrypoint?: string;
};

// Minimal shape we need from better-sqlite3 Database.
export type LoadableDatabase = {
  loadExtension: (path: string, entryPoint?: string) => void;
};

const __dirname = path.dirname(fileURLToPath(import.meta.url));

function platformExt(): '.dylib' | '.so' | '.dll' {
  switch (process.platform) {
    case 'darwin':
      return '.dylib';
    case 'win32':
      return '.dll';
    default:
      return '.so';
  }
}

/**
 * Resolve the bundled TreeCRDT SQLite extension for this platform.
 * Falls back to the `native/` directory within this package.
 */
export function defaultExtensionPath(): string {
  const ext = platformExt();
  const base = ext === '.dll' ? 'treecrdt_sqlite_ext' : 'libtreecrdt_sqlite_ext';
  return path.resolve(__dirname, '../native', `${base}${ext}`);
}

/**
 * Load the TreeCRDT SQLite extension into a better-sqlite3 Database.
 */
export function loadTreecrdtExtension(db: LoadableDatabase, opts: LoadOptions = {}): string {
  const path = opts.extensionPath ?? defaultExtensionPath();
  const entrypoint = opts.entrypoint ?? 'sqlite3_treecrdt_init';
  db.loadExtension(path, entrypoint);
  return path;
}

const sqliteRunnerCache = new WeakMap<object, SqliteRunner>();

function createRunner(db: any): SqliteRunner {
  if (db && (typeof db === 'object' || typeof db === 'function')) {
    const cached = sqliteRunnerCache.get(db as object);
    if (cached) return cached;
  }

  const stmtCache = new Map<string, any>();
  const prepare = (sql: string) => {
    const cached = stmtCache.get(sql);
    if (cached) return cached;
    const stmt = db.prepare(sql);
    stmtCache.set(sql, stmt);
    return stmt;
  };

  const toBindings = (params: unknown[]) =>
    params.reduce<Record<number, unknown>>((acc, val, idx) => {
      acc[idx + 1] = val;
      return acc;
    }, {});

  const runner: SqliteRunner = {
    exec: (sql) => db.exec(sql),
    run: (sql, params = []) => {
      prepare(sql).run(toBindings(params));
    },
    getText: (sql, params = []) => {
      const row = prepare(sql).get(toBindings(params));
      if (row === undefined || row === null) return null;
      const val = Object.values(row as Record<string, unknown>)[0];
      if (val === undefined || val === null) return null;
      return String(val);
    },
  };

  if (db && (typeof db === 'object' || typeof db === 'function')) {
    sqliteRunnerCache.set(db as object, runner);
  }

  return runner;
}

export function createSqliteNodeApi(db: any, opts: { maxBulkOps?: number } = {}): TreecrdtAdapter {
  return createTreecrdtSqliteAdapter(createRunner(db), opts);
}

/**
 * High-level engine API (matches `@treecrdt/wa-sqlite` client shape).
 *
 * This is the recommended surface for applications: it exposes local op minting via the SQLite
 * extension UDFs and typed reads (decoded ops/opRefs/tree rows).
 */
export function createTreecrdtClient(
  db: any,
  opts: { docId?: string; maxBulkOps?: number } = {},
): Promise<
  TreecrdtEngine &
    Required<Pick<TreecrdtEngine, 'onMaterializedDurable'>> & {
      runner: SqliteRunner;
      auth: TreecrdtSqliteAuthApi;
      tree: Required<Pick<TreecrdtEngineTree, 'changedSince' | 'read'>>;
    }
> {
  const runner = createRunner(db);
  const materialized = createMaterializationDispatcher();
  const { maxBulkOps } = opts;
  const adapter = createTreecrdtSqliteAdapter(runner, {
    maxBulkOps,
    onMaterialized: materialized.emitEvent,
  });
  const docId = opts.docId ?? 'treecrdt';
  const changedSince = createTreecrdtSqliteChangedSince((query) =>
    adapter.treeChangedSince!(query),
  );
  const durable = createDurableMaterialization({
    changedSince,
    onMaterialized: materialized.onMaterialized,
    cursors: createTreecrdtSqliteMaterializationCursors(runner),
  });

  const ready = Promise.resolve(adapter.setDocId(docId));

  const localWriters = new Map<string, TreecrdtSqliteWriter>();
  const localWriterKey = (replica: ReplicaId) => bytesToHex(replica);
  const localWriterFor = (replica: ReplicaId) => {
    const key = localWriterKey(replica);
    const existing = localWriters.get(key);
    if (existing) return existing;
    const next = createTreecrdtSqliteWriter(runner, {
      replica: Uint8Array.from(replica),
      onMaterialized: materialized.emitEvent,
    });
    localWriters.set(key, next);
    return next;
  };

  const encodeReplica = (replica: Operation['meta']['id']['replica']): Uint8Array =>
    replicaIdToBytes(replica);

  const opsSinceImpl = async (lamport: number, root?: string) =>
    decodeSqliteOps(await adapter.opsSince(lamport, root));
  const opRefsAllImpl = async () => decodeSqliteOpRefs(await adapter.opRefsAll());
  const opRefsChildrenImpl = async (parent: string) =>
    decodeSqliteOpRefs(await adapter.opRefsChildren(nodeIdToBytes16(parent)));
  const opsByOpRefsImpl = async (opRefs: Uint8Array[]) =>
    decodeSqliteOps(
      await adapter.opsByOpRefs(
        opRefs.map((r) => (r instanceof Uint8Array ? r : Uint8Array.from(r))),
      ),
    );
  const treeChildrenImpl = async (parent: string, offset: number | null, limit: number | null) =>
    decodeSqliteNodeIds(await adapter.treeChildren(nodeIdToBytes16(parent), offset, limit));
  const treeDumpImpl = async () => decodeSqliteTreeRows(await adapter.treeDump());
  const treeNodeCountImpl = async () => Number(await adapter.treeNodeCount());
  const treeParentImpl = async (node: string) => {
    const result = await adapter.treeParent(nodeIdToBytes16(node));
    return result === null ? null : nodeIdFromBytes16(result);
  };
  const treeExistsImpl = async (node: string) => adapter.treeExists(nodeIdToBytes16(node));
  const treeGetPayloadImpl = async (node: string) => adapter.treePayload(nodeIdToBytes16(node));
  const headLamportImpl = async () => Number(await adapter.headLamport());
  const replicaMaxCounterImpl = async (replica: Operation['meta']['id']['replica']) =>
    Number(await adapter.replicaMaxCounter(encodeReplica(replica)));

  const localInsertImpl = async (
    replica: ReplicaId,
    parent: string,
    node: string,
    placement: TreecrdtSqlitePlacement,
    payload: Uint8Array | null,
    writeOpts?: LocalWriteOptions,
  ) =>
    localWriterFor(replica).insert(parent, node, placement, {
      ...writeOpts,
      ...(payload ? { payload } : {}),
    });
  const localMoveImpl = async (
    replica: ReplicaId,
    node: string,
    newParent: string,
    placement: TreecrdtSqlitePlacement,
    writeOpts?: LocalWriteOptions,
  ) => localWriterFor(replica).move(node, newParent, placement, writeOpts);
  const localDeleteImpl = async (replica: ReplicaId, node: string, writeOpts?: LocalWriteOptions) =>
    localWriterFor(replica).delete(node, writeOpts);
  const localPayloadImpl = async (
    replica: ReplicaId,
    node: string,
    payload: Uint8Array | null,
    writeOpts?: LocalWriteOptions,
  ) => localWriterFor(replica).payload(node, payload, writeOpts);

  // Local writes emit inside the adapter. Remote writes emit after it resolves.
  // Order one statement at a time so a local event cannot overtake a committed chunk.
  let pending: Promise<void> | undefined;
  const runWrite = <A, T>(args: A, write: (args: A) => T | Promise<T>): Promise<T> => {
    // An idle client consumes its arguments synchronously. A queued write must
    // retain its own copy because the caller may immediately reuse the buffer.
    const input = pending ? structuredClone(args) : args;
    const result = pending ? pending.then(() => write(input)) : Promise.resolve(write(input));
    const release = () => {
      if (pending === settled) pending = undefined;
    };
    const settled = result.then(release, release);
    pending = settled;
    return result;
  };
  const orderedLocal =
    <A extends unknown[]>(write: (...args: A) => Promise<Operation>) =>
    (...args: A) => {
      // The last argument can be LocalWriteOptions. An authorizer can call back
      // into the client, so never hold the queue while waiting on it.
      const options = args[args.length - 1];
      if (
        options &&
        typeof options === 'object' &&
        'authSession' in options &&
        options.authSession
      ) {
        return write(...args);
      }
      return runWrite(args, (input) => write(...input));
    };
  const local = createTreecrdtEngineLocal({
    insert: orderedLocal(localInsertImpl),
    move: orderedLocal(localMoveImpl),
    delete: orderedLocal(localDeleteImpl),
    payload: orderedLocal(localPayloadImpl),
  });

  return ready.then(() => ({
    mode: 'node',
    storage: 'sqlite',
    docId,
    ops: {
      append: async (op, writeOpts?: WriteOptions) => {
        const outcome = await runWrite(op, (value) =>
          adapter.appendOp(value, nodeIdToBytes16, encodeReplica),
        );
        materialized.emitOutcome(outcome, writeOpts?.writeId);
      },
      appendMany: (ops, writeOpts?: WriteOptions) =>
        appendSqliteChunks(
          ops,
          (chunk) =>
            runWrite(chunk, (values) => adapter.appendOps!(values, nodeIdToBytes16, encodeReplica)),
          (outcome) => materialized.emitOutcome(outcome, writeOpts?.writeId),
          maxBulkOps,
        ),
      all: () => opsSinceImpl(0),
      since: opsSinceImpl,
      children: async (parent) => opsByOpRefsImpl(await opRefsChildrenImpl(parent)),
      get: opsByOpRefsImpl,
    },
    opRefs: { all: opRefsAllImpl, children: opRefsChildrenImpl },
    tree: {
      ...createTreecrdtTreeNodes({
        exists: treeExistsImpl,
        parent: treeParentImpl,
        payload: treeGetPayloadImpl,
        children: treeChildrenImpl,
      }),
      dump: treeDumpImpl,
      nodeCount: treeNodeCountImpl,
      changedSince,
      read: createTreecrdtSqliteRead((nodes, childPayloads) =>
        adapter.treeRead!(nodes, childPayloads),
      ),
    },
    meta: { headLamport: headLamportImpl, replicaMaxCounter: replicaMaxCounterImpl },
    auth: createTreecrdtSqliteAuthApi({ runner, docId }),
    local,
    onMaterialized: materialized.onMaterialized,
    onMaterializedDurable: durable.onMaterializedDurable,
    runner,
    close: async () => {
      // Durable subscriptions save their position while the database is still open.
      await durable.close().catch(() => undefined);
      if (typeof db?.close === 'function') db.close();
    },
  }));
}
