import type {
  MaterializationEvent,
  TreecrdtChangedNode,
  TreecrdtEngine,
} from '@treecrdt/interface/engine';
import type { Operation, ReplicaId } from '@treecrdt/interface';
import { bytesToHex, nodeIdToBytes16, replicaIdToBytes } from '@treecrdt/interface/ids';
import type { SqliteRunner } from '@treecrdt/interface/sqlite';
import { loadVersionVectorCodec } from '@treecrdt/wasm/codec';

import type { Filter, OpRef, SyncBackend } from '@treecrdt/sync-protocol';
import {
  createTreecrdtAuthSession,
  createTreecrdtCoseCwtAuth,
  createTreecrdtSqliteSubtreeScopeEvaluator,
  getEd25519PublicKey,
  issueTreecrdtCapabilityTokenV1,
  randomEd25519SecretKey,
  type TreecrdtScopeEvaluator,
} from '@treecrdt/auth';
import { createInMemoryConnectedPeers } from '@treecrdt/sync-protocol/in-memory';
import {
  makeQueuedSyncBackend,
  type FlushableSyncBackend,
} from '@treecrdt/sync-protocol/in-memory';
import { treecrdtSyncV0ProtobufCodec } from '@treecrdt/sync-protocol/protobuf';
import { createOpAuthStore, createPendingOpsStore } from '@treecrdt/sync-sqlite';

export function conformanceSlugify(input: string): string {
  return input
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '');
}

export function conformanceHashKey(input: string): string {
  // Small stable hash (non-cryptographic) to keep filenames short.
  let h = 5381;
  for (let i = 0; i < input.length; i++) h = (h * 33) ^ input.charCodeAt(i);
  return (h >>> 0).toString(36);
}

export type TreecrdtEngineConformanceContext = {
  docId: string;
  engine: TreecrdtEngine;
  createEngine: (opts: { docId: string; name?: string }) => Promise<TreecrdtEngine>;
  createPersistentEngine?: (opts: { docId: string; name: string }) => Promise<TreecrdtEngine>;
  /** Ends a scenario the engine can't run; call as `return ctx.skip(reason)`. */
  skip: (reason: string) => void;
};

export type TreecrdtEngineConformanceScenario = {
  name: string;
  run: (ctx: TreecrdtEngineConformanceContext) => Promise<void>;
};

export type TreecrdtEngineConformanceRunner = {
  docIdPrefix: string;
  openEngine: (opts: { docId: string; name?: string }) => Promise<TreecrdtEngine>;
  openPersistentEngine?: (opts: { docId: string; name: string }) => Promise<TreecrdtEngine>;
  /**
   * Skips scenarios this engine can't run, e.g. with vitest's `ctx.skip`. Pass it only for an
   * engine that lacks a feature on purpose; without it, such a scenario fails.
   */
  skipUnsupported?: (reason: string) => void;
  cleanup?: () => Promise<void> | void;
};

export function conformanceDocId(prefix: string, scenarioName: string): string {
  return `${prefix}-${conformanceSlugify(scenarioName) || 'scenario'}`;
}

async function waitUntil(
  predicate: () => Promise<boolean> | boolean,
  opts: { timeoutMs?: number; intervalMs?: number; message?: string } = {},
): Promise<void> {
  const timeoutMs = opts.timeoutMs ?? 2_000;
  const intervalMs = opts.intervalMs ?? 10;
  const start = Date.now();
  // eslint-disable-next-line no-constant-condition
  while (true) {
    const ok = await predicate();
    if (ok) return;
    if (Date.now() - start > timeoutMs) {
      throw new Error(opts.message ?? `waitUntil timeout after ${timeoutMs}ms`);
    }
    await new Promise<void>((resolve) => setTimeout(resolve, intervalMs));
  }
}

function trackConformanceEngine(engine: TreecrdtEngine, engines: TreecrdtEngine[]): TreecrdtEngine {
  const originalClose = engine.close.bind(engine);
  let closed = false;
  engine.close = async () => {
    if (closed) return;
    closed = true;
    await originalClose();
  };
  engines.push(engine);
  return engine;
}

async function closeTrackedConformanceEngines(engines: TreecrdtEngine[]): Promise<void> {
  for (const engine of engines.reverse()) {
    try {
      await engine.close();
    } catch {
      // ignore close failures during cleanup
    }
  }
}

export async function runTreecrdtEngineConformanceScenario(
  scenario: TreecrdtEngineConformanceScenario,
  runner: TreecrdtEngineConformanceRunner,
): Promise<void> {
  const docId = conformanceDocId(runner.docIdPrefix, scenario.name);
  const engines: TreecrdtEngine[] = [];
  const openEngine = async (opts: { docId: string; name?: string }): Promise<TreecrdtEngine> =>
    trackConformanceEngine(await runner.openEngine(opts), engines);
  const persistentOpener = runner.openPersistentEngine;
  const openPersistentEngine =
    persistentOpener == null
      ? undefined
      : async (opts: { docId: string; name: string }): Promise<TreecrdtEngine> =>
          trackConformanceEngine(await persistentOpener(opts), engines);

  const engine = await openEngine({ docId, name: 'main' });
  try {
    await scenario.run({
      docId,
      engine,
      createEngine: openEngine,
      createPersistentEngine: openPersistentEngine,
      skip: (reason) => {
        if (!runner.skipUnsupported) {
          throw new Error(`${scenario.name}: ${reason} (pass skipUnsupported to skip it)`);
        }
        runner.skipUnsupported(reason);
      },
    });
  } finally {
    await closeTrackedConformanceEngines(engines);
    await runner.cleanup?.();
  }
}

export function treecrdtEngineConformanceScenarios(): TreecrdtEngineConformanceScenario[] {
  return [
    {
      name: 'local ops: insert/move/delete/payload + tree reads',
      run: scenarioLocalOpsBasic,
    },
    {
      name: 'local ops: insert with payload sets insert.kind.payload',
      run: scenarioLocalInsertWithPayload,
    },
    {
      name: 'local ops: materialization changes include writeId',
      run: scenarioLocalOpsMaterializationWriteId,
    },
    {
      name: 'append/appendMany: idempotent + headLamport monotonic',
      run: scenarioAppendIdempotentAndHeadLamportMonotonic,
    },
    {
      name: 'materialization events: structural batch',
      run: scenarioMaterializationEventStructuralBatch,
    },
    {
      name: 'materialization events: a listener follows lost and restored placement',
      run: scenarioMaterializationEventsReproduceTree,
    },
    {
      name: 'materialization events: payload coalescing',
      run: scenarioMaterializationEventPayloadCoalescing,
    },
    {
      name: 'materialization events: a late batch whose replay deletes and restores a node',
      run: scenarioLateBatchReplaysDeleteAndRestore,
    },
    {
      name: 'materialization events: defensive restore',
      run: scenarioMaterializationEventDefensiveRestore,
    },
    {
      name: 'materialization events: a batch reports the stored payload',
      run: scenarioMaterializationEventReportsStoredPayload,
    },
    {
      name: 'materialization events: a change names the parent the node ends up under',
      run: scenarioMaterializationEventReportsFinalParent,
    },
    {
      name: 'materialization events: a restored descendant names its final parent',
      run: scenarioMaterializationEventRestoredChild,
    },
    {
      name: 'local ops: a write under a deleted parent reports its restore',
      run: scenarioLocalWriteReportsRestoredParent,
    },
    {
      name: 'local ops: an insert of an existing node is placed and indexed like a move',
      run: scenarioLocalInsertOfExistingNode,
    },
    {
      name: 'tree: children slice pagination',
      run: scenarioChildrenSlicePagination,
    },
    {
      name: 'materialized tree: out-of-order ops rebuild correctly',
      run: scenarioOutOfOrderOpsRebuild,
    },
    {
      name: 'materialized tree: dump/children/meta + oprefs_children',
      run: scenarioMaterializedSmokeWithOpRefs,
    },
    {
      name: 'tree: get/root lazy Node navigation',
      run: scenarioTreeGetRootLazyNavigation,
    },
    {
      name: 'tree: node(id) reads without an existence check',
      run: scenarioTreeNodeHandle,
    },
    {
      name: 'tree: a handle kept across a delete stops reading the node',
      run: scenarioHandleKeptAcrossDelete,
    },
    {
      name: 'tree: read matches per-node reads',
      run: scenarioTreeReadMatchesNodeReads,
    },
    {
      name: 'tree: changedSince reports each changed node once',
      run: scenarioChangedSinceReportsChangedNodes,
    },
    {
      name: 'tree: changedSince pages under a fixed head',
      run: scenarioChangedSincePagesUnderFixedHead,
    },
    {
      name: 'tree: changedSince skips ops without visible changes',
      run: scenarioChangedSinceSkipsInvisibleOps,
    },
    {
      name: 'tree: changedSince resumes from a saved headSeq after reopening',
      run: scenarioChangedSinceResumesAfterReopen,
    },
    {
      name: 'tree: changedSince matches state diffs across replicas',
      run: scenarioChangedSinceMatchesStateDiff,
    },
    {
      name: 'onMaterializedDurable: resumes where it stopped after reopening',
      run: scenarioDurableResumesAfterReopen,
    },
    {
      name: 'onMaterializedDurable: delivers a failed change again',
      run: scenarioDurableRedeliversAfterFailure,
    },
    {
      name: 'onMaterializedDurable: idle waits for queued deliveries without retrying',
      run: scenarioDurableIdleDoesNotRetry,
    },
    {
      name: 'onMaterializedDurable: a new version resets and receives every node',
      run: scenarioDurableResetsForNewVersion,
    },
    {
      name: 'onMaterializedDurable: reports a node moved during a paged catch-up',
      run: scenarioDurableReportsNodeMovedWhilePaging,
    },
    {
      name: 'oprefs_all + ops.get: preserve order and reject missing refs',
      run: scenarioOpsGetPreservesOrderAndRejectsMissingRefs,
    },
    {
      name: 'oprefs_all: canonical ordering on lamport ties',
      run: scenarioOpRefsAllCanonicalOrderingOnLamportTies,
    },
    {
      name: 'oprefs_children: includes move + latest payload',
      run: scenarioOpRefsChildrenIncludesPayloadAfterMove,
    },
    {
      name: 'oprefs_children: canonical ordering on lamport ties',
      run: scenarioOpRefsChildrenCanonicalOrderingOnLamportTies,
    },
    {
      name: 'append/appendMany: rejects invalid delete knownState',
      run: scenarioRejectsInvalidDeleteKnownState,
    },
    {
      name: 'defensive delete: delete hides node; move restores it',
      run: scenarioDefensiveDeleteMoveRestores,
    },
    {
      name: 'defensive delete: insert under deleted parent restores it',
      run: scenarioDefensiveDeleteReactiveInsert,
    },
    {
      name: 'defensive delete: out-of-order child insert restores parent',
      run: scenarioDefensiveDeleteOutOfOrderChildInsert,
    },
    {
      name: 'defensive delete: a delete hides the subtree until the node is restored',
      run: scenarioDefensiveDeleteHidesSubtree,
    },
    {
      name: 'defensive delete: a hidden child can change placement without reappearing',
      run: scenarioHiddenPlacementStaysHidden,
    },
    {
      name: 'defensive delete: a late delete of a hidden node outlasts its parent restore',
      run: scenarioDefensiveDeleteLateDeleteOfHiddenNode,
    },
    {
      name: 'defensive delete: a late move that rejects a reviving move hides the node again',
      run: scenarioDefensiveDeleteLateMoveRejectsRevivingMove,
    },
    {
      name: 'sync auth: signed ops and defensive deletes converge (COSE+CWT)',
      run: scenarioSyncAuthSignedOps,
    },
    {
      name: 'sync auth: scoped token rejects filter(all)',
      run: scenarioSyncAuthScopedTokenRejectsAllFilter,
    },
    {
      name: 'sync auth: excluded root is not synced to scoped peer',
      run: scenarioSyncAuthExcludedRootNotSynced,
    },
    {
      name: 'sqlite runner: run binds parameters',
      run: scenarioSqliteRunnerRunBindsParameters,
    },
    {
      name: 'auth: sqlite subtree evaluator allow/deny/unknown',
      run: scenarioAuthSqliteSubtreeEvaluator,
    },
    {
      name: 'sync auth: pending_context ops use sqlite sidecar + reprocess',
      run: scenarioSyncAuthPendingContextSidecar,
    },
    {
      name: 'sync auth: restart relay re-serves signed ops using sqlite op-auth store',
      run: scenarioSyncAuthRestartRelayReServesSignedOps,
    },
    {
      name: 'persistence: materialized tree persists across reopen',
      run: scenarioPersistenceMaterializedTreeReopen,
    },
    {
      name: 'persistence: payload persists across reopen',
      run: scenarioPersistencePayloadReopen,
    },
  ];
}

function nodeIdFromInt(n: number): string {
  if (!Number.isInteger(n) || n < 0) throw new Error(`invalid node int: ${n}`);
  return n.toString(16).padStart(32, '0');
}

function replicaFromLabel(label: string): ReplicaId {
  const encoded = new TextEncoder().encode(label);
  if (encoded.length === 0) throw new Error('replica label must not be empty');
  const out = new Uint8Array(32);
  for (let i = 0; i < out.length; i += 1) out[i] = encoded[i % encoded.length]!;
  return out;
}

function assert(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message);
}

function assertEqual<T>(actual: T, expected: T, message: string): void {
  if (actual !== expected) {
    throw new Error(`${message}: expected ${String(expected)}, got ${String(actual)}`);
  }
}

function assertArrayEqual(actual: string[], expected: string[], message: string): void {
  if (actual.length !== expected.length) {
    throw new Error(
      `${message}: expected length ${expected.length}, got ${actual.length} (${JSON.stringify(actual)})`,
    );
  }
  for (let i = 0; i < actual.length; i++) {
    if (actual[i] !== expected[i]) {
      throw new Error(
        `${message}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`,
      );
    }
  }
}

function assertEventNodeRefsShape(ids: string[], message: string): void {
  for (const id of ids) {
    if (!/^[0-9a-f]{32}$/.test(id)) {
      throw new Error(`${message}: expected canonical NodeId hex, got ${JSON.stringify(id)}`);
    }
  }
}

function assertEventNodeRefsSortedUnique(ids: string[], message: string): void {
  assertEventNodeRefsShape(ids, message);
  const sorted = ids.slice().sort();
  for (let i = 0; i < ids.length; i += 1) {
    if (ids[i] !== sorted[i]) {
      throw new Error(`${message}: expected sorted ids, got ${JSON.stringify(ids)}`);
    }
    if (i > 0 && ids[i] === ids[i - 1]) {
      throw new Error(`${message}: expected unique ids, got duplicate ${ids[i]}`);
    }
  }
}

function assertEventNodeRefsContain(ids: string[], expected: string[], message: string): void {
  const set = new Set(ids);
  for (const id of expected) {
    if (!set.has(id)) {
      throw new Error(`${message}: expected ${JSON.stringify(id)} in ${JSON.stringify(ids)}`);
    }
  }
}

function materializationEventNodeRefs(event: MaterializationEvent): string[] {
  const ids = new Set<string>();
  for (const change of event.changes) {
    ids.add(change.node);
    if ('parentAfter' in change && change.parentAfter) ids.add(change.parentAfter);
    if ('parentBefore' in change && change.parentBefore) ids.add(change.parentBefore);
  }
  return [...ids].sort();
}

async function captureMaterializationEvents(
  engine: TreecrdtEngine,
  fn: () => Promise<void>,
): Promise<MaterializationEvent[]> {
  const events: MaterializationEvent[] = [];
  const unsubscribe = engine.onMaterialized((event) => events.push(event));
  try {
    await fn();
  } finally {
    unsubscribe();
  }
  return events;
}

function assertChangeSource(
  event: MaterializationEvent,
  node: string,
  op: Operation,
  label: string,
): void {
  const change = event.changes.find((change) => change.node === node);
  assert(change, `${label} change for node`);
  assert(change.source, `${label} source`);
  assert(change.source.operation, `${label} source operation`);
  assertEqual(change.source.operation.id.counter, op.meta.id.counter, `${label} source counter`);
  assertEqual(change.source.operation.lamport, op.meta.lamport, `${label} source lamport`);
  assertBytesEqual(
    change.source.operation.id.replica,
    replicaIdToBytes(op.meta.id.replica),
    `${label} source replica`,
  );
}

function assertBytesEqual(
  actual: Uint8Array | null,
  expected: Uint8Array | null,
  message: string,
): void {
  if (actual === null || expected === null) {
    if (actual !== expected)
      throw new Error(`${message}: expected ${String(expected)}, got ${String(actual)}`);
    return;
  }
  if (actual.length !== expected.length) {
    throw new Error(`${message}: expected length ${expected.length}, got ${actual.length}`);
  }
  for (let i = 0; i < actual.length; i++) {
    if (actual[i] !== expected[i]) throw new Error(`${message}: mismatch at byte ${i}`);
  }
}

function engineRunnerOrNull(engine: TreecrdtEngine): SqliteRunner | null {
  const candidate = (engine as any)?.runner as Partial<SqliteRunner> | undefined;
  if (!candidate) return null;
  if (typeof candidate.exec !== 'function') return null;
  if (typeof candidate.run !== 'function') return null;
  if (typeof candidate.getText !== 'function') return null;
  return candidate as SqliteRunner;
}

function orderKeyFromPosition(position: number): Uint8Array {
  if (!Number.isInteger(position) || position < 0) throw new Error(`invalid position: ${position}`);
  const n = position + 1;
  if (n > 0xffff) throw new Error(`position too large for u16 order key: ${position}`);
  const bytes = new Uint8Array(2);
  new DataView(bytes.buffer).setUint16(0, n, false);
  return bytes;
}

async function versionVectorBytes(replica: ReplicaId, frontier: number): Promise<Uint8Array> {
  const codec = await loadVersionVectorCodec();
  return codec.encodeVersionVector({
    entries: [{ replica: replicaIdToBytes(replica), frontier: BigInt(frontier), ranges: [] }],
  });
}

function makeInsertOp(opts: {
  replica: ReplicaId;
  counter: number;
  lamport: number;
  parent: string;
  node: string;
  orderKey: Uint8Array;
  payload?: Uint8Array;
}): Operation {
  return {
    meta: { id: { replica: opts.replica, counter: opts.counter }, lamport: opts.lamport },
    kind: {
      type: 'insert',
      parent: opts.parent,
      node: opts.node,
      orderKey: opts.orderKey,
      ...(opts.payload ? { payload: opts.payload } : {}),
    },
  };
}

function makeMoveOp(opts: {
  replica: ReplicaId;
  counter: number;
  lamport: number;
  node: string;
  newParent: string;
  orderKey: Uint8Array;
}): Operation {
  return {
    meta: { id: { replica: opts.replica, counter: opts.counter }, lamport: opts.lamport },
    kind: { type: 'move', node: opts.node, newParent: opts.newParent, orderKey: opts.orderKey },
  };
}

function makeDeleteOp(opts: {
  replica: ReplicaId;
  counter: number;
  lamport: number;
  node: string;
  knownState?: Uint8Array;
}): Operation {
  return {
    meta: {
      id: { replica: opts.replica, counter: opts.counter },
      lamport: opts.lamport,
      ...(opts.knownState ? { knownState: opts.knownState } : {}),
    },
    kind: { type: 'delete', node: opts.node },
  };
}

function makePayloadOp(opts: {
  replica: ReplicaId;
  counter: number;
  lamport: number;
  node: string;
  payload: Uint8Array | null;
}): Operation {
  return {
    meta: { id: { replica: opts.replica, counter: opts.counter }, lamport: opts.lamport },
    kind: { type: 'payload', node: opts.node, payload: opts.payload },
  };
}

async function scenarioLocalOpsBasic(ctx: TreecrdtEngineConformanceContext): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const a = nodeIdFromInt(1);
  const b = nodeIdFromInt(2);
  const payload = new TextEncoder().encode('hello');

  const op1 = await engine.local.insert(replica, root, a, { type: 'last' }, null);
  assertEqual(op1.kind.type, 'insert', 'op1.kind.type');
  if (op1.kind.type !== 'insert') throw new Error(`expected insert op, got ${op1.kind.type}`);
  assertEqual(op1.kind.parent, root, 'op1 insert parent');
  assertEqual(op1.kind.node, a, 'op1 insert node');

  const op2 = await engine.local.insert(replica, root, b, { type: 'last' }, null);
  assertEqual(op2.kind.type, 'insert', 'op2.kind.type');
  if (op2.kind.type !== 'insert') throw new Error(`expected insert op, got ${op2.kind.type}`);
  assertEqual(op2.kind.parent, root, 'op2 insert parent');
  assertEqual(op2.kind.node, b, 'op2 insert node');

  let children = (await engine.tree.root.children()).map((child) => child.id);
  assertArrayEqual(children, [a, b], 'children after inserts');

  const op3 = await engine.local.move(replica, b, root, { type: 'first' });
  assertEqual(op3.kind.type, 'move', 'op3.kind.type');
  if (op3.kind.type !== 'move') throw new Error(`expected move op, got ${op3.kind.type}`);
  assertEqual(op3.kind.node, b, 'op3 move node');
  assertEqual(op3.kind.newParent, root, 'op3 move newParent');

  children = (await engine.tree.root.children()).map((child) => child.id);
  assertArrayEqual(children, [b, a], 'children after move(first)');

  const op4 = await engine.local.delete(replica, a);
  assertEqual(op4.kind.type, 'delete', 'op4.kind.type');
  if (op4.kind.type !== 'delete') throw new Error(`expected delete op, got ${op4.kind.type}`);
  assertEqual(op4.kind.node, a, 'op4 delete node');

  children = (await engine.tree.root.children()).map((child) => child.id);
  assertArrayEqual(children, [b], 'children after delete');

  const op5 = await engine.local.payload(replica, b, payload);
  assertEqual(op5.kind.type, 'payload', 'op5.kind.type');
  if (op5.kind.type !== 'payload') throw new Error(`expected payload op, got ${op5.kind.type}`);
  assertEqual(op5.kind.node, b, 'op5 payload node');
  assertBytesEqual(op5.kind.payload, payload, 'op5 payload bytes');

  const allOps = await engine.ops.all();
  assertEqual(allOps.length, 5, 'engine.ops.all length');
  const last = allOps[allOps.length - 1]!;
  assertEqual(last.kind.type, 'payload', 'engine.ops.all last kind');
  if (last.kind.type !== 'payload') throw new Error(`expected payload op, got ${last.kind.type}`);
  assertBytesEqual(last.kind.payload, payload, 'engine.ops.all last payload bytes');

  const dump = await engine.tree.dump();
  const rowA = dump.find((r) => r.node === a);
  const rowB = dump.find((r) => r.node === b);
  assert(rowA, 'tree.dump should include deleted node row');
  assert(rowB, 'tree.dump should include live node row');
  assertEqual(rowA.tombstone, true, 'tree.dump tombstone for deleted node');
  assertEqual(rowB.tombstone, false, 'tree.dump tombstone for live node');

  const maxCounter = await engine.meta.replicaMaxCounter(replica);
  assertEqual(maxCounter, op5.meta.id.counter, 'meta.replicaMaxCounter');
}

async function scenarioLocalInsertWithPayload(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const a = nodeIdFromInt(1);
  const payload = new TextEncoder().encode('hello');

  const op = await engine.local.insert(replica, root, a, { type: 'last' }, payload);
  assertEqual(op.kind.type, 'insert', 'local insert kind');
  if (op.kind.type !== 'insert') throw new Error(`expected insert op, got ${op.kind.type}`);
  assertBytesEqual(op.kind.payload ?? null, payload, 'insert.kind.payload');

  const all = await engine.ops.all();
  assertEqual(all.length, 1, 'ops.all length');
  const first = all[0]!;
  assertEqual(first.kind.type, 'insert', 'ops.all first kind');
  if (first.kind.type !== 'insert') throw new Error(`expected insert op, got ${first.kind.type}`);
  assertBytesEqual(first.kind.payload ?? null, payload, 'ops.all insert payload');

  const parent = nodeIdFromInt(2);
  await engine.local.insert(replica, root, parent, { type: 'last' }, null);
  const events = await captureMaterializationEvents(engine, async () => {
    const reinsert = await engine.local.insert(replica, parent, a, { type: 'first' }, null);
    assert(reinsert.kind.type === 'insert', 're-insert kind');
    assertBytesEqual(reinsert.kind.payload ?? null, null, 're-insert op omits payload');
  });
  const change = events.flatMap((event) => event.changes).find((change) => change.node === a);
  assert(change?.kind === 'move', 'changing parent by re-insert reports a move');
  assertEqual(change.parentBefore, root, 're-insert refreshes the old parent');
  assertEqual(change.parentAfter, parent, 're-insert refreshes the new parent');
  assertBytesEqual(await engine.tree.node(a).payload(), payload, 're-insert retains the payload');
}

async function scenarioLocalOpsMaterializationWriteId(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const parent = nodeIdFromInt(41);
  const node = nodeIdFromInt(42);
  const boundNode = nodeIdFromInt(43);
  const payload = new TextEncoder().encode('payload-42');
  const nextPayload = new TextEncoder().encode('payload-43');

  await engine.local.insert(replica, root, parent, { type: 'last' }, null);

  const assertWriteIdEvent = (
    events: MaterializationEvent[],
    writeId: string,
    expectedRefs: string[],
    label: string,
  ) => {
    assertEqual(events.length, 1, `${label} should emit one materialization event`);
    for (const change of events[0]!.changes) {
      assertArrayEqual(change.source?.writeIds ?? [], [writeId], `${label} change writeIds`);
    }
    assertEventNodeRefsContain(
      materializationEventNodeRefs(events[0]!),
      expectedRefs,
      `${label} event refs`,
    );
  };

  let insertOp: Operation | undefined;
  const insertEvents = await captureMaterializationEvents(engine, async () => {
    insertOp = await engine.local.insert(replica, root, node, { type: 'last' }, null, {
      writeId: 'local-insert-42',
    });
  });
  assertWriteIdEvent(insertEvents, 'local-insert-42', [root, node], 'local insert');
  assertChangeSource(insertEvents[0]!, node, insertOp!, 'local insert');

  let moveOp: Operation | undefined;
  const moveEvents = await captureMaterializationEvents(engine, async () => {
    moveOp = await engine.local.move(
      replica,
      node,
      parent,
      { type: 'last' },
      { writeId: 'local-move-42' },
    );
  });
  assertWriteIdEvent(moveEvents, 'local-move-42', [root, parent, node], 'local move');
  assertChangeSource(moveEvents[0]!, node, moveOp!, 'local move');

  let payloadOp: Operation | undefined;
  const payloadEvents = await captureMaterializationEvents(engine, async () => {
    payloadOp = await engine.local.payload(replica, node, payload, { writeId: 'local-payload-42' });
  });
  assertWriteIdEvent(payloadEvents, 'local-payload-42', [node], 'local payload');
  assertChangeSource(payloadEvents[0]!, node, payloadOp!, 'local payload');

  let deleteOp: Operation | undefined;
  const deleteEvents = await captureMaterializationEvents(engine, async () => {
    deleteOp = await engine.local.delete(replica, node, { writeId: 'local-delete-42' });
  });
  assertWriteIdEvent(deleteEvents, 'local-delete-42', [parent, node], 'local delete');
  assertChangeSource(deleteEvents[0]!, node, deleteOp!, 'local delete');

  const boundLocal = engine.local.forReplica(replica, { writeId: 'bound-local-default-43' });
  let boundInsertOp: Operation | undefined;
  const boundInsertEvents = await captureMaterializationEvents(engine, async () => {
    boundInsertOp = await boundLocal.insert(root, boundNode, { type: 'last' }, nextPayload);
  });
  assertWriteIdEvent(
    boundInsertEvents,
    'bound-local-default-43',
    [root, boundNode],
    'bound local insert',
  );
  assertChangeSource(boundInsertEvents[0]!, boundNode, boundInsertOp!, 'bound local insert');
}

async function scenarioAppendIdempotentAndHeadLamportMonotonic(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = Uint8Array.of(99, ...replicaFromLabel('r1'), 99).subarray(1, -1);
  const root = nodeIdFromInt(0);
  const node = nodeIdFromInt(1);

  const insert = makeInsertOp({
    replica,
    counter: 1,
    lamport: 1,
    parent: root,
    node,
    orderKey: orderKeyFromPosition(0),
  });
  const payloadBytes = Uint8Array.from({ length: 8193 }, (_, i) => i % 256);
  const payload = makePayloadOp({
    replica,
    counter: 2,
    lamport: 7,
    node,
    payload: Uint8Array.of(99, ...payloadBytes, 99).subarray(1, -1),
  });
  const emptyInsert = makeInsertOp({
    replica,
    counter: 3,
    lamport: 8,
    parent: root,
    node: nodeIdFromInt(2),
    orderKey: Uint8Array.of(99, 0, 2, 99).subarray(1, -1),
    payload: new Uint8Array(),
  });

  await engine.ops.appendMany([insert]);
  await engine.ops.append(insert);
  assertBytesEqual(await (await engine.tree.get(node))!.payload(), null, 'insert without payload');
  const events = await captureMaterializationEvents(engine, () =>
    engine.ops.appendMany([emptyInsert, payload, insert, emptyInsert]),
  );

  const refs = await engine.opRefs.all();
  assertEqual(refs.length, 3, 'opRefs.all length after duplicate append');
  assertEqual(await engine.meta.headLamport(), 8, 'meta.headLamport after duplicate append');
  const stored = await engine.ops.get(refs);
  const storedInsert = stored.find((op) => op.meta.id.counter === 3)!;
  assert(storedInsert.kind.type === 'insert', 'batch insert kind');
  assertBytesEqual(storedInsert.meta.id.replica, replicaFromLabel('r1'), 'batch replica subview');
  assertBytesEqual(storedInsert.kind.orderKey, Uint8Array.of(0, 2), 'batch orderKey subview');
  const inserted = events
    .flatMap((event) => event.changes)
    .find((change) => change.kind === 'insert' && change.node === nodeIdFromInt(2));
  assert(inserted?.kind === 'insert', 'batch emits insert change');
  assertBytesEqual(inserted.payload, new Uint8Array(), 'insert event preserves empty payload');
  assertBytesEqual(
    await (await engine.tree.get(node))!.payload(),
    payloadBytes,
    'batch payload subview',
  );
  await engine.ops.appendMany([
    makePayloadOp({ replica, counter: 4, lamport: 9, node, payload: null }),
  ]);
  assertBytesEqual(await (await engine.tree.get(node))!.payload(), null, 'batch payload clear');
}

async function scenarioMaterializationEventStructuralBatch(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const parent = nodeIdFromInt(11);
  const child = nodeIdFromInt(12);

  const events = await captureMaterializationEvents(engine, () =>
    engine.ops.appendMany([
      makeInsertOp({
        replica,
        counter: 1,
        lamport: 1,
        parent: root,
        node: parent,
        orderKey: orderKeyFromPosition(0),
      }),
      makeInsertOp({
        replica,
        counter: 2,
        lamport: 2,
        parent,
        node: child,
        orderKey: orderKeyFromPosition(0),
      }),
    ]),
  );
  assertEqual(events.length, 1, 'appendMany structural should emit one materialization event');
  const refs = materializationEventNodeRefs(events[0]!);
  assertEventNodeRefsSortedUnique(refs, 'appendMany structural event node refs');
  assertEventNodeRefsContain(
    refs,
    [root, parent, child],
    'appendMany structural should include root+parent+child',
  );
}

async function scenarioMaterializationEventsReproduceTree(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const { engine } = ctx;
  const root = nodeIdFromInt(0);
  const x = nodeIdFromInt(1);
  const y = nodeIdFromInt(2);
  const replica = replicaFromLabel('author');
  const local = replicaFromLabel('local');
  const encoder = new TextEncoder();
  const at = (counter: number) => ({ replica, counter, lamport: counter });
  const orderKey = orderKeyFromPosition(0);
  const move = (counter: number, node: string, newParent: string) =>
    makeMoveOp({ ...at(counter), node, newParent, orderKey });

  // An empty listener keeps only placed, visible nodes. The tree is read solely for assertions.
  const view = new Map<string, { parent: string; payload: Uint8Array | null }>();
  let head = 0;
  const check = async (label: string, write: () => Promise<unknown>) => {
    const events = await captureMaterializationEvents(engine, async () => void (await write()));
    for (const event of events) {
      assert(event.headSeq > head, `${label}: event heads must increase`);
      head = event.headSeq;
      for (const change of event.changes) {
        const row = view.get(change.node);
        if (change.kind === 'delete') view.delete(change.node);
        else if (change.kind === 'insert' || change.kind === 'restore') {
          if (change.parentAfter === null) view.delete(change.node);
          else view.set(change.node, { parent: change.parentAfter, payload: change.payload });
        } else if (change.kind === 'move') {
          view.set(change.node, { parent: change.parentAfter, payload: row?.payload ?? null });
        } else if (row) row.payload = change.payload;
      }
    }
    const visible = (await engine.tree.dump()).filter(
      (row) => row.parent !== null && !row.tombstone,
    );
    assertArrayEqual(
      [...view.keys()].sort(),
      visible.map((row) => row.node).sort(),
      `${label}: placed nodes`,
    );
    for (const { node, parent } of visible) {
      const row = view.get(node)!;
      assertEqual(row.parent, parent, `${label}: parent of ${node}`);
      assertBytesEqual(
        row.payload,
        await engine.tree.node(node).payload(),
        `${label}: payload of ${node}`,
      );
    }
  };

  // At 5 X is placed under Y. The late move at 4 makes that edge a cycle, leaving X unplaced.
  const knownState = await versionVectorBytes(replica, 1);
  await check('first placement', () =>
    engine.ops.appendMany([
      makePayloadOp({ ...at(1), node: x, payload: encoder.encode('old') }),
      makeDeleteOp({ ...at(2), node: x, knownState }),
      makeInsertOp({ ...at(3), parent: root, node: y, orderKey }),
      move(5, x, y),
    ]),
  );
  const before = head;
  await check('lost placement', () => engine.ops.append(move(4, y, x)));
  if (engine.tree.changedSince) {
    const { nodes } = await readAllChangedSince(engine, before);
    assertArrayEqual(nodes.map((n) => n.node).sort(), [x, y], 'both edges changed during replay');
  }
  // Opening a new durable subscription reconstructs the listener from changedSince.
  if (engine.onMaterializedDurable) {
    const recovered: MaterializationEvent[] = [];
    const subscription = await engine.onMaterializedDurable(
      'detached',
      (event) => void recovered.push(event),
    );
    await subscription.close();
    assert(
      durableLog(recovered).includes(`delete:${x}`),
      'durable replay removes the detached node',
    );
  }
  await check('placed again', () => engine.ops.append(move(6, x, root)));

  const first = { type: 'first' } as const;
  await check('reinsert with bytes', () =>
    engine.local.insert(local, root, y, first, encoder.encode('new')),
  );
  await check('reinsert retaining bytes', () => engine.local.insert(local, x, y, first, null));
  await check('delete', () => engine.local.delete(local, y));
  await check('restore retaining bytes', () => engine.local.insert(local, root, y, first, null));
  await check('clear', () => engine.local.payload(local, y, null));
}

async function scenarioMaterializationEventPayloadCoalescing(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const node = nodeIdFromInt(21);

  await engine.ops.append(
    makeInsertOp({
      replica,
      counter: 1,
      lamport: 1,
      parent: root,
      node,
      orderKey: orderKeyFromPosition(0),
    }),
  );

  const events = await captureMaterializationEvents(engine, () =>
    engine.ops.appendMany([
      makePayloadOp({
        replica,
        counter: 2,
        lamport: 2,
        node,
        payload: new Uint8Array([1]),
      }),
      makePayloadOp({
        replica,
        counter: 3,
        lamport: 3,
        node,
        payload: new Uint8Array([2]),
      }),
    ]),
  );
  assertEqual(events.length, 1, 'appendMany payload coalescing should emit one event');
  const refs = materializationEventNodeRefs(events[0]!);
  assertEventNodeRefsSortedUnique(refs, 'appendMany coalesced event node refs');
  assertEventNodeRefsContain(refs, [node], 'appendMany event should include changed node');
  const payloadChanges = events[0]!.changes.filter(
    (change) => change.kind === 'payload' && change.node === node,
  );
  assertEqual(payloadChanges.length, 1, 'payload changes should be coalesced by node');
  if (payloadChanges[0]?.kind !== 'payload') {
    throw new Error('expected payload change');
  }
  assertBytesEqual(payloadChanges[0].payload, new Uint8Array([2]), 'payload change final bytes');
}

async function scenarioLateBatchReplaysDeleteAndRestore(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const a = ctx.engine;
  const b = await ctx.createEngine({ docId: ctx.docId, name: 'peer-b' });
  const rA = replicaFromLabel('rA');
  const rB = replicaFromLabel('rB');
  const encoder = new TextEncoder();
  const root = nodeIdFromInt(0);
  const node = nodeIdFromInt(33);

  await a.local.insert(rA, root, node, { type: 'last' }, null);
  await a.local.payload(rA, node, encoder.encode('a'));
  await b.ops.appendMany(await a.ops.all());
  // A deletes the node; B, unaware, writes a payload that restores it. B's ops arrive late, so A
  // replays its suffix: the delete, then the restore.
  await a.local.insert(rA, root, nodeIdFromInt(34), { type: 'last' }, null);
  await a.local.delete(rA, node);
  await b.local.insert(rB, root, nodeIdFromInt(35), { type: 'last' }, null);
  await b.local.payload(rB, node, encoder.encode('b'));
  const cursor = a.tree.changedSince ? (await readAllChangedSince(a, 0)).headSeq : 0;

  const events = await captureMaterializationEvents(a, async () => {
    await a.ops.appendMany(await b.ops.all());
  });
  const restored = await a.tree.get(node);
  assert(restored, 'the node is visible again');
  assertBytesEqual(await restored.payload(), encoder.encode('b'), 'the restoring payload wins');
  assert(
    events.some((event) =>
      event.changes.some((change) => change.kind === 'restore' && change.node === node),
    ),
    'the event reports the restore',
  );
  if (a.tree.changedSince) {
    const { nodes } = await readAllChangedSince(a, cursor);
    assert(
      nodes.some((n) => n.node === node && !n.tombstone),
      'changedSince lists the restored node',
    );
  }
}

async function scenarioMaterializationEventDefensiveRestore(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const a = ctx.engine;
  const b = await ctx.createEngine({ docId: ctx.docId, name: 'peer-b' });

  const root = nodeIdFromInt(0);
  const parent = nodeIdFromInt(31);
  const child = nodeIdFromInt(32);
  const rA = replicaFromLabel('rA');
  const rB = replicaFromLabel('rB');

  await b.local.insert(rB, root, parent, { type: 'last' }, null);
  await a.ops.appendMany(await b.ops.all());

  // A deletes B's parent without seeing B's child insertion.
  const childInsert = await b.local.insert(rB, parent, child, { type: 'last' }, null);
  const deletion = await a.local.delete(rA, parent);
  assert(
    deletion.meta.knownState && deletion.meta.knownState.length > 0,
    'local delete must emit knownState',
  );

  const deleteEvents = await captureMaterializationEvents(b, async () => {
    const ops = await a.ops.all();
    for (const op of ops) {
      if (op.meta.knownState) {
        op.meta.knownState = Uint8Array.of(99, ...op.meta.knownState, 99).subarray(1, -1);
      }
    }
    await b.ops.appendMany(ops);
  });
  const receivedDelete = (await b.ops.all()).find((op) => op.kind.type === 'delete');
  assert(receivedDelete, 'receiver must store the delete operation');
  assertBytesEqual(
    receivedDelete.meta.knownState ?? null,
    deletion.meta.knownState,
    'receiver must preserve exact delete knownState bytes',
  );
  // B had already published both nodes. The late delete loses to the unseen child.
  assertEqual(deleteEvents.length, 0, 'a defended delete leaves the published tree unchanged');
  assertArrayEqual(
    (await b.tree.root.children()).map((node) => node.id),
    [parent],
    'receiver preserves parent',
  );
  assertArrayEqual(
    (await b.tree.node(parent).children()).map((node) => node.id),
    [child],
    'receiver preserves unseen child',
  );

  const events = await captureMaterializationEvents(a, () => a.ops.appendMany([childInsert]));
  assertEqual(events.length, 1, 'defensive restore should emit one materialization event');
  const refs = materializationEventNodeRefs(events[0]!);

  assertEventNodeRefsSortedUnique(refs, 'appendMany defensive restore event node refs');
  assertEventNodeRefsContain(
    refs,
    [parent, child],
    'appendMany defensive restore should include restored parent+child',
  );
  assertArrayEqual(
    (await a.tree.root.children()).map((node) => node.id),
    [parent],
    'restored parent should be visible',
  );
  assertArrayEqual(
    (await a.tree.node(parent).children()).map((node) => node.id),
    [child],
    'child should remain visible',
  );
}

async function scenarioMaterializationEventReportsStoredPayload(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const rA = replicaFromLabel('rA');
  const rB = replicaFromLabel('rB');
  const encoder = new TextEncoder();
  const root = nodeIdFromInt(0);
  const node = nodeIdFromInt(90);
  const insert = (replica: ReplicaId, counter: number, lamport: number, payload?: string) =>
    makeInsertOp({
      replica,
      counter,
      lamport,
      parent: root,
      node,
      orderKey: orderKeyFromPosition(0),
      payload: payload === undefined ? undefined : encoder.encode(payload),
    });
  const edit = (counter: number, lamport: number, payload: string) =>
    makePayloadOp({ replica: rA, counter, lamport, node, payload: encoder.encode(payload) });
  // B deletes the node knowing only A's insert, so A's later edit revives it.
  const concurrentDelete = makeDeleteOp({
    replica: rB,
    counter: 1,
    lamport: 2,
    node,
    knownState: await versionVectorBytes(rA, 1),
  });
  const ownDelete = makeDeleteOp({
    replica: rA,
    counter: 3,
    lamport: 3,
    node,
    knownState: await versionVectorBytes(rA, 2),
  });

  /** Appends `batch` in one call to a new engine holding `history`. */
  const expectStoredPayloadReported = async (
    label: string,
    history: Operation[],
    batch: Operation[],
    expected: string,
  ) => {
    const engine = await ctx.createEngine({ docId: ctx.docId, name: label });
    if (history.length > 0) await engine.ops.appendMany(history);
    const since = engine.tree.changedSince ? (await readAllChangedSince(engine, 0)).headSeq : 0;
    const events = await captureMaterializationEvents(engine, () => engine.ops.appendMany(batch));
    const stored = await engine.tree.node(node).payload();
    assertBytesEqual(stored, encoder.encode(expected), `${label}: stored payload`);
    const reported = events
      .flatMap((event) => event.changes)
      .filter((change) => change.node === node && 'payload' in change)
      .pop();
    assert(reported && 'payload' in reported, `${label}: a change reports the node's payload`);
    assertBytesEqual(reported.payload, stored, `${label}: reported payload`);
    if (!engine.tree.changedSince) return;
    const { nodes } = await readAllChangedSince(engine, since, { payloads: true });
    const changed = nodes.find((n) => n.node === node);
    assert(changed, `${label}: changedSince lists the node`);
    assertBytesEqual(changed.payload ?? null, stored, `${label}: changedSince payload`);
  };

  await expectStoredPayloadReported(
    're-insert without bytes',
    [insert(rA, 1, 1, 'v1')],
    [insert(rA, 2, 2)],
    'v1',
  );
  await expectStoredPayloadReported(
    'delete and reviving edit',
    [insert(rA, 1, 1, 'v1')],
    [edit(2, 3, 'v2'), concurrentDelete],
    'v2',
  );
  await expectStoredPayloadReported(
    'first sync of that history',
    [],
    [insert(rA, 1, 1, 'v1'), concurrentDelete, edit(2, 3, 'v2')],
    'v2',
  );
  // Undoing a delete inserts the node again with its earlier payload.
  await expectStoredPayloadReported(
    'edit, delete and re-insert',
    [insert(rA, 1, 1, 'v1')],
    [edit(2, 2, 'v2'), ownDelete, insert(rA, 4, 4, 'v1')],
    'v1',
  );
  // The earlier edit survives a later insert without bytes.
  await expectStoredPayloadReported(
    'concurrent inserts of one id with a retained edit',
    [insert(rB, 1, 5)],
    [insert(rA, 1, 1, 'v1'), edit(2, 2, 'v2')],
    'v2',
  );
  // If the later insert supplied its own bytes, the late batch changes nothing.
  const engine = await ctx.createEngine({ docId: ctx.docId, name: 'concurrent inserts of one id' });
  await engine.ops.append(insert(rB, 1, 5, 'v3'));
  const since = engine.tree.changedSince ? (await readAllChangedSince(engine, 0)).headSeq : 0;
  const events = await captureMaterializationEvents(engine, () =>
    engine.ops.appendMany([insert(rA, 1, 1, 'v1'), edit(2, 2, 'v2')]),
  );
  assertBytesEqual(await engine.tree.node(node).payload(), encoder.encode('v3'), 'winning insert');
  assertEqual(
    events.flatMap((e) => e.changes).length,
    0,
    'losing inserts leave the event stream unchanged',
  );
  if (engine.tree.changedSince) {
    const { nodes } = await readAllChangedSince(engine, since);
    assertEqual(nodes.length, 0, 'unchanged rows keep their stamps');
  }
}

async function scenarioMaterializationEventReportsFinalParent(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const rA = replicaFromLabel('rA');
  const rB = replicaFromLabel('rB');
  const root = nodeIdFromInt(0);
  const from = nodeIdFromInt(91);
  const to = nodeIdFromInt(92);
  const node = nodeIdFromInt(93);
  const child = nodeIdFromInt(94);
  const insert = (counter: number, parent: string, inserted: string) =>
    makeInsertOp({
      replica: rA,
      counter,
      lamport: counter,
      parent,
      node: inserted,
      orderKey: orderKeyFromPosition(0),
    });
  const move = (counter: number, lamport: number, moved: string, newParent: string) =>
    makeMoveOp({
      replica: rA,
      counter,
      lamport,
      node: moved,
      newParent,
      orderKey: orderKeyFromPosition(0),
    });
  const tree = [
    insert(1, root, from),
    insert(2, root, to),
    insert(3, from, node),
    insert(4, node, child),
  ];
  // B deletes the node knowing all of A's ops so far, and A's later edit revives it.
  const deleted = [
    ...tree,
    makeDeleteOp({
      replica: rB,
      counter: 1,
      lamport: 5,
      node,
      knownState: await versionVectorBytes(rA, 4),
    }),
  ];
  const edit = makePayloadOp({
    replica: rA,
    counter: 5,
    lamport: 6,
    node,
    payload: Uint8Array.of(2),
  });

  /** Runs `write` on a new engine holding `history`, then applies its events in order. */
  const listen = async (
    label: string,
    history: Operation[],
    write: (engine: TreecrdtEngine) => Promise<unknown>,
  ) => {
    const engine = await ctx.createEngine({ docId: ctx.docId, name: label });
    await engine.ops.appendMany(history);
    const events = await captureMaterializationEvents(
      engine,
      async () => void (await write(engine)),
    );
    const changes = events.flatMap((event) => event.changes);
    const parents = new Map<string, string | null>();
    for (const change of changes) {
      if ('parentAfter' in change) parents.set(change.node, change.parentAfter ?? null);
    }
    for (const [id, parent] of parents) {
      const actual = await engine.tree.node(id).parent();
      if (!changes.some((ch) => ch.node === id && ch.kind === 'delete'))
        assertEqual(parent, actual?.id ?? null, `${label}: the listener's parent of ${id}`);
    }
    return { changes, parents };
  };

  const restoreThenMove = await listen('restore, then move', deleted, (engine) =>
    engine.ops.appendMany([edit, move(6, 7, node, to)]),
  );
  assertEqual(restoreThenMove.parents.get(node), to, 'restore, then move: the node is under to');

  // Moving `from` under its own grandchild would make a loop, so the move is refused.
  const refused = await listen('refused move', tree, (engine) =>
    engine.ops.appendMany([move(5, 5, from, child)]),
  );
  assertEqual(refused.changes.length, 0, 'a refused remote move has no effect');
  const refusedLocal = await listen('refused local move', tree, (engine) =>
    engine.local.move(replicaFromLabel('r-local'), from, child, { type: 'last' }),
  );
  assertEqual(refusedLocal.changes.length, 0, 'a refused local move has no effect');
  const unplaced = await listen('never placed', [], (engine) =>
    engine.ops.appendMany([move(1, 1, node, node), move(2, 2, root, child)]),
  );
  assertEqual(unplaced.changes.length, 0, 'refusals cannot create edges on unplaced nodes');

  const refusedInsert = await listen('refused insert', tree, (engine) =>
    engine.local.insert(rA, child, from, { type: 'first' }, Uint8Array.of(7)),
  );
  const written = refusedInsert.changes[0];
  assertEqual(refusedInsert.changes.length, 1, 'only a payload changed');
  assert(written?.kind === 'payload', 'the refused placement still wrote bytes');
  assertBytesEqual(written.payload, Uint8Array.of(7), 'refused insert payload');

  const direct = await listen(
    'late insert',
    [...tree, { ...edit, meta: { ...edit.meta, lamport: 7 } }],
    (engine) =>
      engine.ops.append(
        makeInsertOp({
          replica: rB,
          counter: 1,
          lamport: 6,
          node: from,
          parent: child,
          orderKey: orderKeyFromPosition(0),
        }),
      ),
  );
  assertEqual(direct.changes.length, 0, 'direct rewind must not resurrect a refused edge');
  // The restore must not take the parent that the refused move asked for.
  const restoreThenRefused = await listen('restore, then refused move', deleted, (engine) =>
    engine.ops.appendMany([edit, move(6, 7, node, child)]),
  );
  assertEqual(restoreThenRefused.parents.get(node), from, 'restore, then refused move');

  // B's delete knows A's moves but not C's edit of the child, so the node shows until the moves
  // arrive, late: one takes the child out of its subtree, the other takes the node to `to`.
  const lateMoves = await listen(
    'late moves hide the node',
    [
      ...tree,
      makePayloadOp({
        replica: replicaFromLabel('rC'),
        counter: 1,
        lamport: 5,
        node: child,
        payload: Uint8Array.of(3),
      }),
      makeDeleteOp({
        replica: rB,
        counter: 1,
        lamport: 8,
        node,
        knownState: await versionVectorBytes(rA, 6),
      }),
    ],
    (engine) => engine.ops.appendMany([move(5, 6, child, root), move(6, 7, node, to)]),
  );
  const deletion = lateMoves.changes.find((c) => c.kind === 'delete' && c.node === node);
  assert(deletion && deletion.kind === 'delete', 'late moves hide the node: a delete is reported');
  assertEqual(lateMoves.parents.get(node), to, 'late moves hide the node: the node moved to to');
  assertEqual(deletion.parentBefore, to, 'late moves hide the node: the delete names to');
}

function changesForNode(events: MaterializationEvent[], node: string) {
  return events.flatMap((event) => event.changes).filter((change) => change.node === node);
}

// A deletes a parent after observing the insert of its child.
async function deletedParentHistory(payload?: Uint8Array, deleteLamport = 3) {
  const replica = replicaFromLabel('rA');
  const [root, parent, child] = [0, 1, 2].map(nodeIdFromInt);
  const at = (counter: number, lamport = counter) => ({ replica, counter, lamport });
  const insert = (counter: number, under: string, node: string, bytes?: Uint8Array) =>
    makeInsertOp({
      ...at(counter),
      parent: under,
      node,
      orderKey: orderKeyFromPosition(counter),
      payload: bytes,
    });
  const remove = async (counter: number, node: string, lamport = counter) =>
    makeDeleteOp({
      ...at(counter, lamport),
      node,
      knownState: await versionVectorBytes(replica, counter - 1),
    });
  const history = [
    insert(1, root, parent),
    insert(2, parent, child, payload),
    await remove(3, parent, deleteLamport),
  ];
  return { root, parent, child, history, at, insert, remove };
}

async function scenarioMaterializationEventRestoredChild({
  engine,
}: TreecrdtEngineConformanceContext): Promise<void> {
  const { root, parent, child, history, at, insert, remove } = await deletedParentHistory(
    Uint8Array.of(1),
  );
  const other = nodeIdFromInt(3);
  await engine.ops.appendMany([...history, insert(4, root, other)]);

  // Reinserting the parent shows its child again, then the child moves away.
  const events = await captureMaterializationEvents(engine, () =>
    engine.ops.appendMany([
      insert(5, root, parent),
      makeMoveOp({ ...at(6), node: child, newParent: other, orderKey: orderKeyFromPosition(0) }),
    ]),
  );
  const moved = changesForNode(events, child);
  assert(
    moved.some((change) => change.kind === 'restore'),
    'the child is restored',
  );
  for (const change of moved) {
    assert('parentAfter' in change, 'the child is reported with its parent');
    assertEqual(change.parentAfter, other, `${change.kind} reports the final parent`);
  }

  // B edits the child unaware of the delete that hides it briefly within the batch.
  const payload = Uint8Array.of(2);
  const edits = await captureMaterializationEvents(engine, async () =>
    engine.ops.appendMany([
      await remove(7, other),
      makePayloadOp({
        replica: replicaFromLabel('rB'),
        counter: 1,
        lamport: 8,
        node: child,
        payload,
      }),
    ]),
  );
  const edit = changesForNode(edits, child).pop();
  assert(edit && 'payload' in edit, 'the edit of the child is reported');
  assertBytesEqual(edit.payload, payload, 'the edit reports the stored payload');
}

async function scenarioLocalWriteReportsRestoredParent(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const { engine } = ctx;
  const replica = replicaFromLabel('r-local-restore');
  const encoder = new TextEncoder();
  const root = nodeIdFromInt(0);
  // Restored by an insert under it, a move into it and a payload on its child, in that order.
  const parents = [nodeIdFromInt(80), nodeIdFromInt(81), nodeIdFromInt(82)];
  const child = nodeIdFromInt(83);
  const moved = nodeIdFromInt(84);
  for (const parent of parents) {
    await engine.local.insert(replica, root, parent, { type: 'last' }, encoder.encode(parent));
  }
  await engine.local.insert(replica, parents[2]!, child, { type: 'last' }, null);
  await engine.local.insert(replica, root, moved, { type: 'last' }, null);
  for (const parent of parents) await engine.local.delete(replica, parent);
  const cursor = engine.tree.changedSince ? (await readAllChangedSince(engine, 0)).headSeq : 0;
  const durable: MaterializationEvent[] = [];
  const subscription = await engine.onMaterializedDurable?.(
    'index',
    (event) => void durable.push(event),
  );
  durable.length = 0;

  // The deletes didn't know about these writes, so each restores its parent, as it does on peers.
  const events = await captureMaterializationEvents(engine, async () => {
    await engine.local.insert(replica, parents[0]!, nodeIdFromInt(85), { type: 'last' }, null);
    await engine.local.move(replica, moved, parents[1]!, { type: 'last' });
    await engine.local.payload(replica, child, Uint8Array.of(1));
  });
  await subscription?.settled();

  const delivered: [string, MaterializationEvent[]][] = [['onMaterialized', events]];
  if (subscription) delivered.push(['onMaterializedDurable', durable]);
  for (const [label, received] of delivered) {
    for (const parent of parents) {
      const changes = received.flatMap((event) => event.changes).filter((c) => c.node === parent);
      assertArrayEqual(
        changes.map((change) => change.kind),
        ['restore'],
        `${label} reports the restored parent`,
      );
      const change = changes[0]!;
      assertEqual('parentAfter' in change ? change.parentAfter : null, root, `${label} parent`);
      assertBytesEqual(
        'payload' in change ? change.payload : null,
        encoder.encode(parent),
        `${label} payload`,
      );
    }
  }
  if (engine.tree.changedSince) {
    const { nodes } = await readAllChangedSince(engine, cursor);
    for (const parent of parents) {
      assert(
        nodes.some((n) => n.node === parent && !n.tombstone),
        'changedSince lists the restored parent',
      );
    }
  }
}

// Writers that create one deterministic id can insert a node that already exists. The insert
// applies as a move, so the writer must place and index it as one.
async function scenarioLocalInsertOfExistingNode(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const { engine } = ctx;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const [p1, p2, node] = [1, 2, 3].map(nodeIdFromInt);
  const children = async (parent: string) =>
    (await engine.tree.node(parent).children()).map((child) => child.id);
  const indexedCounters = async (parent: string) =>
    (await engine.ops.get(await engine.opRefs.children(parent))).map((op) => op.meta.id.counter);

  await engine.local.insert(replica, root, p1, { type: 'last' }, null);
  await engine.local.insert(replica, root, p2, { type: 'last' }, null);
  await engine.local.insert(replica, p1, node, { type: 'last' }, null);
  const payload = await engine.local.payload(replica, node, new TextEncoder().encode('hi'));

  // 'last' must skip the node itself, which is already the last child.
  await engine.local.insert(replica, p1, node, { type: 'last' }, null);
  assertArrayEqual(await children(p1), [node], 'children(p1) after inserting its last child');
  assertEqual((await engine.ops.all()).length, 5, 'ops.all length');

  const insert = await engine.local.insert(replica, p2, node, { type: 'last' }, null);
  assertArrayEqual(await children(p1), [], 'children(p1) after inserting the node under p2');
  assertArrayEqual(await children(p2), [node], 'children(p2)');
  // Partial sync of p1 must see the node leave, and of p2 must find its payload.
  assert(
    (await indexedCounters(p1)).includes(insert.meta.id.counter),
    'opRefs.children(p1) includes the insert',
  );
  const p2Counters = await indexedCounters(p2);
  assert(p2Counters.includes(insert.meta.id.counter), 'opRefs.children(p2) includes the insert');
  assert(
    p2Counters.includes(payload.meta.id.counter),
    'opRefs.children(p2) includes the latest payload',
  );
}

async function scenarioChildrenSlicePagination(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const nodes = Array.from({ length: 10 }, (_, i) => nodeIdFromInt(i + 1));
  for (const node of nodes) {
    await engine.local.insert(replica, root, node, { type: 'last' }, null);
  }

  const all = (await engine.tree.root.children()).map((child) => child.id);
  assertArrayEqual(all, nodes, 'tree.children after inserts');

  const p1 = (await engine.tree.root.children({ length: 4 })).map((child) => child.id);
  assertArrayEqual(p1, nodes.slice(0, 4), 'children slice p1');

  const p2 = (await engine.tree.root.children({ index: 4, length: 4 })).map((child) => child.id);
  assertArrayEqual(p2, nodes.slice(4, 8), 'children slice p2');

  const p3 = (await engine.tree.root.children({ index: 8, length: 4 })).map((child) => child.id);
  assertArrayEqual(p3, nodes.slice(8, 10), 'children slice p3');

  const p4 = (await engine.tree.root.children({ index: 10, length: 4 })).map((child) => child.id);
  assertArrayEqual(p4, [], 'children slice past end');

  const tail = (await engine.tree.root.children({ index: 7 })).map((child) => child.id);
  assertArrayEqual(tail, nodes.slice(7), 'children slice index-only tail');

  const tombstoned = nodes[4]!;
  await engine.local.delete(replica, tombstoned);
  const live = nodes.filter((id) => id !== tombstoned);
  assertArrayEqual(
    (await engine.tree.root.children()).map((child) => child.id),
    live,
    'children excludes tombstone',
  );
  assertArrayEqual(
    (await engine.tree.root.children({ index: 3, length: 2 })).map((child) => child.id),
    live.slice(3, 5),
    'children slice skips tombstone',
  );

  let threw = false;
  try {
    await engine.tree.root.children({ index: -1 });
  } catch {
    threw = true;
  }
  assert(threw, 'children slice rejects negative index');
}

async function scenarioOutOfOrderOpsRebuild(ctx: TreecrdtEngineConformanceContext): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const n1 = nodeIdFromInt(1);
  const n2 = nodeIdFromInt(2);
  const n3 = nodeIdFromInt(3);

  // Append out-of-order lamports to force a rebuild path.
  await engine.ops.append(
    makeInsertOp({
      replica,
      counter: 1,
      lamport: 2,
      parent: root,
      node: n1,
      orderKey: orderKeyFromPosition(0),
    }),
  );
  await engine.ops.append(
    makeInsertOp({
      replica,
      counter: 2,
      lamport: 1,
      parent: root,
      node: n2,
      orderKey: orderKeyFromPosition(0),
    }),
  );

  const children = (await engine.tree.root.children()).map((child) => child.id);
  const sorted = [...children].sort();
  assertArrayEqual(sorted, [n1, n2].sort(), 'children after out-of-order inserts');
  assertEqual(await engine.tree.nodeCount(), 2, 'tree.nodeCount after out-of-order inserts');
  assertEqual(await engine.meta.headLamport(), 2, 'meta.headLamport after out-of-order inserts');

  // Rebuilt metadata must remain valid for subsequent local writes.
  await engine.local.insert(replica, root, n3, { type: 'last' }, null);
  const childrenAfterLocalWrite = (await engine.tree.root.children()).map((child) => child.id);
  assertArrayEqual(
    [...childrenAfterLocalWrite].sort(),
    [n1, n2, n3].sort(),
    'children after local write following rebuild',
  );
}

async function scenarioMaterializedSmokeWithOpRefs(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const n1 = nodeIdFromInt(1);
  const n2 = nodeIdFromInt(2);

  await engine.ops.append(
    makeInsertOp({
      replica,
      counter: 1,
      lamport: 1,
      parent: root,
      node: n1,
      orderKey: orderKeyFromPosition(0),
    }),
  );
  await engine.ops.append(
    makeInsertOp({
      replica,
      counter: 2,
      lamport: 2,
      parent: root,
      node: n2,
      orderKey: orderKeyFromPosition(0),
    }),
  );
  await engine.ops.append(
    makeMoveOp({
      replica,
      counter: 3,
      lamport: 3,
      node: n2,
      newParent: n1,
      orderKey: orderKeyFromPosition(0),
    }),
  );

  assertEqual(await engine.meta.headLamport(), 3, 'meta.headLamport');
  assertEqual(await engine.meta.replicaMaxCounter(replica), 3, 'meta.replicaMaxCounter');
  assertEqual(await engine.tree.nodeCount(), 2, 'tree.nodeCount');
  assertArrayEqual(
    (await engine.tree.root.children()).map((node) => node.id),
    [n1],
    'tree.children(root)',
  );
  assertArrayEqual(
    (await engine.tree.node(n1).children()).map((node) => node.id),
    [n2],
    'tree.children(n1)',
  );

  const dump = await engine.tree.dump();
  const byId = new Map(dump.map((row) => [row.node, row]));
  assertEqual(byId.get(root)?.parent ?? null, null, 'tree.dump root parent');
  assertEqual(byId.get(n1)?.parent ?? null, root, 'tree.dump n1 parent');
  assertEqual(byId.get(n2)?.parent ?? null, n1, 'tree.dump n2 parent');

  assertEqual((await engine.tree.root.parent())?.id ?? null, null, 'tree.parent(root)');
  assertEqual((await engine.tree.node(n1).parent())?.id ?? null, root, 'tree.parent(n1)');
  assertEqual((await engine.tree.node(n2).parent())?.id ?? null, n1, 'tree.parent(n2)');

  assertEqual((await engine.tree.get(root)) !== undefined, true, 'tree.exists(root)');
  assertEqual((await engine.tree.get(n1)) !== undefined, true, 'tree.exists(n1)');
  assertEqual((await engine.tree.get(n2)) !== undefined, true, 'tree.exists(n2)');
  assertEqual(
    (await engine.tree.get('deadbeefdeadbeefdeadbeefdeadbeef')) !== undefined,
    false,
    'tree.exists(non-existent)',
  );

  const refsRoot = await engine.opRefs.children(root);
  assertEqual(refsRoot.length, 3, 'opRefs.children(root) length');
  const opsRoot = await engine.ops.get(refsRoot);
  assertArrayEqual(
    opsRoot.map((op) => op.kind.type),
    ['insert', 'insert', 'move'],
    'opsByOpRefs(root) kinds',
  );

  const refsN1 = await engine.opRefs.children(n1);
  assertEqual(refsN1.length, 1, 'opRefs.children(n1) length');
  const opsN1 = await engine.ops.get(refsN1);
  assertArrayEqual(
    opsN1.map((op) => op.kind.type),
    ['move'],
    'opsByOpRefs(n1) kinds',
  );
}

async function scenarioTreeReadMatchesNodeReads(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  if (!engine.tree.read) return ctx.skip('engine has no tree.read');
  const replica = replicaFromLabel('r-read');
  const encoder = new TextEncoder();
  const root = nodeIdFromInt(0);
  const [a, b, c, d, e, f, gone] = [80, 81, 82, 83, 84, 85, 86].map(nodeIdFromInt);

  await engine.local.payload(replica, root, encoder.encode('root'));
  await engine.local.insert(replica, root, a, { type: 'last' }, encoder.encode('a'));
  await engine.local.insert(replica, root, b, { type: 'first' }, encoder.encode('b'));
  await engine.local.insert(replica, a, c, { type: 'last' }, encoder.encode('c'));
  await engine.local.insert(replica, a, d, { type: 'first' }, null);
  await engine.local.insert(replica, a, e, { type: 'after', after: d }, encoder.encode('e'));
  await engine.local.insert(replica, a, gone, { type: 'last' }, encoder.encode('gone'));
  await engine.local.insert(replica, b, f, { type: 'last' }, encoder.encode('f'));
  await engine.local.payload(replica, e, new Uint8Array());
  await engine.local.delete(replica, gone);
  // Leaves f under a deleted parent.
  await engine.local.delete(replica, b);

  // Also reads a by its decimal id, and an id that was never inserted.
  const ids = [root, a, String(parseInt(a, 16)), b, c, d, e, f, gone, nodeIdFromInt(89)];
  const { headSeq, nodes } = await engine.tree.read(ids, { children: { payloads: true } });
  if (engine.tree.changedSince) {
    const head = (await engine.tree.changedSince(0, { limit: 1 })).headSeq;
    assertEqual(headSeq, head, 'read reports the head changedSince reports');
  }
  /** Serializes a read with its bytes as hex, so reads compare by value. */
  const json = (node: unknown) =>
    JSON.stringify(node, function (this: Record<string, unknown>, key, value) {
      const raw = this[key];
      return raw instanceof Uint8Array ? bytesToHex(raw) : value;
    });
  for (const id of ids) {
    const handle = engine.tree.node(id);
    const parent = await handle.parent();
    const siblings = parent ? (await parent.children()).map((sibling) => sibling.id) : [];
    const children = await handle.children();
    const want =
      id === root || (await engine.tree.get(id))
        ? {
            id: handle.id,
            parent: parent?.id ?? null,
            index: parent ? siblings.indexOf(handle.id) : 0,
            payload: await handle.payload(),
            children: await Promise.all(
              children.map(async (child) => ({ id: child.id, payload: await child.payload() })),
            ),
          }
        : null;
    assertEqual(json(nodes[id] ?? null), json(want), `read(${id}) matches node(${id})'s reads`);
  }
  assert(
    (await engine.tree.read([a])).nodes[a]!.children.every((child) => !('payload' in child)),
    'children carry payloads only when requested',
  );
}

/** Reads every page of a `changedSince` read; all pages must share the first page's head. */
async function readAllChangedSince(
  engine: TreecrdtEngine,
  since: number,
  opts: { limit?: number; payloads?: boolean } = {},
): Promise<{ headSeq: number; nodes: TreecrdtChangedNode[] }> {
  const changedSince = engine.tree.changedSince!;
  let page = await changedSince(since, opts);
  const nodes = [...page.nodes];
  while (page.next) {
    const headSeq = page.headSeq;
    page = await changedSince(page.next, opts);
    assertEqual(page.headSeq, headSeq, 'changedSince pages share one headSeq');
    nodes.push(...page.nodes);
  }
  return { headSeq: page.headSeq, nodes };
}

async function scenarioChangedSinceReportsChangedNodes(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  if (!engine.tree.changedSince) return ctx.skip('engine has no tree.changedSince');
  const replica = replicaFromLabel('r-changed');
  const encoder = new TextEncoder();
  const root = nodeIdFromInt(0);
  const seed = nodeIdFromInt(1);
  const a = nodeIdFromInt(2);
  const b = nodeIdFromInt(3);
  const c = nodeIdFromInt(4);

  await engine.local.insert(replica, root, seed, { type: 'last' }, null);
  const start = (await readAllChangedSince(engine, 0)).headSeq;
  await engine.local.insert(replica, root, a, { type: 'last' }, encoder.encode('a1'));
  await engine.local.insert(replica, root, b, { type: 'last' }, null);
  await engine.local.payload(replica, a, encoder.encode('a2'));

  const first = await readAllChangedSince(engine, start, { payloads: true });
  assertArrayEqual(
    first.nodes.map((n) => n.node).sort(),
    [a, b],
    'each changed node is listed once',
  );
  const rowA = first.nodes.find((n) => n.node === a)!;
  assertEqual(rowA.parent, root, 'changed node parent');
  assertEqual(rowA.tombstone, false, 'changed node tombstone');
  assertBytesEqual(rowA.payload ?? null, encoder.encode('a2'), 'changed node latest payload');

  const idle = await readAllChangedSince(engine, first.headSeq);
  assertEqual(idle.nodes.length, 0, 'nothing changed after the returned headSeq');
  assertEqual(idle.headSeq, first.headSeq, 'headSeq is stable without writes');

  let threw = false;
  try {
    await engine.tree.changedSince(first.headSeq + 1);
  } catch {
    threw = true;
  }
  assert(threw, 'a since ahead of headSeq is rejected');

  await engine.local.insert(replica, a, c, { type: 'last' }, null);
  await engine.local.move(replica, b, a, { type: 'first' });
  await engine.local.delete(replica, c);
  const second = await readAllChangedSince(engine, first.headSeq);
  const byId = new Map(second.nodes.map((n) => [n.node, n]));
  assertEqual(byId.get(b)?.parent ?? null, a, 'moved node reports its new parent');
  assertEqual(byId.get(c)?.tombstone, true, 'deleted node is reported as a tombstone');
  assert(
    second.nodes.every((n) => n.payload === undefined),
    'payloads are omitted unless requested',
  );

  const full = await readAllChangedSince(engine, 0, { payloads: true });
  assertArrayEqual(
    full.nodes.map((n) => n.node).sort(),
    [root, seed, a, b, c],
    'a full read lists every materialized node',
  );
  assertEqual(
    full.nodes.find((n) => n.node === c)?.payload ?? null,
    null,
    'deleted nodes carry no payload',
  );
}

async function scenarioChangedSincePagesUnderFixedHead(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  if (!engine.tree.changedSince) return ctx.skip('engine has no tree.changedSince');
  const replica = replicaFromLabel('r-pages');
  const root = nodeIdFromInt(0);
  const seed = nodeIdFromInt(40);
  const nodes = [41, 42, 43, 44, 45].map(nodeIdFromInt);
  const late = nodeIdFromInt(50);

  await engine.local.insert(replica, root, seed, { type: 'last' }, null);
  const start = (await readAllChangedSince(engine, 0)).headSeq;
  for (const node of nodes) await engine.local.insert(replica, root, node, { type: 'last' }, null);

  let page = await engine.tree.changedSince(start, { limit: 2 });
  const headSeq = page.headSeq;
  assert(page.nodes.length <= 2, 'first page honours the limit');
  assert(page.next, 'a read with more changes than the limit has a continuation');
  const seen = page.nodes.map((n) => n.node);
  // Nodes written during paging may be reported now or deferred to the next read, never lost.
  const payload = new TextEncoder().encode('updated during paging');
  await engine.local.payload(replica, nodes[2]!, payload);
  await engine.local.delete(replica, nodes[3]!);
  await engine.local.insert(replica, root, late, { type: 'last' }, null);
  while (page.next) {
    page = await engine.tree.changedSince(page.next, { limit: 2 });
    assertEqual(page.headSeq, headSeq, 'writes during paging do not advance the read head');
    seen.push(...page.nodes.map((n) => n.node));
  }
  assertEqual(new Set(seen).size, seen.length, 'a paged read lists each node at most once');
  assert(
    seen.every((node) => node === late || nodes.includes(node)),
    'a paged read lists only nodes changed after since',
  );
  for (const node of [nodes[0]!, nodes[1]!, nodes[4]!]) {
    assert(seen.includes(node), `a paged read lists ${node}, which paging left unchanged`);
  }

  const next = await readAllChangedSince(engine, page.headSeq, { payloads: true });
  const nextById = new Map(next.nodes.map((n) => [n.node, n]));
  for (const node of [nodes[2]!, nodes[3]!, late]) {
    assert(nextById.has(node), `the next read lists ${node}, which changed during paging`);
  }
  assertBytesEqual(
    nextById.get(nodes[2]!)!.payload ?? null,
    payload,
    'the next read has the latest payload',
  );
  assertEqual(nextById.get(nodes[3]!)!.tombstone, true, 'the next read reports the deletion');

  const full = await readAllChangedSince(engine, 0, { limit: 3 });
  assertArrayEqual(
    full.nodes.map((n) => n.node).sort(),
    [root, seed, ...nodes, late].sort(),
    'a paged full read lists every node once',
  );
}

async function scenarioChangedSinceSkipsInvisibleOps(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  if (!engine.tree.changedSince) return ctx.skip('engine has no tree.changedSince');
  const local = replicaFromLabel('r-local');
  const remote = replicaFromLabel('r-remote');
  const encoder = new TextEncoder();
  const root = nodeIdFromInt(0);
  const node = nodeIdFromInt(60);

  await engine.local.insert(local, root, node, { type: 'last' }, encoder.encode('v1'));
  await engine.local.payload(local, node, encoder.encode('v2'));
  const before = await readAllChangedSince(engine, 0);

  // Older than the current winner: stored, but nothing visible changes.
  await engine.ops.append(
    makePayloadOp({
      replica: remote,
      counter: 1,
      lamport: 1,
      node,
      payload: encoder.encode('stale'),
    }),
  );
  const after = await readAllChangedSince(engine, before.headSeq);
  assertEqual(after.nodes.length, 0, 'an op that changes nothing visible reports no nodes');
  assert(after.headSeq > before.headSeq, 'headSeq still advances past the stored op');
}

async function scenarioChangedSinceResumesAfterReopen(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  if (!ctx.createPersistentEngine) return;
  const replica = replicaFromLabel('r-reopen');
  const encoder = new TextEncoder();
  const root = nodeIdFromInt(0);
  const read = nodeIdFromInt(70);
  const unread = nodeIdFromInt(71);

  const e1 = await ctx.createPersistentEngine({ docId: ctx.docId, name: 'db' });
  if (!e1.tree.changedSince) return ctx.skip('engine has no tree.changedSince');
  await e1.local.insert(replica, root, read, { type: 'last' }, null);
  await e1.local.insert(replica, root, unread, { type: 'last' }, encoder.encode('read'));
  const cursor = (await readAllChangedSince(e1, 0)).headSeq;
  await e1.local.payload(replica, unread, encoder.encode('unread'));
  await e1.close();

  const e2 = await ctx.createPersistentEngine({ docId: ctx.docId, name: 'db' });
  const after = await readAllChangedSince(e2, cursor, { payloads: true });
  assertArrayEqual(
    after.nodes.map((n) => n.node),
    [unread],
    'a reopened database reports only changes after the saved headSeq',
  );
  assertBytesEqual(
    after.nodes[0]!.payload ?? null,
    encoder.encode('unread'),
    'the reopened change has its latest payload',
  );
}

async function scenarioChangedSinceMatchesStateDiff(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const a = ctx.engine;
  if (!a.tree.changedSince) return ctx.skip('engine has no tree.changedSince');
  const b = await ctx.createEngine({ docId: ctx.docId, name: 'peer-b' });
  const replicas = new Map([
    [a, replicaFromLabel('rA')],
    [b, replicaFromLabel('rB')],
  ]);
  const encoder = new TextEncoder();
  const root = nodeIdFromInt(0);
  let nextNode = 100;
  // Deterministic xorshift32, so a failing round reproduces.
  let seed = 0x9e3779b9;
  const random = () => {
    seed ^= seed << 13;
    seed ^= seed >>> 17;
    seed ^= seed << 5;
    return (seed >>> 0) / 0x1_0000_0000;
  };
  const pick = <T>(items: T[]): T => items[Math.floor(random() * items.length)]!;
  const describe = (
    parent: string | null,
    orderKey: Uint8Array | null,
    tombstone: boolean,
    payload: Uint8Array | null | undefined,
  ) =>
    JSON.stringify([
      parent,
      orderKey && bytesToHex(orderKey),
      tombstone,
      payload ? bytesToHex(payload) : null,
    ]);

  /** Visible state per node, read without `changedSince`. */
  const snapshot = async (engine: TreecrdtEngine) => {
    const out = new Map<string, string>();
    for (const row of await engine.tree.dump()) {
      const payload = row.tombstone ? null : await engine.tree.node(row.node).payload();
      out.set(row.node, describe(row.parent, row.orderKey, row.tombstone, payload));
    }
    return out;
  };

  const step = async (engine: TreecrdtEngine) => {
    const replica = replicas.get(engine)!;
    const live = (await engine.tree.dump()).filter((row) => !row.tombstone).map((row) => row.node);
    const others = live.filter((node) => node !== root);
    const roll = random();
    if (roll < 0.4 || others.length < 2) {
      const node = nodeIdFromInt(nextNode++);
      await engine.local.insert(replica, pick(live), node, { type: 'last' }, encoder.encode(node));
    } else if (roll < 0.65) {
      await engine.local.payload(
        replica,
        pick(others),
        encoder.encode(`p${Math.floor(random() * 4)}`),
      );
    } else if (roll < 0.9) {
      // A move under the node itself or a descendant doesn't throw; it is stored, tree unchanged.
      await engine.local.move(replica, pick(others), pick(live), { type: 'first' });
    } else {
      await engine.local.delete(replica, pick(others));
    }
  };

  let cursor = (await readAllChangedSince(a, 0)).headSeq;
  let before = await snapshot(a);
  for (let round = 0; round < 10; round += 1) {
    for (let i = 0; i < 4; i += 1) {
      await step(a);
      await step(b);
    }
    // Whole-log exchanges deliver the peer's ops late and out of order relative to local writes.
    if (random() < 0.7) await a.ops.appendMany(await b.ops.all());
    if (random() < 0.5) await b.ops.appendMany(await a.ops.all());

    const read = await readAllChangedSince(a, cursor, {
      payloads: true,
      ...(random() < 0.5 ? { limit: 3 } : {}),
    });
    const after = await snapshot(a);
    const reported = new Map(read.nodes.map((n) => [n.node, n]));
    for (const node of new Set([...before.keys(), ...after.keys()])) {
      if (before.get(node) === after.get(node)) continue;
      assert(reported.has(node), `round ${round}: changedSince must report changed node ${node}`);
    }
    for (const [node, changed] of reported) {
      const expected = after.get(node);
      if (expected === undefined) {
        assert(changed.tombstone, `round ${round}: a node without a row is reported as gone`);
        continue;
      }
      assertEqual(
        describe(changed.parent, changed.orderKey, changed.tombstone, changed.payload),
        expected,
        `round ${round}: reported state of ${node}`,
      );
    }
    cursor = read.headSeq;
    before = after;
  }
}

/** Changes delivered to a durable listener, in order, as `kind:node`. */
function durableLog(events: MaterializationEvent[]): string[] {
  return events.flatMap((event) => event.changes.map((change) => `${change.kind}:${change.node}`));
}

async function scenarioDurableResumesAfterReopen(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  if (!ctx.createPersistentEngine) return;
  const replica = replicaFromLabel('r-durable');
  const encoder = new TextEncoder();
  const root = nodeIdFromInt(0);
  const live = nodeIdFromInt(80);
  const missed = nodeIdFromInt(81);

  const e1 = await ctx.createPersistentEngine({ docId: ctx.docId, name: 'db' });
  if (!e1.onMaterializedDurable) return ctx.skip('engine has no onMaterializedDurable');
  const first: MaterializationEvent[] = [];
  const s1 = await e1.onMaterializedDurable('index', (event) => void first.push(event));
  first.length = 0;
  await e1.local.insert(replica, root, live, { type: 'last' }, null);
  await s1.settled();
  assertArrayEqual(durableLog(first), [`insert:${live}`], 'a live event is delivered');
  await s1.close();
  await e1.local.insert(replica, root, missed, { type: 'last' }, encoder.encode('missed'));
  await e1.close();

  const e2 = await ctx.createPersistentEngine({ docId: ctx.docId, name: 'db' });
  const second: MaterializationEvent[] = [];
  await e2.onMaterializedDurable!('index', (event) => void second.push(event));
  assertArrayEqual(
    durableLog(second),
    [`insert:${missed}`],
    'reopening delivers only what the subscription missed',
  );
  const change = second[0]!.changes[0]!;
  assertBytesEqual(
    'payload' in change ? change.payload : null,
    encoder.encode('missed'),
    'a missed node is reported with its current payload',
  );
}

async function scenarioDurableRedeliversAfterFailure(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const { engine } = ctx;
  if (!engine.onMaterializedDurable) return ctx.skip('engine has no onMaterializedDurable');
  const replica = replicaFromLabel('r-durable');
  const root = nodeIdFromInt(0);
  const node = nodeIdFromInt(83);
  // A position of 0 reads every node, so start from a database that already has one.
  await engine.local.insert(replica, root, nodeIdFromInt(85), { type: 'last' }, null);

  const delivered: MaterializationEvent[] = [];
  const errors: unknown[] = [];
  let failing = false;
  const subscription = await engine.onMaterializedDurable(
    'index',
    (event) => {
      if (failing) throw new Error('listener failed');
      delivered.push(event);
    },
    { onError: (error) => errors.push(error) },
  );
  delivered.length = 0;

  failing = true;
  await engine.local.insert(replica, root, node, { type: 'last' }, null);
  const failure = await subscription.settled().then(
    () => null,
    (error) => error,
  );
  assert(failure, 'settled rejects while the listener fails');
  assertEqual(errors.length, 1, 'the failed event reaches onError');

  failing = false;
  await subscription.settled();
  assertArrayEqual(durableLog(delivered), [`insert:${node}`], 'the failed change is delivered');
}

async function scenarioDurableIdleDoesNotRetry(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const { engine } = ctx;
  if (!engine.onMaterializedDurable) return ctx.skip('engine has no onMaterializedDurable');
  const replica = replicaFromLabel('r-durable');
  const root = nodeIdFromInt(0);

  let calls = 0;
  let failing = false;
  const errors: unknown[] = [];
  const subscription = await engine.onMaterializedDurable(
    'index',
    async () => {
      if (!failing) return;
      // Fail after the write has resolved, so idle() has to wait for the delivery.
      await new Promise((resolve) => setTimeout(resolve, 0));
      calls += 1;
      throw new Error('listener failed');
    },
    { onError: (error) => errors.push(error) },
  );

  failing = true;
  await engine.local.insert(replica, root, nodeIdFromInt(86), { type: 'last' }, null);
  await subscription.idle();
  assertEqual(calls, 1, 'idle waits for the queued delivery');
  assertEqual(errors.length, 1, 'its failure reaches onError');

  await subscription.idle();
  assertEqual(calls, 1, 'idle does not deliver the failed change again');
}

async function scenarioDurableResetsForNewVersion(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const { engine } = ctx;
  if (!engine.onMaterializedDurable) return ctx.skip('engine has no onMaterializedDurable');
  const replica = replicaFromLabel('r-durable');
  const node = nodeIdFromInt(84);
  await engine.local.insert(replica, nodeIdFromInt(0), node, { type: 'last' }, null);

  let resets = 0;
  /** Subscribes, closes, and returns what the subscription received while opening. */
  const open = async (version: number): Promise<string[]> => {
    const events: MaterializationEvent[] = [];
    const subscription = await engine.onMaterializedDurable!(
      'index',
      (event) => void events.push(event),
      { version, reset: () => void (resets += 1) },
    );
    await subscription.close();
    return durableLog(events);
  };

  assert((await open(1)).includes(`insert:${node}`), 'a first subscription receives every node');
  assertEqual((await open(1)).length, 0, 'the same version keeps its position');
  assertEqual(resets, 1, 'only the first subscription resets');
  assert((await open(2)).includes(`insert:${node}`), 'a new version receives every node again');
  assertEqual(resets, 2, 'a new version resets');
}

async function scenarioDurableReportsNodeMovedWhilePaging(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const { engine } = ctx;
  if (!engine.onMaterializedDurable) return ctx.skip('engine has no onMaterializedDurable');
  const replica = replicaFromLabel('r-durable');
  const root = nodeIdFromInt(0);
  const parent = nodeIdFromInt(90);
  // Pages are read in node order, so the last node is still unread when the first page arrives.
  const moved = nodeIdFromInt(95);
  await engine.local.insert(replica, root, parent, { type: 'last' }, null);
  for (let i = 91; i <= 95; i += 1) {
    await engine.local.insert(replica, root, nodeIdFromInt(i), { type: 'last' }, null);
  }

  const events: MaterializationEvent[] = [];
  let movedDuringRead = false;
  await engine.onMaterializedDurable(
    'index',
    async (event) => {
      events.push(event);
      if (movedDuringRead) return;
      movedDuringRead = true;
      await engine.local.move(replica, moved, parent, { type: 'last' });
    },
    { limit: 2 },
  );

  const last = events
    .flatMap((event) => event.changes)
    .filter((change) => change.node === moved)
    .pop();
  assert(
    last?.kind === 'insert' && last.parentAfter === parent,
    'a node moved during a paged read is reported under its new parent',
  );
}

async function scenarioTreeNodeHandle(ctx: TreecrdtEngineConformanceContext): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r-node');
  const encoder = new TextEncoder();
  const root = nodeIdFromInt(0);
  const parent = nodeIdFromInt(90);
  const child = nodeIdFromInt(91);

  assertEqual(engine.tree.node('0').id, engine.tree.root.id, 'node(root alias) is the root');
  await engine.local.insert(replica, root, parent, { type: 'last' }, encoder.encode('parent'));
  await engine.local.insert(replica, parent, child, { type: 'last' }, encoder.encode('child'));

  const handle = engine.tree.node(parent);
  assertEqual(handle.id, parent, 'node(id) canonical id');
  assertBytesEqual(await handle.payload(), encoder.encode('parent'), 'node(id) payload');
  assertEqual((await handle.parent())?.id, root, 'node(id) parent');
  assertArrayEqual(
    (await handle.children()).map((n) => n.id),
    [child],
    'node(id) children',
  );

  // node(id) skips get()'s existence check, so its reads must hide what the tree hides.
  await engine.local.delete(replica, parent);
  const hiddenHandles = {
    'node(deleted)': engine.tree.node(parent),
    'node(missing)': engine.tree.node(nodeIdFromInt(92)),
  };
  for (const [label, hidden] of Object.entries(hiddenHandles)) {
    assertEqual(await hidden.payload(), null, `${label} has no payload`);
    assertEqual(await hidden.parent(), undefined, `${label} has no parent`);
    assertArrayEqual(
      (await hidden.children()).map((n) => n.id),
      [],
      `${label} has no children`,
    );
  }
}

async function scenarioHandleKeptAcrossDelete(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r-held');
  const root = nodeIdFromInt(0);
  const parent = nodeIdFromInt(93);
  const child = nodeIdFromInt(94);
  await engine.local.insert(replica, root, parent, { type: 'last' }, new TextEncoder().encode('p'));
  await engine.local.insert(replica, parent, child, { type: 'last' }, null);

  const held = await engine.tree.get(parent);
  assert(held, 'get(parent)');
  await engine.local.delete(replica, parent);

  // Only get() used to check visibility, so this handle kept reading the deleted node.
  assertEqual(await held.payload(), null, 'a held handle reads no payload after the delete');
  assertArrayEqual(
    (await held.children()).map((n) => n.id),
    [],
    'a held handle lists no children after the delete',
  );
}

async function scenarioTreeGetRootLazyNavigation(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const n1 = nodeIdFromInt(1);
  const n2 = nodeIdFromInt(2);
  const n3 = nodeIdFromInt(3);
  const missing = 'deadbeefdeadbeefdeadbeefdeadbeef';
  const payload = new TextEncoder().encode('lazy');

  assertEqual(await engine.tree.get(missing), undefined, 'tree.get(missing) is undefined');
  assertEqual(engine.tree.root.id, root, 'tree.root.id');
  const rootHandle = await engine.tree.get(root);
  assert(rootHandle, 'tree.get(root)');
  assertEqual(rootHandle.id, engine.tree.root.id, 'tree.get(root) canonical id');
  const rootAliasHandle = await engine.tree.get('0');
  assert(rootAliasHandle, 'tree.get(root alias)');
  assertEqual(rootAliasHandle.id, engine.tree.root.id, 'tree.get(root alias) canonical id');
  assertEqual(await engine.tree.root.parent(), undefined, 'tree.root.parent is undefined');

  const beforeInsert = await engine.tree.root.children();
  assertEqual(beforeInsert.length, 0, 'root.children empty before insert');

  await engine.local.insert(replica, root, n1, { type: 'last' }, payload);
  await engine.local.insert(replica, n1, n2, { type: 'last' }, null);

  const n1Handle = await engine.tree.get(n1);
  assert(n1Handle, 'tree.get(n1) after insert');
  const n1AliasHandle = await engine.tree.get('1');
  assert(n1AliasHandle, 'tree.get(n1 alias) after insert');
  assertEqual(n1AliasHandle.id, n1, 'tree.get(n1 alias) canonical id');
  assertBytesEqual(await n1Handle.payload(), payload, 'node.payload lazy read');

  const parent = await n1Handle.parent();
  assert(parent, 'node.parent after insert');
  assertEqual(parent.id, root, 'node.parent id is root');

  const children = await n1Handle.children();
  assertArrayEqual(
    children.map((child) => child.id),
    [n2],
    'node.children after insert',
  );

  // Handles stay lazy: delete then re-query reflects current state.
  await engine.local.delete(replica, n2);
  assertArrayEqual(
    (await n1Handle.children()).map((child) => child.id),
    [],
    'node.children reflects delete',
  );
  assertEqual(await engine.tree.get(n2), undefined, 'tree.get(deleted) is undefined');

  const rootKids = await engine.tree.root.children();
  assertArrayEqual(
    rootKids.map((child) => child.id),
    [n1],
    'tree.root.children after mutations',
  );

  await engine.local.insert(replica, n1, n3, { type: 'last' }, null);
  const n3Handle = await engine.tree.get(n3);
  assert(n3Handle, 'tree.get(n3) after insert');
  await engine.local.delete(replica, n1);
  assertEqual(await engine.tree.get(n1), undefined, 'tree.get(tombstoned parent) is undefined');
  assertEqual(await n3Handle.parent(), undefined, 'node.parent omits tombstoned parent');
}

async function scenarioOpsGetPreservesOrderAndRejectsMissingRefs(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);

  await engine.ops.appendMany([
    makeInsertOp({
      replica,
      counter: 1,
      lamport: 1,
      parent: root,
      node: nodeIdFromInt(11),
      orderKey: orderKeyFromPosition(0),
    }),
    makeInsertOp({
      replica,
      counter: 2,
      lamport: 2,
      parent: root,
      node: nodeIdFromInt(12),
      orderKey: orderKeyFromPosition(1),
    }),
  ]);

  const refs = await engine.opRefs.all();
  assertEqual(refs.length, 2, 'opRefs.all length for ops.get order check');

  const reversed = [refs[1]!, refs[0]!];
  const ops = await engine.ops.get(reversed);
  assertEqual(ops[0]?.meta.id.counter ?? -1, 2, 'ops.get preserves first requested opRef');
  assertEqual(ops[1]?.meta.id.counter ?? -1, 1, 'ops.get preserves second requested opRef');

  const missing = refs[0]!.slice();
  missing[0] ^= 0xff;

  let threw = false;
  try {
    await engine.ops.get([missing]);
  } catch {
    threw = true;
  }
  assert(threw, 'ops.get should throw for unknown opRef');
}

async function scenarioOpRefsAllCanonicalOrderingOnLamportTies(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const root = nodeIdFromInt(0);
  const replicaA = replicaFromLabel('a');
  const replicaZ = replicaFromLabel('z');

  await engine.ops.appendMany([
    makeInsertOp({
      replica: replicaZ,
      counter: 1,
      lamport: 5,
      parent: root,
      node: nodeIdFromInt(201),
      orderKey: orderKeyFromPosition(0),
    }),
    makeInsertOp({
      replica: replicaA,
      counter: 2,
      lamport: 5,
      parent: root,
      node: nodeIdFromInt(202),
      orderKey: orderKeyFromPosition(1),
    }),
    makeInsertOp({
      replica: replicaA,
      counter: 1,
      lamport: 5,
      parent: root,
      node: nodeIdFromInt(203),
      orderKey: orderKeyFromPosition(2),
    }),
  ]);

  const ordered = await engine.ops.get(await engine.opRefs.all());
  const keys = ordered.map((op) => `${bytesToHex(op.meta.id.replica)}:${op.meta.id.counter}`);
  assertArrayEqual(
    keys,
    [`${bytesToHex(replicaA)}:1`, `${bytesToHex(replicaA)}:2`, `${bytesToHex(replicaZ)}:1`],
    'opRefs.all canonical ordering on lamport ties',
  );
}

async function scenarioOpRefsChildrenIncludesPayloadAfterMove(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const p1 = nodeIdFromInt(1);
  const p2 = nodeIdFromInt(2);
  const child = nodeIdFromInt(3);

  await engine.local.insert(replica, root, p1, { type: 'last' }, null);
  await engine.local.insert(replica, root, p2, { type: 'last' }, null);
  await engine.local.insert(replica, p1, child, { type: 'last' }, null);
  await engine.local.payload(replica, child, new TextEncoder().encode('hi'));
  await engine.local.move(replica, child, p2, { type: 'last' });

  const refs = await engine.opRefs.children(p2);
  assertEqual(refs.length, 2, 'opRefs.children(p2) length');
  const ops = await engine.ops.get(refs);
  const kinds = new Set(ops.map((op) => op.kind.type));
  assert(kinds.has('move'), 'opRefs.children(p2) should include move op');
  assert(kinds.has('payload'), 'opRefs.children(p2) should include payload op');

  const payloadOp = ops.find((op) => op.kind.type === 'payload');
  assert(payloadOp, 'expected payload op in opsByOpRefs(p2)');
  if (!payloadOp || payloadOp.kind.type !== 'payload') throw new Error('expected payload op');
  assertEqual(
    new TextDecoder().decode(payloadOp.kind.payload ?? new Uint8Array()),
    'hi',
    'payload contents',
  );
}

async function scenarioOpRefsChildrenCanonicalOrderingOnLamportTies(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const root = nodeIdFromInt(0);
  const p1 = nodeIdFromInt(301);
  const p2 = nodeIdFromInt(302);
  const child = nodeIdFromInt(303);
  const replicaSeed = replicaFromLabel('seed');
  const replicaA = replicaFromLabel('a');
  const replicaZ = replicaFromLabel('z');

  await engine.ops.appendMany([
    makeInsertOp({
      replica: replicaSeed,
      counter: 1,
      lamport: 1,
      parent: root,
      node: p1,
      orderKey: orderKeyFromPosition(0),
    }),
    makeInsertOp({
      replica: replicaSeed,
      counter: 2,
      lamport: 2,
      parent: root,
      node: p2,
      orderKey: orderKeyFromPosition(1),
    }),
    makeInsertOp({
      replica: replicaSeed,
      counter: 3,
      lamport: 3,
      parent: p1,
      node: child,
      orderKey: orderKeyFromPosition(0),
    }),
    makePayloadOp({
      replica: replicaSeed,
      counter: 4,
      lamport: 4,
      node: child,
      payload: new Uint8Array([11]),
    }),
    makeMoveOp({
      replica: replicaZ,
      counter: 1,
      lamport: 5,
      node: child,
      newParent: p2,
      orderKey: orderKeyFromPosition(0),
    }),
    makeMoveOp({
      replica: replicaA,
      counter: 1,
      lamport: 5,
      node: child,
      newParent: p1,
      orderKey: orderKeyFromPosition(0),
    }),
  ]);

  const ops = await engine.ops.get(await engine.opRefs.children(p1));
  const moveReplicas = ops
    .filter((op) => op.kind.type === 'move')
    .map((op) => bytesToHex(op.meta.id.replica));
  assertArrayEqual(
    moveReplicas,
    [bytesToHex(replicaA), bytesToHex(replicaZ)],
    'opRefs.children canonical ordering on lamport ties',
  );
}

async function scenarioRejectsInvalidDeleteKnownState(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('rA');
  const root = nodeIdFromInt(0);
  const node = nodeIdFromInt(1);

  await engine.local.insert(replica, root, node, { type: 'last' }, null);
  const initialOpCount = (await engine.ops.all()).length;
  const invalidStates: { name: string; knownState?: Uint8Array }[] = [
    { name: 'missing' },
    { name: 'zero-length', knownState: new Uint8Array() },
    { name: 'JSON instead of v0', knownState: new TextEncoder().encode('{"entries":[]}') },
  ];
  const appenders: { name: string; run: (op: Operation) => Promise<void> }[] = [
    { name: 'append', run: (op) => engine.ops.append(op) },
    { name: 'appendMany', run: (op) => engine.ops.appendMany([op]) },
  ];
  let counter = 2;

  for (const invalid of invalidStates) {
    for (const appender of appenders) {
      const op = makeDeleteOp({
        replica,
        counter,
        lamport: counter,
        node,
        knownState: invalid.knownState,
      });
      counter += 1;

      let threw = false;
      try {
        await appender.run(op);
      } catch {
        threw = true;
      }
      const label = `${appender.name}(delete with ${invalid.name} knownState)`;
      assert(threw, `${label} should throw`);
      assertEqual(
        (await engine.ops.all()).length,
        initialOpCount,
        `${label} must not persist the op`,
      );
    }
  }
}

async function scenarioDefensiveDeleteMoveRestores(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const n1 = nodeIdFromInt(1);

  await engine.local.insert(replica, root, n1, { type: 'last' }, null);
  assertEqual((await engine.tree.get(n1)) !== undefined, true, 'tree.exists(n1) before delete');
  await engine.local.delete(replica, n1);
  assertArrayEqual(
    (await engine.tree.root.children()).map((node) => node.id),
    [],
    'children after delete',
  );
  assertEqual((await engine.tree.get(n1)) !== undefined, false, 'tree.exists(n1) after delete');

  await engine.local.move(replica, n1, root, { type: 'last' });
  assertArrayEqual(
    (await engine.tree.root.children()).map((node) => node.id),
    [n1],
    'children after move restores',
  );
}

async function scenarioDefensiveDeleteReactiveInsert(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const engine = ctx.engine;
  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const parent = nodeIdFromInt(1);
  const child = nodeIdFromInt(2);

  await engine.ops.append(
    makeInsertOp({
      replica,
      counter: 1,
      lamport: 1,
      parent: root,
      node: parent,
      orderKey: orderKeyFromPosition(0),
    }),
  );
  await engine.ops.append(
    makeDeleteOp({
      replica,
      counter: 2,
      lamport: 2,
      node: parent,
      knownState: await versionVectorBytes(replica, 1),
    }),
  );

  assertArrayEqual(
    (await engine.tree.root.children()).map((node) => node.id),
    [],
    'children after delete',
  );

  await engine.ops.append(
    makeInsertOp({
      replica,
      counter: 3,
      lamport: 3,
      parent,
      node: child,
      orderKey: orderKeyFromPosition(0),
    }),
  );

  assertArrayEqual(
    (await engine.tree.root.children()).map((node) => node.id),
    [parent],
    'parent restored after subtree insert',
  );
  assertArrayEqual(
    (await engine.tree.node(parent).children()).map((node) => node.id),
    [child],
    'child visible under restored parent',
  );
}

async function scenarioDefensiveDeleteOutOfOrderChildInsert({
  engine,
}: TreecrdtEngineConformanceContext): Promise<void> {
  const payload = Uint8Array.of(42);
  const { parent, child: sibling, history } = await deletedParentHistory(payload, 4);
  const child = nodeIdFromInt(3);
  for (const op of history) await engine.ops.append(op);

  assertArrayEqual(
    (await engine.tree.root.children()).map((node) => node.id),
    [],
    'parent hidden after delete',
  );
  assertEqual(await engine.tree.get(sibling), undefined, 'sibling hidden after delete');

  // The late insert revives the parent. Its sibling predates the replayed operations.
  const cursor = engine.tree.changedSince ? (await readAllChangedSince(engine, 0)).headSeq : 0;
  const events = await captureMaterializationEvents(engine, () =>
    engine.ops.append(
      makeInsertOp({
        replica: replicaFromLabel('rB'),
        counter: 1,
        lamport: 3,
        parent,
        node: child,
        orderKey: orderKeyFromPosition(3),
      }),
    ),
  );
  const changes = changesForNode(events, sibling);
  assertEqual(changes.length, 1, 'one sibling change');
  const restore = changes[0];
  assert(restore?.kind === 'restore', 'replay reports the restored sibling');
  assertBytesEqual(restore.payload, payload, 'restored sibling payload');
  if (engine.tree.changedSince) {
    const { nodes } = await readAllChangedSince(engine, cursor);
    assert(
      nodes.some((n) => n.node === sibling && !n.tombstone),
      'changedSince reports the restored sibling',
    );
  }

  assertArrayEqual(
    (await engine.tree.root.children()).map((node) => node.id),
    [parent],
    'parent restored after out-of-order child insert',
  );
  assertArrayEqual(
    (await engine.tree.node(parent).children()).map((node) => node.id),
    [sibling, child],
    'children visible under restored parent',
  );
  assertEqual(await engine.tree.nodeCount(), 3, 'nodeCount after restore');
}

async function scenarioHiddenPlacementStaysHidden({
  engine,
}: TreecrdtEngineConformanceContext): Promise<void> {
  const { root, child, history, at, insert, remove } = await deletedParentHistory();
  const other = nodeIdFromInt(3);
  await engine.ops.appendMany([...history, insert(4, root, other)]);
  assertEqual(await engine.tree.get(child), undefined, 'child starts hidden');

  // A listener must never see a visible child, but the hidden edge still needs a new stamp.
  const move = makeMoveOp({
    ...at(5),
    node: child,
    newParent: other,
    orderKey: orderKeyFromPosition(5),
  });
  for (const placement of [move, insert(7, other, child)]) {
    const before = engine.tree.changedSince ? (await readAllChangedSince(engine, 0)).headSeq : 0;
    const deletion = await remove(placement.meta.id.counter + 1, other);
    const events = await captureMaterializationEvents(engine, () =>
      engine.ops.appendMany([placement, deletion]),
    );
    const changes = changesForNode(events, child);
    assertEqual(changes.length, 1, 'one hidden child change');
    const change = changes[0];
    assert(change?.kind === 'delete', 'hidden child stays deleted');
    assertEqual(change.parentBefore, other, 'delete names the final parent');
    assertEqual(await engine.tree.get(child), undefined, 'child ends hidden');
    if (engine.tree.changedSince) {
      const { nodes } = await readAllChangedSince(engine, before);
      const row = nodes.find((n) => n.node === child);
      assert(row?.tombstone, 'changedSince reports the hidden child');
      assertEqual(row.parent, other, 'hidden child has its final parent');
      assertBytesEqual(
        row.orderKey,
        orderKeyFromPosition(placement.meta.id.counter),
        'hidden child has its final order',
      );
    }
  }
}

async function scenarioDefensiveDeleteLateDeleteOfHiddenNode({
  engine,
}: TreecrdtEngineConformanceContext): Promise<void> {
  const { root, parent, child, history, at } = await deletedParentHistory();
  const other = nodeIdFromInt(3);
  await engine.ops.appendMany([
    ...history,
    makeInsertOp({
      replica: replicaFromLabel('rC'),
      counter: 1,
      lamport: 5,
      parent: root,
      node: other,
      orderKey: orderKeyFromPosition(1),
    }),
  ]);

  // B's concurrent delete of the child arrives late, forcing a replay.
  await engine.ops.append(
    makeDeleteOp({
      replica: replicaFromLabel('rB'),
      counter: 1,
      lamport: 4,
      node: child,
      knownState: await versionVectorBytes(replicaFromLabel('rA'), 2),
    }),
  );
  await engine.ops.append(
    makeInsertOp({
      ...at(4, 6),
      parent: root,
      node: parent,
      orderKey: orderKeyFromPosition(0),
    }),
  );

  assertArrayEqual(
    (await engine.tree.root.children()).map((node) => node.id),
    [parent, other],
    'parent restored',
  );
  assertArrayEqual(
    (await engine.tree.node(parent).children()).map((node) => node.id),
    [],
    'child stays deleted',
  );
}

async function scenarioDefensiveDeleteHidesSubtree(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const a = ctx.engine;
  const b = await ctx.createEngine({ docId: ctx.docId, name: 'peer-b' });
  const replica = replicaFromLabel('r-subtree');
  const encoder = new TextEncoder();
  const root = nodeIdFromInt(0);
  const [parent, child, grandchild, deleted, deletedChild] = [60, 61, 62, 63, 64].map(
    nodeIdFromInt,
  );
  const subtree: [string, string][] = [
    [child, parent],
    [grandchild, child],
    [deleted, parent],
    [deletedChild, deleted],
  ];
  await a.local.insert(replica, root, parent, { type: 'last' }, encoder.encode(parent));
  for (const [node, under] of subtree) {
    await a.local.insert(replica, under, node, { type: 'last' }, encoder.encode(node));
  }
  // Deleted on its own, so restoring `parent` doesn't bring it back.
  await a.local.delete(replica, deleted);
  await b.ops.appendMany(await a.ops.all());
  const nodeCount = await a.tree.nodeCount();
  const cursor = a.tree.changedSince ? (await readAllChangedSince(a, 0)).headSeq : 0;

  const expectShown = async (engine: TreecrdtEngine, shown: string[], label: string) => {
    for (const [node, under] of subtree) {
      const visible = shown.includes(node);
      const handle = engine.tree.node(node);
      assertEqual((await engine.tree.get(node)) !== undefined, visible, `${label}: get`);
      assertBytesEqual(
        await handle.payload(),
        visible ? encoder.encode(node) : null,
        `${label}: payload`,
      );
      assertEqual((await handle.parent())?.id, visible ? under : undefined, `${label}: parent`);
    }
    assertArrayEqual(
      (await engine.tree.node(child).children()).map((node) => node.id),
      shown.includes(grandchild) ? [grandchild] : [],
      `${label}: children`,
    );
  };
  const kinds = (events: MaterializationEvent[], node: string) =>
    changesForNode(events, node).map((change) => change.kind);

  const hiddenDeleteEvents = await captureMaterializationEvents(a, async () => {
    await a.local.delete(replica, deletedChild);
  });
  assertArrayEqual(kinds(hiddenDeleteEvents, deletedChild), [], 'a delete of a hidden node');

  let deletion!: Operation;
  const deleteEvents = await captureMaterializationEvents(a, async () => {
    deletion = await a.local.delete(replica, parent);
  });
  await expectShown(a, [], 'after the delete');
  assertEqual(await a.tree.nodeCount(), nodeCount - 3, 'nodeCount after the delete');
  const peerDeleteEvents = await captureMaterializationEvents(b, async () => {
    await b.ops.appendMany(await a.ops.all());
  });
  await expectShown(b, [], 'peer after the delete');
  for (const [label, events] of [
    ['delete', deleteEvents],
    ['peer delete', peerDeleteEvents],
  ] as const) {
    for (const node of [child, grandchild]) {
      assertArrayEqual(kinds(events, node), ['delete'], `${label} reports the hidden node`);
    }
    assertArrayEqual(kinds(events, deletedChild), [], `${label} skips an already hidden node`);
  }
  // An op older than the delete arrives, so the peer replays the delete, which hides nothing new.
  const lateEvents = await captureMaterializationEvents(b, () =>
    b.ops.append(
      makeInsertOp({
        replica: replicaFromLabel('r-late'),
        counter: 1,
        lamport: deletion.meta.lamport - 1,
        parent: root,
        node: nodeIdFromInt(65),
        orderKey: orderKeyFromPosition(0),
      }),
    ),
  );
  for (const node of [child, grandchild]) {
    assertArrayEqual(kinds(lateEvents, node), [], 'a late op leaves the hidden subtree alone');
  }
  if (a.tree.changedSince) {
    const { nodes } = await readAllChangedSince(a, cursor);
    for (const node of [child, grandchild]) {
      assert(
        nodes.some((n) => n.node === node && n.tombstone),
        'changedSince lists the hidden node as deleted',
      );
    }
  }

  // A delete is undone by inserting the node again.
  const restoreEvents = await captureMaterializationEvents(a, async () => {
    await a.local.insert(replica, root, parent, { type: 'last' }, encoder.encode(parent));
  });
  await expectShown(a, [child, grandchild], 'after the restore');
  await b.ops.appendMany(await a.ops.all());
  await expectShown(b, [child, grandchild], 'peer after the restore');
  for (const node of [child, grandchild]) {
    const changes = changesForNode(restoreEvents, node);
    assertEqual(changes.length, 1, 'one change per restored node');
    const change = changes[0];
    assert(change?.kind === 'restore', 'restore reports the node shown again');
    assertBytesEqual(change.payload, encoder.encode(node), 'restore payload');
  }
  assertArrayEqual(kinds(restoreEvents, deleted), [], 'a node deleted on its own stays deleted');
}

async function scenarioDefensiveDeleteLateMoveRejectsRevivingMove(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const ordered = ctx.engine;
  const late = await ctx.createEngine({ docId: ctx.docId, name: 'peer-b' });
  const rA = replicaFromLabel('rA');
  const root = nodeIdFromInt(0);
  const g = nodeIdFromInt(1);
  const d = nodeIdFromInt(2);
  const t = nodeIdFromInt(3);
  const n = nodeIdFromInt(4);
  const key = orderKeyFromPosition(0);

  // ROOT -> g -> d -> t and ROOT -> n, then a delete of d that has seen d's subtree.
  const base = [
    makeInsertOp({ replica: rA, counter: 1, lamport: 1, parent: root, node: g, orderKey: key }),
    makeInsertOp({ replica: rA, counter: 2, lamport: 2, parent: g, node: d, orderKey: key }),
    makeInsertOp({ replica: rA, counter: 3, lamport: 3, parent: d, node: t, orderKey: key }),
    makeInsertOp({ replica: rA, counter: 4, lamport: 4, parent: root, node: n, orderKey: key }),
    makeDeleteOp({
      replica: rA,
      counter: 5,
      lamport: 5,
      node: d,
      knownState: await versionVectorBytes(rA, 4),
    }),
  ];
  // Moving g under n first turns moving n under t into a cycle, so that move must not revive d.
  const moveGUnderN = makeMoveOp({
    replica: replicaFromLabel('rB'),
    counter: 1,
    lamport: 6,
    node: g,
    newParent: n,
    orderKey: key,
  });
  const moveNUnderT = makeMoveOp({
    replica: replicaFromLabel('rC'),
    counter: 1,
    lamport: 7,
    node: n,
    newParent: t,
    orderKey: key,
  });

  await ordered.ops.appendMany(base);
  await ordered.ops.append(moveGUnderN);
  await ordered.ops.append(moveNUnderT);

  await late.ops.appendMany(base);
  await late.ops.append(moveNUnderT);
  assertArrayEqual(
    (await late.tree.node(g).children()).map((node) => node.id),
    [d],
    'moving n under t revives d',
  );
  const events = await captureMaterializationEvents(late, () => late.ops.append(moveGUnderN));

  const rows = async (engine: TreecrdtEngine) =>
    (await engine.tree.dump()).map((row) =>
      [row.node, row.parent, row.orderKey && bytesToHex(row.orderKey), row.tombstone].join(':'),
    );
  assertArrayEqual(
    (await ordered.tree.node(g).children()).map((node) => node.id),
    [],
    'd stays deleted in canonical order',
  );
  assertArrayEqual(await rows(late), await rows(ordered), 'late replica matches canonical order');
  assert(
    events.some((event) =>
      event.changes.some((change) => change.kind === 'delete' && change.node === d),
    ),
    'the late move reports d deleted again',
  );
}

async function scenarioPersistenceMaterializedTreeReopen(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  if (!ctx.createPersistentEngine) return;

  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const n1 = nodeIdFromInt(1);

  const e1 = await ctx.createPersistentEngine({ docId: ctx.docId, name: 'db' });
  await e1.local.insert(replica, root, n1, { type: 'last' }, null);
  assertArrayEqual(
    (await e1.tree.root.children()).map((node) => node.id),
    [n1],
    'children before close',
  );
  assertEqual(await e1.tree.nodeCount(), 1, 'nodeCount before close');
  await e1.close();

  const e2 = await ctx.createPersistentEngine({ docId: ctx.docId, name: 'db' });
  assertArrayEqual(
    (await e2.tree.root.children()).map((node) => node.id),
    [n1],
    'children after reopen',
  );
  assertEqual(await e2.tree.nodeCount(), 1, 'nodeCount after reopen');
}

async function scenarioPersistencePayloadReopen(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  if (!ctx.createPersistentEngine) return;

  const replica = replicaFromLabel('r1');
  const root = nodeIdFromInt(0);
  const n1 = nodeIdFromInt(1);

  const e1 = await ctx.createPersistentEngine({ docId: ctx.docId, name: 'db' });
  await e1.local.insert(replica, root, n1, { type: 'last' }, null);
  await e1.local.payload(replica, n1, new TextEncoder().encode('hello'));
  await e1.close();

  const e2 = await ctx.createPersistentEngine({ docId: ctx.docId, name: 'db' });
  assertArrayEqual(
    (await e2.tree.root.children()).map((node) => node.id),
    [n1],
    'children after reopen (payload)',
  );

  const payload = await e2.tree.node(n1).payload();
  assert(payload !== null, 'tree.getPayload should return payload for node with payload');
  assertEqual(
    new TextDecoder().decode(payload),
    'hello',
    'tree.getPayload returns correct value after reopen',
  );

  const refs = await e2.opRefs.children(root);
  assertEqual(refs.length, 2, 'opRefs.children length after reopen (payload)');
  const ops = await e2.ops.get(refs);
  const kinds = new Set(ops.map((op) => op.kind.type));
  assert(kinds.has('insert'), 'expected insert op after reopen');
  assert(kinds.has('payload'), 'expected payload op after reopen');
}

function makeCapabilityTokenV1(opts: {
  issuerPrivateKey: Uint8Array;
  subjectPublicKey: Uint8Array;
  docId: string;
}): Uint8Array {
  return issueTreecrdtCapabilityTokenV1({
    issuerPrivateKey: opts.issuerPrivateKey,
    subjectPublicKey: opts.subjectPublicKey,
    docId: opts.docId,
    actions: ['write_structure', 'write_payload', 'delete', 'tombstone'],
  });
}

function maxLamportFromOps(ops: Operation[]): number {
  return ops.reduce((max, op) => Math.max(max, op.meta.lamport), 0);
}

function createEngineSyncBackend(engine: TreecrdtEngine): FlushableSyncBackend<Operation> {
  return makeQueuedSyncBackend<Operation>({
    docId: engine.docId,
    initialMaxLamport: 0,
    maxLamportFromOps,
    listOpRefs: async (filter: Filter) => {
      if ('all' in filter) return engine.opRefs.all();
      return engine.opRefs.children(bytesToHex(filter.children.parent));
    },
    getOpsByOpRefs: async (opRefs: OpRef[]) => engine.ops.get(opRefs),
    applyOps: async (ops: Operation[]) => {
      await engine.ops.appendMany(ops);
    },
  });
}

async function findDepthBfs(opts: {
  engine: TreecrdtEngine;
  root: string;
  target: string;
}): Promise<number | null> {
  if (opts.root === opts.target) return 0;

  const seen = new Set<string>([opts.root]);
  const queue: Array<{ id: string; depth: number }> = [{ id: opts.root, depth: 0 }];

  while (queue.length > 0) {
    const cur = queue.shift();
    if (!cur) break;

    const handle =
      cur.id === opts.engine.tree.root.id
        ? opts.engine.tree.root
        : await opts.engine.tree.get(cur.id);
    const children = ((await handle?.children()) ?? []).map((child) => child.id);
    for (const child of children) {
      if (child === opts.target) return cur.depth + 1;
      if (seen.has(child)) continue;
      seen.add(child);
      queue.push({ id: child, depth: cur.depth + 1 });
    }
  }

  return null;
}

function createEngineScopeEvaluator(engine: TreecrdtEngine): TreecrdtScopeEvaluator {
  return async (opts) => {
    const rootHex = bytesToHex(opts.scope.root);
    const nodeHex = bytesToHex(opts.node);

    const depth = await findDepthBfs({ engine, root: rootHex, target: nodeHex });
    if (depth === null) return 'unknown';
    if (opts.scope.maxDepth !== undefined && depth > opts.scope.maxDepth) return 'deny';

    if (opts.scope.exclude && opts.scope.exclude.length > 0) {
      for (const ex of opts.scope.exclude) {
        const exHex = bytesToHex(ex);
        const exDepth = await findDepthBfs({ engine, root: exHex, target: nodeHex });
        if (exDepth !== null) return 'deny';
      }
    }

    return 'allow';
  };
}

function latestPayloadForNode(ops: Operation[], node: string): Uint8Array | null | undefined {
  let bestLamport = -1;
  let bestCounter = -1;
  let bestPayload: Uint8Array | null | undefined = undefined;

  for (const op of ops) {
    if (op.kind.type !== 'payload') continue;
    if (op.kind.node !== node) continue;
    const lamport = op.meta.lamport;
    const counter = Number(op.meta.id.counter);
    if (lamport > bestLamport || (lamport === bestLamport && counter > bestCounter)) {
      bestLamport = lamport;
      bestCounter = counter;
      bestPayload = op.kind.payload;
    }
  }

  return bestPayload;
}

async function scenarioSyncAuthSignedOps(ctx: TreecrdtEngineConformanceContext): Promise<void> {
  const docId = ctx.docId;
  const a = ctx.engine;
  const b = await ctx.createEngine({ docId, name: 'peer-b' });

  const issuerSk = randomEd25519SecretKey();
  const issuerPk = await getEd25519PublicKey(issuerSk);

  const aSk = randomEd25519SecretKey();
  const aPk = await getEd25519PublicKey(aSk);
  const bSk = randomEd25519SecretKey();
  const bPk = await getEd25519PublicKey(bSk);

  const root = nodeIdFromInt(0);
  const parent = nodeIdFromInt(1);
  const child = nodeIdFromInt(4);

  const tokenA = makeCapabilityTokenV1({
    issuerPrivateKey: issuerSk,
    subjectPublicKey: aPk,
    docId,
  });
  const tokenB = makeCapabilityTokenV1({
    issuerPrivateKey: issuerSk,
    subjectPublicKey: bPk,
    docId,
  });

  const sessionA = createTreecrdtAuthSession({
    docId,
    trust: { issuerPublicKeys: [issuerPk] },
    local: { privateKey: aSk, publicKey: aPk, capabilityTokens: [tokenA] },
    requireProofRef: true,
  });

  const sessionB = createTreecrdtAuthSession({
    docId,
    trust: { issuerPublicKeys: [issuerPk] },
    local: { privateKey: bSk, publicKey: bPk, capabilityTokens: [tokenB] },
    requireProofRef: true,
  });
  await Promise.all([sessionA.ready, sessionB.ready]);

  await a.local.insert(aPk, root, parent, { type: 'last' }, null, { authSession: sessionA });
  await b.local.insert(bPk, root, nodeIdFromInt(2), { type: 'last' }, null, {
    authSession: sessionB,
  });
  await b.local.insert(bPk, root, nodeIdFromInt(3), { type: 'last' }, null, {
    authSession: sessionB,
  });

  const backendA = createEngineSyncBackend(a);
  const backendB = createEngineSyncBackend(b);

  const { peerA, transportA, detach } = createInMemoryConnectedPeers({
    backendA,
    backendB,
    codec: treecrdtSyncV0ProtobufCodec,
    peerAOptions: { auth: sessionA.syncAuth },
    peerBOptions: { auth: sessionB.syncAuth, maxOpsPerBatch: 1 },
  });

  const syncAndAssertConverged = async () => {
    await peerA.syncOnce(
      transportA,
      { all: {} },
      { maxCodewords: 10_000, codewordsPerMessage: 256 },
    );
    await Promise.all([backendA.flush(), backendB.flush()]);
    await waitUntil(
      async () => {
        const [aRefs, bRefs] = await Promise.all([a.opRefs.all(), b.opRefs.all()]);
        const aSet = new Set(aRefs.map((r) => bytesToHex(r)));
        const bSet = new Set(bRefs.map((r) => bytesToHex(r)));
        if (aSet.size !== bSet.size) return false;
        return Array.from(aSet).every((r) => bSet.has(r));
      },
      {
        timeoutMs: 15_000,
        message: 'sync auth conformance: expected peers to converge',
      },
    );
  };

  try {
    await syncAndAssertConverged();

    // A deletes the parent without seeing B's concurrent child insertion.
    await b.local.insert(bPk, parent, child, { type: 'last' }, null, { authSession: sessionB });
    assertArrayEqual(
      (await a.tree.node(parent).children()).map((node) => node.id),
      [],
      'deleter has not seen the child',
    );
    let authorizedState: Uint8Array | undefined;
    const deletion = await a.local.delete(aPk, parent, {
      authSession: {
        authorizeLocalOps: async (ops) => {
          const state = ops[0]?.meta.knownState?.slice();
          const auth = await sessionA.authorizeLocalOps(ops);
          authorizedState = state;
          return auth;
        },
      },
    });
    assert(authorizedState, 'local delete must authorize its knownState before committing');
    assertBytesEqual(deletion.meta.knownState ?? null, authorizedState, 'authorized delete state');
    assert(
      !(await a.tree.root.children()).some((node) => node.id === parent),
      'delete initially hides parent',
    );

    await syncAndAssertConverged();

    for (const [name, engine] of [
      ['author', a],
      ['receiver', b],
    ] as const) {
      const storedDelete = (await engine.ops.all()).find((op) => op.kind.type === 'delete');
      assert(storedDelete, `${name} stores the signed delete`);
      assertBytesEqual(
        storedDelete.meta.knownState ?? null,
        authorizedState,
        `${name} preserves the authorized delete state`,
      );
      assert(
        (await engine.tree.root.children()).some((node) => node.id === parent),
        `${name} restores parent`,
      );
      assertArrayEqual(
        (await engine.tree.node(parent).children()).map((node) => node.id),
        [child],
        `${name} preserves unseen child`,
      );
    }
  } finally {
    detach();
  }
}

async function scenarioSyncAuthScopedTokenRejectsAllFilter(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const docId = ctx.docId;
  const a = ctx.engine;
  const b = await ctx.createEngine({ docId, name: 'peer-b' });

  const issuerSk = randomEd25519SecretKey();
  const issuerPk = await getEd25519PublicKey(issuerSk);

  const aSk = randomEd25519SecretKey();
  const aPk = await getEd25519PublicKey(aSk);
  const bSk = randomEd25519SecretKey();
  const bPk = await getEd25519PublicKey(bSk);

  const root = nodeIdFromInt(0);
  await a.local.insert(aPk, root, nodeIdFromInt(1), { type: 'last' }, null);
  await b.local.insert(bPk, root, nodeIdFromInt(2), { type: 'last' }, null);

  // Scoped tokens must not be allowed to use `filter(all)`; they should use `children(parent)` instead.
  const tokenA = issueTreecrdtCapabilityTokenV1({
    issuerPrivateKey: issuerSk,
    subjectPublicKey: aPk,
    docId,
    actions: ['write_structure', 'write_payload', 'delete', 'tombstone'],
    rootNodeId: root,
    maxDepth: 1,
  });
  const tokenB = makeCapabilityTokenV1({
    issuerPrivateKey: issuerSk,
    subjectPublicKey: bPk,
    docId,
  });

  const authA = createTreecrdtCoseCwtAuth({
    issuerPublicKeys: [issuerPk],
    localPrivateKey: aSk,
    localPublicKey: aPk,
    localCapabilityTokens: [tokenA],
    requireProofRef: true,
  });

  const authB = createTreecrdtCoseCwtAuth({
    issuerPublicKeys: [issuerPk],
    localPrivateKey: bSk,
    localPublicKey: bPk,
    localCapabilityTokens: [tokenB],
    requireProofRef: true,
  });

  const backendA = createEngineSyncBackend(a);
  const backendB = createEngineSyncBackend(b);

  const { peerA, transportA, detach } = createInMemoryConnectedPeers({
    backendA,
    backendB,
    codec: treecrdtSyncV0ProtobufCodec,
    peerAOptions: { auth: authA },
    peerBOptions: { auth: authB },
  });

  try {
    let threw = false;
    try {
      await peerA.syncOnce(
        transportA,
        { all: {} },
        { maxCodewords: 10_000, codewordsPerMessage: 256 },
      );
    } catch (err: any) {
      threw = true;
      const msg = String(err?.message ?? err ?? '');
      assert(/unauthorized/i.test(msg), `expected UNAUTHORIZED, got: ${msg}`);
    }
    assert(threw, 'expected syncOnce(all) to be rejected for scoped token');
  } finally {
    detach();
  }
}

async function scenarioSqliteRunnerRunBindsParameters(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const runner = engineRunnerOrNull(ctx.engine);
  if (!runner) return ctx.skip('engine has no SQLite runner');

  await runner.exec('CREATE TABLE run_params (i INTEGER, t TEXT, b BLOB, n)');
  await runner.run('INSERT INTO run_params (i, t, b, n) VALUES (?1, ?2, ?3, ?4)', [
    7,
    'text',
    new Uint8Array([1, 2, 255]),
    null,
  ]);
  assertEqual(
    await runner.getText('SELECT json_array(i, t, hex(b), typeof(n)) FROM run_params'),
    '[7,"text","0102FF","null"]',
    'run binds each parameter',
  );
}

async function scenarioAuthSqliteSubtreeEvaluator(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const runner = engineRunnerOrNull(ctx.engine);
  if (!runner) return;

  const docId = ctx.docId;
  const engine = ctx.engine;
  const evalScope = createTreecrdtSqliteSubtreeScopeEvaluator(runner);

  const root = nodeIdFromInt(0);
  const subtreeRoot = nodeIdFromInt(1);
  const child = nodeIdFromInt(2);
  const unrelated = nodeIdFromInt(3);

  // Missing node => unknown context.
  assertEqual(
    await evalScope({
      docId,
      node: nodeIdToBytes16(child),
      scope: { root: nodeIdToBytes16(subtreeRoot) },
    }),
    'unknown',
    'sqlite scope evaluator: missing node should be unknown',
  );

  // Insert child under subtreeRoot (root node itself need not exist as a row).
  await engine.ops.appendMany([
    makeInsertOp({
      replica: replicaFromLabel('r1'),
      counter: 1,
      lamport: 1,
      parent: subtreeRoot,
      node: child,
      orderKey: orderKeyFromPosition(0),
    }),
  ]);
  assertEqual(
    await evalScope({
      docId,
      node: nodeIdToBytes16(child),
      scope: { root: nodeIdToBytes16(subtreeRoot) },
    }),
    'allow',
    'sqlite scope evaluator: expected child to be within subtree',
  );

  // Insert unrelated node under ROOT; should be outside subtreeRoot.
  await engine.ops.appendMany([
    makeInsertOp({
      replica: replicaFromLabel('r1'),
      counter: 2,
      lamport: 2,
      parent: root,
      node: unrelated,
      orderKey: orderKeyFromPosition(0),
    }),
  ]);
  assertEqual(
    await evalScope({
      docId,
      node: nodeIdToBytes16(unrelated),
      scope: { root: nodeIdToBytes16(subtreeRoot) },
    }),
    'deny',
    'sqlite scope evaluator: expected unrelated node to be outside subtree',
  );
}

async function scenarioSyncAuthPendingContextSidecar(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const docId = ctx.docId;
  const a = ctx.engine;
  const b = await ctx.createEngine({ docId, name: 'peer-b' });

  const runnerB = engineRunnerOrNull(b);
  if (!runnerB) return;

  const pendingB = createPendingOpsStore({ runner: runnerB, docId });
  await pendingB.init();

  const issuerSk = randomEd25519SecretKey();
  const issuerPk = await getEd25519PublicKey(issuerSk);

  const aSk = randomEd25519SecretKey();
  const aPk = await getEd25519PublicKey(aSk);
  const bSk = randomEd25519SecretKey();
  const bPk = await getEd25519PublicKey(bSk);
  const aPkHex = bytesToHex(aPk);

  const subtreeRoot = nodeIdFromInt(1);
  const child = nodeIdFromInt(2);

  // A is scoped to a subtree; B is doc-wide. When B receives an op for an unknown node, it must fail closed
  // (pending_context) until the node's placement is known.
  const tokenA = issueTreecrdtCapabilityTokenV1({
    issuerPrivateKey: issuerSk,
    subjectPublicKey: aPk,
    docId,
    actions: ['write_structure', 'write_payload'],
    rootNodeId: subtreeRoot,
  });
  const tokenB = issueTreecrdtCapabilityTokenV1({
    issuerPrivateKey: issuerSk,
    subjectPublicKey: bPk,
    docId,
    actions: ['write_structure', 'write_payload'],
  });

  const authA = createTreecrdtCoseCwtAuth({
    issuerPublicKeys: [issuerPk],
    localPrivateKey: aSk,
    localPublicKey: aPk,
    localCapabilityTokens: [tokenA],
    requireProofRef: true,
  });

  const authB = createTreecrdtCoseCwtAuth({
    issuerPublicKeys: [issuerPk],
    localPrivateKey: bSk,
    localPublicKey: bPk,
    localCapabilityTokens: [tokenB],
    requireProofRef: true,
    scopeEvaluator: createTreecrdtSqliteSubtreeScopeEvaluator(runnerB),
  });

  const backendA = createEngineSyncBackend(a);

  const backendB: SyncBackend<Operation> = {
    ...createEngineSyncBackend(b),
    storePendingOps: pendingB.storePendingOps,
    listPendingOps: pendingB.listPendingOps,
    deletePendingOps: pendingB.deletePendingOps,
  };

  const { peerB, transportB, detach } = createInMemoryConnectedPeers({
    backendA,
    backendB,
    codec: treecrdtSyncV0ProtobufCodec,
    peerAOptions: { auth: authA, maxOpsPerBatch: 1 },
    peerBOptions: { auth: authB, maxOpsPerBatch: 1 },
  });

  try {
    // Exchange capabilities first (so B learns A's token for verifying A's ops).
    await peerB.syncOnce(
      transportB,
      { all: {} },
      { maxCodewords: 10_000, codewordsPerMessage: 256 },
    );

    // Payload arrives before insert => pending_context.
    await a.ops.appendMany([
      makePayloadOp({
        replica: aPk,
        counter: 1,
        lamport: 1,
        node: child,
        payload: new Uint8Array([1, 2, 3]),
      }),
    ]);

    await peerB.syncOnce(
      transportB,
      { all: {} },
      { maxCodewords: 10_000, codewordsPerMessage: 256 },
    );

    const pendingAfterPayload = await pendingB.listPendingOps();
    assertEqual(pendingAfterPayload.length, 1, 'expected payload op to be stored as pending');
    assertEqual(
      bytesToHex(pendingAfterPayload[0]!.op.meta.id.replica),
      aPkHex,
      'pending op replica',
    );
    assertEqual(pendingAfterPayload[0]!.op.meta.id.counter, 1, 'pending op counter');

    // Now insert arrives; should apply insert and then reprocess pending payload.
    await a.ops.appendMany([
      makeInsertOp({
        replica: aPk,
        counter: 2,
        lamport: 2,
        parent: subtreeRoot,
        node: child,
        orderKey: orderKeyFromPosition(0),
      }),
    ]);

    await peerB.syncOnce(
      transportB,
      { all: {} },
      { maxCodewords: 10_000, codewordsPerMessage: 256 },
    );

    const deadline = Date.now() + 2_000;
    while (true) {
      const ops = await b.ops.all();
      const hasPayload = ops.some(
        (o) => bytesToHex(o.meta.id.replica) === aPkHex && o.meta.id.counter === 1,
      );
      const hasInsert = ops.some(
        (o) => bytesToHex(o.meta.id.replica) === aPkHex && o.meta.id.counter === 2,
      );
      const pendingCount = (await pendingB.listPendingOps()).length;

      if (hasPayload && hasInsert && pendingCount === 0) break;
      if (Date.now() > deadline) {
        throw new Error(
          `expected insert+payload to apply and pending to drain (hasPayload=${hasPayload}, hasInsert=${hasInsert}, pending=${pendingCount})`,
        );
      }
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
  } finally {
    detach();
  }
}

async function scenarioSyncAuthRestartRelayReServesSignedOps(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  if (!ctx.createPersistentEngine) return;

  const docId = ctx.docId;
  const a = ctx.engine;

  const relay1 = await ctx.createPersistentEngine({ docId, name: 'relay' });
  const runnerRelay1 = engineRunnerOrNull(relay1);
  if (!runnerRelay1) return;
  const opAuthRelay1 = createOpAuthStore({ runner: runnerRelay1, docId });
  await opAuthRelay1.init();

  const issuerSk = randomEd25519SecretKey();
  const issuerPk = await getEd25519PublicKey(issuerSk);

  const aSk = randomEd25519SecretKey();
  const aPk = await getEd25519PublicKey(aSk);
  const bSk = randomEd25519SecretKey();
  const bPk = await getEd25519PublicKey(bSk);
  const cSk = randomEd25519SecretKey();
  const cPk = await getEd25519PublicKey(cSk);

  const tokenA = makeCapabilityTokenV1({
    issuerPrivateKey: issuerSk,
    subjectPublicKey: aPk,
    docId,
  });
  const tokenB = makeCapabilityTokenV1({
    issuerPrivateKey: issuerSk,
    subjectPublicKey: bPk,
    docId,
  });
  const tokenC = makeCapabilityTokenV1({
    issuerPrivateKey: issuerSk,
    subjectPublicKey: cPk,
    docId,
  });

  const authA = createTreecrdtCoseCwtAuth({
    issuerPublicKeys: [issuerPk],
    localPrivateKey: aSk,
    localPublicKey: aPk,
    localCapabilityTokens: [tokenA],
    requireProofRef: true,
  });

  const authRelay1 = createTreecrdtCoseCwtAuth({
    issuerPublicKeys: [issuerPk],
    localPrivateKey: bSk,
    localPublicKey: bPk,
    // Advertise tokenA so downstream peers can verify A's ops (A is offline after relay restart).
    localCapabilityTokens: [tokenB, tokenA],
    requireProofRef: true,
    opAuthStore: opAuthRelay1,
  });

  const root = nodeIdFromInt(0);
  const subtreeRoot = nodeIdFromInt(1);
  const child = nodeIdFromInt(2);
  await a.local.insert(aPk, root, subtreeRoot, { type: 'last' }, null);
  await a.local.insert(aPk, subtreeRoot, child, { type: 'last' }, null);

  const backendA = createEngineSyncBackend(a);
  const backendRelay1 = createEngineSyncBackend(relay1);

  const {
    peerB: peerRelay1,
    transportB: transportRelay1,
    detach: detach1,
  } = createInMemoryConnectedPeers({
    backendA,
    backendB: backendRelay1,
    codec: treecrdtSyncV0ProtobufCodec,
    peerAOptions: { auth: authA },
    peerBOptions: { auth: authRelay1 },
  });

  try {
    await peerRelay1.syncOnce(
      transportRelay1,
      { all: {} },
      { maxCodewords: 10_000, codewordsPerMessage: 256 },
    );
  } finally {
    detach1();
  }

  // Close and reopen the relay to simulate a restart.
  await relay1.close();

  const relay2 = await ctx.createPersistentEngine({ docId, name: 'relay' });
  const runnerRelay2 = engineRunnerOrNull(relay2);
  if (!runnerRelay2) return;
  const opAuthRelay2 = createOpAuthStore({ runner: runnerRelay2, docId });
  await opAuthRelay2.init();

  const authRelay2 = createTreecrdtCoseCwtAuth({
    issuerPublicKeys: [issuerPk],
    localPrivateKey: bSk,
    localPublicKey: bPk,
    localCapabilityTokens: [tokenB, tokenA],
    requireProofRef: true,
    opAuthStore: opAuthRelay2,
  });

  const authC = createTreecrdtCoseCwtAuth({
    issuerPublicKeys: [issuerPk],
    localPrivateKey: cSk,
    localPublicKey: cPk,
    localCapabilityTokens: [tokenC],
    requireProofRef: true,
  });

  const c = await ctx.createEngine({ docId, name: 'peer-c' });

  const backendRelay2 = createEngineSyncBackend(relay2);
  const backendC = createEngineSyncBackend(c);

  const {
    peerB: peerC,
    transportB: transportC,
    detach: detach2,
  } = createInMemoryConnectedPeers({
    backendA: backendRelay2,
    backendB: backendC,
    codec: treecrdtSyncV0ProtobufCodec,
    peerAOptions: { auth: authRelay2 },
    peerBOptions: { auth: authC },
  });

  try {
    await peerC.syncOnce(
      transportC,
      { all: {} },
      { maxCodewords: 10_000, codewordsPerMessage: 256 },
    );
  } finally {
    detach2();
  }

  assertArrayEqual(
    (await c.tree.root.children()).map((node) => node.id),
    [subtreeRoot],
    'receiver sees subtree root after relay restart',
  );
  assertArrayEqual(
    (await c.tree.node(subtreeRoot).children()).map((node) => node.id),
    [child],
    'receiver sees child under subtree after relay restart',
  );
}

async function scenarioSyncAuthExcludedRootNotSynced(
  ctx: TreecrdtEngineConformanceContext,
): Promise<void> {
  const docId = ctx.docId;
  const a = ctx.engine;
  const b = await ctx.createEngine({ docId, name: 'peer-b' });

  const issuerSk = randomEd25519SecretKey();
  const issuerPk = await getEd25519PublicKey(issuerSk);

  const aSk = randomEd25519SecretKey();
  const aPk = await getEd25519PublicKey(aSk);
  const bSk = randomEd25519SecretKey();
  const bPk = await getEd25519PublicKey(bSk);

  const root = nodeIdFromInt(0);
  const publicNode = nodeIdFromInt(1);
  const secretRoot = nodeIdFromInt(2);

  await a.local.insert(aPk, root, publicNode, { type: 'last' }, null);
  await a.local.insert(aPk, root, secretRoot, { type: 'last' }, null);
  await a.local.insert(aPk, secretRoot, nodeIdFromInt(3), { type: 'last' }, null);

  const tokenA = makeCapabilityTokenV1({
    issuerPrivateKey: issuerSk,
    subjectPublicKey: aPk,
    docId,
  });
  const tokenB = issueTreecrdtCapabilityTokenV1({
    issuerPrivateKey: issuerSk,
    subjectPublicKey: bPk,
    docId,
    actions: ['write_structure', 'write_payload', 'delete', 'tombstone'],
    rootNodeId: root,
    excludeNodeIds: [secretRoot],
  });

  const authA = createTreecrdtCoseCwtAuth({
    issuerPublicKeys: [issuerPk],
    localPrivateKey: aSk,
    localPublicKey: aPk,
    localCapabilityTokens: [tokenA],
    scopeEvaluator: createEngineScopeEvaluator(a),
    requireProofRef: true,
  });

  const authB = createTreecrdtCoseCwtAuth({
    issuerPublicKeys: [issuerPk],
    localPrivateKey: bSk,
    localPublicKey: bPk,
    localCapabilityTokens: [tokenB],
    requireProofRef: true,
  });

  const backendA = createEngineSyncBackend(a);
  const backendB = createEngineSyncBackend(b);

  const { peerA, peerB, transportA, transportB, detach } = createInMemoryConnectedPeers({
    backendA,
    backendB,
    codec: treecrdtSyncV0ProtobufCodec,
    peerAOptions: { auth: authA },
    peerBOptions: { auth: authB, maxOpsPerBatch: 1 },
  });

  try {
    // A pushes ops to B, but B's capability excludes `secretRoot`.
    await peerA.syncOnce(
      transportA,
      { all: {} },
      { maxCodewords: 10_000, codewordsPerMessage: 256 },
    );

    const bKids = (await b.tree.root.children()).map((node) => node.id);
    assertArrayEqual(bKids, [publicNode], 'scoped peer should only see public node');

    // B can still write to the allowed node and sync back using `children(root)`.
    const updated = new TextEncoder().encode('public-updated');
    await b.local.payload(bPk, publicNode, updated);
    // Sanity: the payload update must be discoverable under `children(root)`; otherwise scoped sync cannot propagate it.
    {
      const refs = await b.opRefs.children(root);
      const ops = await b.ops.get(refs);
      const latestLocal = latestPayloadForNode(ops, publicNode);
      assertBytesEqual(
        latestLocal ?? null,
        updated,
        'expected local payload to be discoverable under opRefs.children(root)',
      );
    }

    await peerB.syncOnce(
      transportB,
      { children: { parent: nodeIdToBytes16(root) } },
      { maxCodewords: 10_000, codewordsPerMessage: 256 },
    );

    // `syncOnce` does not guarantee the responder has fully applied the initiator's ops when using async backends
    // (e.g. wa-sqlite worker/OPFS). Poll briefly for the update to become visible.
    const expectedHex = bytesToHex(updated);
    const deadline = Date.now() + 2_000;
    while (true) {
      const ops = await a.ops.all();
      const latest = latestPayloadForNode(ops, publicNode);
      if (latest && bytesToHex(latest) === expectedHex) break;
      if (Date.now() > deadline) {
        assertBytesEqual(
          latest ?? null,
          updated,
          'expected payload update to propagate to full peer',
        );
      }
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
  } finally {
    detach();
  }
}
