import { expect, test } from 'vitest';
import vm from 'node:vm';
import {
  runTreecrdtEngineConformanceScenario,
  treecrdtEngineConformanceScenarios,
} from '@treecrdt/engine-conformance';
import type { Operation } from '@treecrdt/interface';
import type { MaterializationEvent } from '@treecrdt/interface/engine';
import { createTreecrdtClient } from '../dist/index.node.js';

const root = '0'.repeat(32);
const replica = Uint8Array.from({ length: 32 }, (_, i) => (i === 31 ? 1 : 0));

function nodeIdFromInt(n: number): string {
  return n.toString(16).padStart(32, '0');
}

async function createWaEngine(opts: { docId: string }) {
  return await createTreecrdtClient({ docId: opts.docId });
}

test('createTreecrdtClient smoke: insert and read in Node', async () => {
  const client = await createWaEngine({ docId: 'wa-sqlite-node-smoke' });
  const node = nodeIdFromInt(1);

  try {
    await client.local.insert(replica, root, node, { type: 'last' }, null);
    expect(await client.tree.get(node)).toBeDefined();
    expect(await client.ops.all()).toHaveLength(1);
  } finally {
    await client.close();
  }
});

test('createTreecrdtClient accepts cross-realm typed array payloads in Node', async () => {
  const client = await createWaEngine({ docId: 'wa-sqlite-node-cross-realm-payload' });
  const payload = vm.runInNewContext('new Uint8Array([1, 2, 3])') as Uint8Array;

  try {
    await client.local.payload(replica, root, payload);
    expect(await client.tree.root.payload()).toEqual(Uint8Array.from([1, 2, 3]));
  } finally {
    await client.close();
  }
});

test('createTreecrdtClient rejects persistent storage on Node', async () => {
  await expect(
    createTreecrdtClient({ docId: 'wa-sqlite-node-persistent', persistent: true }),
  ).rejects.toThrow(/persistent storage is not supported on Node/);
});

test('createTreecrdtClient rejects cross-tab mode on Node', async () => {
  await expect(
    createTreecrdtClient({ docId: 'wa-sqlite-node-cross-tab', crossTab: true }),
  ).rejects.toThrow(/requires SharedWorker support/);
});

test('createTreecrdtClient rejects an empty docId', async () => {
  await expect(createTreecrdtClient({ docId: '' })).rejects.toThrow(/non-empty docId/);
});

test('appendMany reports each chunk when it commits', async () => {
  const client = await createWaEngine({ docId: 'wa-sqlite-node-append-chunks' });
  const events: MaterializationEvent[] = [];
  client.onMaterialized((event) => events.push(event));
  // One op more than a chunk holds. That op is invalid, so the second chunk fails.
  const inserts: Operation[] = Array.from({ length: 2500 }, (_, i) => ({
    meta: { id: { replica, counter: i + 1 }, lamport: i + 1 },
    kind: {
      type: 'insert',
      parent: root,
      node: nodeIdFromInt(i + 1),
      orderKey: Uint8Array.of(1 + (i >> 8), i & 0xff),
    },
  }));
  const deleteWithoutKnownState: Operation = {
    meta: { id: { replica, counter: 2501 }, lamport: 2501 },
    kind: { type: 'delete', node: nodeIdFromInt(1) },
  };

  try {
    await expect(
      client.ops.appendMany([...inserts, deleteWithoutKnownState], { writeId: 'large' }),
    ).rejects.toThrow();
    // The first chunk is in the database, so its changes are reported although the call failed.
    expect(events.map((event) => event.changes.length)).toEqual([2500]);
    expect(events[0].changes.every((change) => change.source?.writeIds?.[0] === 'large')).toBe(
      true,
    );
  } finally {
    await client.close();
  }
});

for (const scenario of treecrdtEngineConformanceScenarios()) {
  test(`wa-sqlite engine conformance (node, memory): ${scenario.name}`, async () => {
    await runTreecrdtEngineConformanceScenario(scenario, {
      docIdPrefix: 'treecrdt-wa-node-conformance',
      openEngine: ({ docId }) => createWaEngine({ docId }),
    });
  });
}
