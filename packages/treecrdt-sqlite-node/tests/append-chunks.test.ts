import { expect, test, vi } from 'vitest';
import Database from 'better-sqlite3';
import type { Operation } from '@treecrdt/interface';
import type { MaterializationEvent } from '@treecrdt/interface/engine';
import { createTreecrdtClient, loadTreecrdtExtension } from '../dist/index.js';

const replica = new Uint8Array(32).fill(1);
const root = '0'.repeat(32);
const a = '1'.repeat(32);
const b = '2'.repeat(32);
const payload = (counter: number, node: string): Operation => ({
  meta: { id: { replica, counter }, lamport: counter },
  kind: { type: 'payload', node, payload: Uint8Array.of(counter) },
});

async function open(maxBulkOps?: number) {
  const db = new Database(':memory:');
  loadTreecrdtExtension(db);
  const client = await createTreecrdtClient(db, { maxBulkOps });
  const events: MaterializationEvent[] = [];
  client.onMaterialized((event) => events.push(event));
  return { client, events };
}

async function checkInterleaving(
  intervene: (client: Awaited<ReturnType<typeof createTreecrdtClient>>) => Promise<unknown>,
) {
  const { client, events } = await open(1);
  try {
    await client.local.insert(replica, root, a, { type: 'last' }, null);
    await client.local.insert(replica, root, b, { type: 'last' }, null);
    const durable: MaterializationEvent[] = [];
    const subscribe = () =>
      client.onMaterializedDurable('index', (event) => void durable.push(event));
    const subscription = await subscribe();
    events.length = durable.length = 0;
    await Promise.all([
      client.ops.appendMany([payload(3, a), payload(5, b)], { writeId: 'batch' }),
      intervene(client),
    ]);
    await subscription.close();
    const batch = { writeIds: ['batch'] };
    const other = { writeIds: ['other'] };
    expect(events).toMatchObject([
      { headSeq: 3, changes: [{ node: a, payload: Uint8Array.of(3), source: batch }] },
      { headSeq: 4, changes: [{ node: a, payload: Uint8Array.of(4), source: other }] },
      { headSeq: 5, changes: [{ node: b, payload: Uint8Array.of(5), source: batch }] },
    ]);
    expect(durable).toEqual(events);

    // The durable subscriber saved 5. On resumption only the write made after close is due.
    durable.length = 0;
    await client.ops.append(payload(6, a));
    await subscribe();
    expect(durable).toMatchObject([
      { headSeq: 6, changes: [{ kind: 'insert', node: a, parentAfter: root }] },
    ]);
    const resumed = durable[0].changes[0];
    expect(resumed.kind === 'insert' && Array.from(resumed.payload!)).toEqual([6]);
  } finally {
    await client.close();
  }
}

test('appendMany delivers chunks around an intervening append', () =>
  checkInterleaving((client) => client.ops.append(payload(4, a), { writeId: 'other' })));

test('a local event cannot overtake the preceding committed remote chunk', () =>
  checkInterleaving((client) =>
    client.local.payload(replica, a, Uint8Array.of(4), { writeId: 'other' }),
  ));

test('queued statements keep the bytes supplied when they were submitted', async () => {
  const { client, events } = await open();
  try {
    const identity = replica.slice();
    const bytes = Uint8Array.of(1);
    const insert = client.local.insert(identity, root, a, { type: 'last' }, bytes);
    bytes[0] = 2;
    const local = client.local.payload(identity, a, bytes);
    bytes[0] = 3;
    const remote = client.ops.append({
      meta: { id: { replica: identity, counter: 3 }, lamport: 3 },
      kind: { type: 'payload', node: a, payload: bytes },
    });
    bytes[0] = 4;
    identity.fill(2);
    const [, written] = await Promise.all([insert, local, remote]);
    expect(written.meta.id.replica).toEqual(replica);
    expect(events.map((event) => event.changes[0])).toMatchObject([
      { payload: Uint8Array.of(1) },
      { payload: Uint8Array.of(2) },
      { payload: Uint8Array.of(3) },
    ]);
  } finally {
    await client.close();
  }
});

test.each(['SQLITE_ERROR', 'SQLITE_TOOBIG', 18])(
  'appendMany propagates %s without retrying',
  async (code) => {
    const { client, events } = await open();
    try {
      const error = Object.assign(new Error('append failed'), { code });
      const spy = vi.spyOn(client.runner, 'getText').mockImplementationOnce(() => {
        throw error;
      });
      await expect(client.ops.appendMany([payload(1, a), payload(2, b)])).rejects.toBe(error);
      expect(spy).toHaveBeenCalledTimes(1);
      expect(events).toEqual([]);
    } finally {
      await client.close();
    }
  },
);
