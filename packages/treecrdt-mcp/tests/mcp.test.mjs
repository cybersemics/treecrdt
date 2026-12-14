import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { on, once } from 'node:events';
import test from 'node:test';

import {
  Client,
  InMemoryTransport,
  StreamableHTTPClientTransport,
} from '@modelcontextprotocol/client';
import { treecrdtSyncV0ProtobufCodec as codec } from '@treecrdt/sync-protocol/protobuf';
import WebSocket from 'ws';

import { McpServer } from '@modelcontextprotocol/server';
import { registerTreecrdtTools } from '../dist/index.js';

const postgresUrl = process.env.TREECRDT_POSTGRES_URL;
const root = '0'.repeat(32);
const headers = { Authorization: 'Bearer mcp-test' };

async function call(mcp, name, args = {}) {
  const result = await mcp.callTool({ name, arguments: args });
  assert.ok(!result.isError, result.content[0]?.text);
  return JSON.parse(result.content[0].text);
}

async function subscribe(port, docId) {
  const ws = new WebSocket(`ws://127.0.0.1:${port}/sync?docId=${docId}`, { headers });
  await once(ws, 'open');
  const ack = once(ws, 'message');
  ws.send(
    codec.encode({
      v: 0,
      docId,
      payload: { case: 'subscribe', value: { subscriptionId: 'live', filter: { all: {} } } },
    }),
  );
  assert.equal(codec.decode((await ack)[0]).payload.case, 'subscribeAck');
  return ws;
}

test(
  'HTTP MCP shares document access, persistence and peer notifications with sync',
  { skip: !postgresUrl, timeout: 30000 },
  async (t) => {
    const { startSyncServer } =
      await import('../../sync-protocol/server/postgres-node/dist/index.js');
    const { createTreecrdtPostgresClient, createPostgresNapiSyncBackendFactory } =
      await import('../../treecrdt-postgres-napi/dist/index.js');
    const docId = 'mcp-' + randomUUID();
    const options = {
      host: '127.0.0.1',
      port: 0,
      postgresUrl,
      backendModule: new URL('../../treecrdt-postgres-napi/dist/index.js', import.meta.url).href,
      docIdPattern: '^mcp-',
      authToken: 'mcp-test',
    };
    const db = await createTreecrdtPostgresClient(postgresUrl, { docId });
    t.after(async () => {
      await db.close();
      await createPostgresNapiSyncBackendFactory(postgresUrl).resetDocForTests(docId);
    });
    await db.opRefs.all(); // Establish this document before disabling document creation.
    const otherId = 'mcp-' + randomUUID();
    const other = await createTreecrdtPostgresClient(postgresUrl, { docId: otherId });
    t.after(async () => {
      await other.close();
      await createPostgresNapiSyncBackendFactory(postgresUrl).resetDocForTests(otherId);
    });
    await other.opRefs.all();
    const enabled = await startSyncServer({
      ...options,
      enableMcp: true,
      allowDocCreate: false,
      maxPayloadBytes: 8192,
    });
    t.after(() => enabled.close());
    const plain = await startSyncServer(options);
    t.after(() => plain.close());
    const base = `http://127.0.0.1:${enabled.port}/mcp`;
    const url = new URL(base);
    url.searchParams.set('docId', docId);
    assert.equal((await fetch(`http://127.0.0.1:${plain.port}/mcp?docId=${docId}`)).status, 404);
    assert.equal((await fetch(base)).status, 401);
    assert.equal((await fetch(base + '?docId=', { headers })).status, 400);
    assert.equal((await fetch(url)).status, 401);
    assert.equal((await fetch(base + '?docId=denied', { headers })).status, 400);
    assert.equal(
      (await fetch(url, { headers: { ...headers, Origin: 'https://other.invalid' } })).status,
      403,
    );

    assert.equal(
      (await fetch(url, { method: 'POST', headers, body: 'x'.repeat(8193) })).status,
      413,
    );
    const connect = async (target) => {
      const mcp = new Client({ name: 'test', version: '1' });
      await mcp.connect(new StreamableHTTPClientTransport(target, { requestInit: { headers } }));
      t.after(() => mcp.close());
      return mcp;
    };
    const mcp = await connect(url);
    assert.deepEqual((await mcp.listTools()).tools.map((tool) => tool.name).sort(), [
      'tree_edit',
      'tree_read_nodes',
      'tree_read_operations',
    ]);
    const dynamic = await connect(new URL(base));
    const { tools } = await dynamic.listTools();
    for (const tool of tools) assert.ok(tool.inputSchema.required.includes('docId'), tool.name);
    const insert = { type: 'insert', parent: 'root', payload: 'second document' };
    for (const target of [undefined, '', 'denied', docId + '-unknown']) {
      const result = await dynamic.callTool({
        name: 'tree_edit',
        arguments: { docId: target, edit: insert },
      });
      assert.equal(result.isError, true);
    }
    const mismatch = await mcp.callTool({
      name: 'tree_edit',
      arguments: { docId: otherId, edit: insert },
    });
    assert.equal(mismatch.isError, true);
    assert.deepEqual(await db.ops.all(), []);
    assert.deepEqual(await other.ops.all(), []);
    const edit = (value) => call(dynamic, 'tree_edit', { docId, edit: value });
    const local = await subscribe(enabled.port, docId);
    const remote = await subscribe(plain.port, docId);
    const updates = [local, remote].map(async (socket) => {
      for await (const [bytes] of on(socket, 'message', { signal: AbortSignal.timeout(5000) })) {
        const batch = codec.decode(bytes).payload;
        if (batch.case === 'opsBatch') return batch.value.ops;
      }
    });
    const [a, otherNode] = await Promise.all([
      edit({ type: 'insert', parent: 'root', payload: 'A' }),
      call(dynamic, 'tree_edit', { docId: otherId, edit: insert }),
    ]);
    for (const ops of await Promise.all(updates)) assert.equal(ops[0].kind.node, a.node);
    const [firstTree, secondTree] = await Promise.all(
      [docId, otherId].map((id) => call(dynamic, 'tree_read_nodes', { docId: id })),
    );
    assert.deepEqual(firstTree.nodes[0].children, [a.node]);
    assert.deepEqual(secondTree.nodes[0].children, [otherNode.node]);
    const history = await call(dynamic, 'tree_read_operations', { docId: otherId });
    assert.deepEqual(
      history.operations.map((op) => op.node),
      [otherNode.node],
    );
    local.close();
    remote.close();
    const [b, c] = await Promise.all([
      edit({
        type: 'insert',
        parent: 'root',
        placement: { type: 'first' },
        payload: { base64: '/w==' },
      }),
      edit({ type: 'insert', parent: 'root', placement: { type: 'after', after: a.node } }),
    ]);
    assert.notEqual(b.counter, c.counter);
    const first = await call(mcp, 'tree_read_nodes', { limit: 1 });
    assert.deepEqual(first.nodes[0], { id: root, parent: null, children: [b.node], nextOffset: 1 });
    assert.deepEqual(
      (await call(mcp, 'tree_read_nodes', { offset: first.nodes[0].nextOffset })).nodes[0].children,
      [a.node, c.node],
    );

    await db.local.forReplica(new Uint8Array(32).fill(5)).payload(a.node, Buffer.from('from peer'));
    assert.deepEqual(
      (await call(mcp, 'tree_read_nodes', { ids: [a.node, b.node], payloads: true })).nodes.map(
        (n) => n.payload,
      ),
      ['from peer', { base64: '/w==' }],
    );
    await edit({ type: 'move', node: b.node, newParent: a.node });
    assert.equal((await db.tree.node(b.node).parent()).id, a.node);
    await edit({ type: 'payload', node: b.node, payload: null });
    assert.equal(await db.tree.node(b.node).payload(), null);
    await edit({ type: 'delete', node: b.node });
    await mcp.close();
    const reopened = await connect(url);
    assert.deepEqual((await call(reopened, 'tree_read_nodes', { ids: [b.node] })).nodes, [null]);
    const page = await call(reopened, 'tree_read_operations', { limit: 3 });
    assert.equal(page.operations.length, 3);
    assert.ok(!('payload' in page.operations[0]));
    const rest = await call(reopened, 'tree_read_operations', {
      after: page.cursor,
      details: true,
    });
    assert.deepEqual(
      rest.operations.map((op) => op.type),
      ['payload', 'move', 'payload', 'delete'],
    );
    assert.ok(rest.operations[3].knownState.length > 0);
    assert.equal(page.hasMore, true);
    assert.equal(rest.hasMore, false);
    assert.deepEqual(
      (await call(reopened, 'tree_read_operations', { after: rest.cursor })).operations,
      [],
    );
    const scoped = await call(reopened, 'tree_read_operations', { parent: 'root' });
    assert.ok(scoped.operations.some((op) => op.node === a.node));
    assert.equal((await fetch(base + '?docId=' + docId + '-other', { headers })).status, 403);
    const invalid = await reopened.callTool({
      name: 'tree_edit',
      arguments: { edit: { type: 'payload', node: a.node, payload: { base64: '!' } } },
    });
    assert.equal(invalid.isError, true);
    assert.equal((await db.ops.all()).length, 7);
  },
);

test('a failed notification reports the committed operation and releases the document', async (t) => {
  const node = '1'.repeat(32);
  const op = {
    kind: { type: 'delete', node },
    meta: { id: { replica: new Uint8Array(32), counter: 1 }, lamport: 1 },
  };
  let released = 0;
  let writes = 0;
  const server = new McpServer({ name: 'treecrdt-test', version: '1' });
  registerTreecrdtTools(server, () => ({
    writer: {
      delete: async () => {
        writes++;
        return op;
      },
    },
    onWrite: async () => {
      throw new Error('fanout unavailable');
    },
    release: async () => {
      released++;
    },
  }));
  const [left, right] = InMemoryTransport.createLinkedPair();
  const client = new Client({ name: 'test', version: '1' });
  await server.connect(right);
  await client.connect(left);
  t.after(() => client.close());
  const receipt = await call(client, 'tree_edit', {
    docId: 'test',
    edit: { type: 'delete', node },
  });
  assert.equal(receipt.node, node);
  assert.match(receipt.warning, /notification failed after commit/i);
  assert.equal(writes, 1);
  assert.equal(released, 1);
});
