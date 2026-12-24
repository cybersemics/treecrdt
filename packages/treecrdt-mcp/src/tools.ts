import { randomBytes } from 'node:crypto';

import type { McpServer } from '@modelcontextprotocol/server';
import type { BoundTreecrdtEngineLocal, Operation, TreecrdtEngine } from '@treecrdt/interface';
import { bytesToHex, ROOT_NODE_ID_HEX } from '@treecrdt/interface/ids';
import * as z from 'zod/v4';

const hexId = z.string().regex(/^[0-9a-f]{32}$/);
const nodeId = z
  .union([hexId, z.literal('root')])
  .overwrite((id) => (id === 'root' ? ROOT_NODE_ID_HEX : id));
const pageSize = z.int().min(1).max(100).default(20);
const payload = z.union([z.string(), z.strictObject({ base64: z.base64() }), z.null()]);
const placement = z
  .discriminatedUnion('type', [
    z.strictObject({ type: z.literal('first') }),
    z.strictObject({ type: z.literal('last') }),
    z.strictObject({ type: z.literal('after'), after: nodeId }),
  ])
  .default({ type: 'last' });
const edit = z.discriminatedUnion('type', [
  z.strictObject({
    type: z.literal('insert'),
    parent: nodeId,
    node: hexId.optional(),
    placement,
    payload: payload.optional(),
  }),
  z.strictObject({ type: z.literal('move'), node: hexId, newParent: nodeId, placement }),
  z.strictObject({ type: z.literal('payload'), node: nodeId, payload }),
  z.strictObject({ type: z.literal('delete'), node: hexId }),
]);

function encodePayload(bytes: Uint8Array | null) {
  if (bytes === null) return null;
  try {
    return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch {
    return { base64: Buffer.from(bytes).toString('base64') };
  }
}

function decodePayload(value: z.infer<typeof payload> | undefined) {
  if (value == null) return null;
  return typeof value === 'string' ? Buffer.from(value) : Buffer.from(value.base64, 'base64');
}

function describeOperation(op: Operation, details: boolean) {
  const { kind, meta } = op;
  return {
    type: kind.type,
    node: kind.node,
    replica: bytesToHex(meta.id.replica),
    counter: meta.id.counter,
    lamport: meta.lamport,
    ...(kind.type === 'insert' && { parent: kind.parent }),
    ...(kind.type === 'move' && { newParent: kind.newParent }),
    ...(details && 'orderKey' in kind && { orderKey: bytesToHex(kind.orderKey) }),
    ...(details &&
      'payload' in kind &&
      kind.payload !== undefined && { payload: encodePayload(kind.payload) }),
    ...(details && meta.knownState && { knownState: bytesToHex(meta.knownState) }),
  };
}

export type TreecrdtMcpDocument = {
  client: Pick<TreecrdtEngine, 'tree' | 'opRefs' | 'ops'>;
  writer: BoundTreecrdtEngineLocal;
  onWrite?: (op: Operation) => Promise<void>;
  release?: () => Promise<void>;
};

/** Resolve the authorized document for each tool invocation. */
export function registerTreecrdtTools(
  server: McpServer,
  open: (docId: string) => TreecrdtMcpDocument | Promise<TreecrdtMcpDocument>,
  pinnedDocId?: string,
): void {
  const docId = (
    pinnedDocId === undefined ? z.string().min(1) : z.literal(pinnedDocId).default(pinnedDocId)
  ).describe('The TreeCRDT document ID (em thoughtspace ID) selected by the user for this call.');

  async function run(
    target: string,
    signal: AbortSignal,
    work: (doc: TreecrdtMcpDocument) => Promise<unknown>,
  ) {
    signal.throwIfAborted();
    const doc = await open(target);
    try {
      signal.throwIfAborted();
      return { content: [{ type: 'text' as const, text: JSON.stringify(await work(doc)) }] };
    } finally {
      await doc.release?.();
    }
  }

  server.registerTool(
    'tree_read_nodes',
    {
      description:
        'Read visible nodes by ID in input order (null if missing). Start at root. Children are ordered IDs. Pass nextOffset as offset for the next page.',
      annotations: { readOnlyHint: true },
      inputSchema: z.strictObject({
        docId,
        ids: z.array(nodeId).min(1).max(20).default([ROOT_NODE_ID_HEX]),
        offset: z.int().nonnegative().default(0),
        limit: pageSize,
        payloads: z
          .boolean()
          .default(false)
          .describe('Include each requested node’s payload (UTF-8 string, {base64}, or null).'),
      }),
    },
    ({ docId, ids, offset, limit, payloads }, { mcpReq }) =>
      run(docId, mcpReq.signal, async ({ client }) => {
        const nodes = [];
        for (const id of ids) {
          const node = await client.tree.get(id);
          if (!node) {
            nodes.push(null);
            continue;
          }
          const children = await node.children({ index: offset, length: limit + 1 });
          nodes.push({
            id: node.id,
            parent: (await node.parent())?.id ?? null,
            ...(payloads && { payload: encodePayload(await node.payload()) }),
            children: children.slice(0, limit).map((child) => child.id),
            nextOffset: children.length > limit ? offset + limit : null,
          });
        }
        return { nodes };
      }),
  );

  server.registerTool(
    'tree_read_operations',
    {
      description:
        'Page through document operations, optionally scoped to a parent’s child-operation index. Pass cursor as after with the same scope. hasMore indicates another page. Set details for payload, orderKey and knownState.',
      annotations: { readOnlyHint: true },
      inputSchema: z.strictObject({
        docId,
        parent: nodeId.optional(),
        after: hexId.optional(),
        limit: pageSize,
        details: z.boolean().default(false),
      }),
    },
    ({ docId, parent, after, limit, details }, { mcpReq }) =>
      run(docId, mcpReq.signal, async ({ client }) => {
        const refs =
          parent === undefined ? await client.opRefs.all() : await client.opRefs.children(parent);
        const start =
          after === undefined ? 0 : refs.findIndex((ref) => bytesToHex(ref) === after) + 1;
        if (after !== undefined && start === 0)
          throw new Error('Unknown operation cursor in this scope');
        const page = refs.slice(start, start + limit);
        const ops = await client.ops.get(page);
        const last = page[page.length - 1];
        return {
          operations: ops.map((op) => describeOperation(op, details)),
          cursor: last ? bytesToHex(last) : (after ?? null),
          hasMore: start + page.length < refs.length,
        };
      }),
  );

  server.registerTool(
    'tree_edit',
    {
      description:
        'Commit one insert, move, payload update, or delete. Insert generates a node ID when omitted. Placement defaults to last. Use a UTF-8 string or {base64} for bytes. Use null to clear a payload. Returns the minted operation.',
      inputSchema: z.strictObject({ docId, edit }),
    },
    ({ docId, edit }, { mcpReq }) =>
      run(docId, mcpReq.signal, async ({ writer, onWrite }) => {
        let op: Operation;
        switch (edit.type) {
          case 'insert':
            op = await writer.insert(
              edit.parent,
              edit.node ?? randomBytes(16).toString('hex'),
              edit.placement,
              decodePayload(edit.payload),
            );
            break;
          case 'move':
            op = await writer.move(edit.node, edit.newParent, edit.placement);
            break;
          case 'payload':
            op = await writer.payload(edit.node, decodePayload(edit.payload));
            break;
          case 'delete':
            op = await writer.delete(edit.node);
            break;
        }
        const receipt = describeOperation(op, false);
        try {
          await onWrite?.(op);
        } catch (error) {
          return { ...receipt, warning: `Peer notification failed after commit. ${String(error)}` };
        }
        return receipt;
      }),
  );
}
