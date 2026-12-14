import { generateKeyPairSync } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { createRequire } from 'node:module';

import { hostHeaderValidation, originValidation, toNodeHandler } from '@modelcontextprotocol/node';
import { createMcpHandler, McpServer } from '@modelcontextprotocol/server';
import type { Operation, TreecrdtEngine } from '@treecrdt/interface';

import { registerTreecrdtTools } from './tools.js';

const { version } = createRequire(import.meta.url)('../package.json');

export function createTreecrdtMcpRoute(options: {
  open: (docId: string) => Promise<TreecrdtEngine>;
  onWrite?: (docId: string, operation: Operation) => Promise<void>;
  allowedHosts?: string[];
  maxRequestBodySize?: number;
}) {
  const { onWrite, maxRequestBodySize } = options;
  const hosts = options.allowedHosts ?? ['localhost', '127.0.0.1', '[::1]'];
  const checkHost = hostHeaderValidation(hosts);
  const checkOrigin = originValidation(hosts);
  const key = generateKeyPairSync('ed25519').publicKey.export({ format: 'jwk' });
  const replica = Buffer.from(key.x!, 'base64url');

  return {
    path: '/mcp',
    async handle(
      req: IncomingMessage,
      res: ServerResponse,
      access: { pinnedDocId?: string; authorize: (docId: string) => Promise<void> },
    ) {
      if (!checkHost(req, res) || !checkOrigin(req, res)) return;
      const limits = { maxRequestBodySize };
      const handler = createMcpHandler(
        () => {
          const server = new McpServer({ name: 'treecrdt', version });
          registerTreecrdtTools(
            server,
            async (docId) => {
              await access.authorize(docId);
              const client = await options.open(docId);
              return {
                client,
                writer: client.local.forReplica(replica),
                release: () => client.close(),
                onWrite: onWrite && ((op) => onWrite(docId, op)),
              };
            },
            access.pinnedDocId,
          );
          return server;
        },
        { ...limits, maxSubscriptions: 0 },
      );
      try {
        await toNodeHandler(handler, limits)(req, res);
      } finally {
        await handler.close();
      }
    },
  };
}
