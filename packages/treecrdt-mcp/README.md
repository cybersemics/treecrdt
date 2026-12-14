# @treecrdt/mcp

Connect to the sync server once over Streamable HTTP. Give the assistant the document ID (the thoughtspace ID in em) in chat. It passes that ID as `docId` on each tool call. To switch documents in the same chat, give it the new ID.

## Enable the endpoint

In this workspace, run the usual Postgres setup and start the sync server with MCP enabled.

```sh
pnpm sync-server:postgres:db:start
TREECRDT_MCP_ENABLED=true pnpm sync-server:postgres:local
```

For a packaged server, install `@treecrdt/mcp` alongside `@treecrdt/sync-server-postgres-node`. Library callers can pass `enableMcp: true` to `startSyncServer`. The endpoint shares the server's host and port. [Postgres server setup](../sync-protocol/server/postgres-node/README.md)

Point an MCP client at the server URL. For hosts using an `mcpServers` configuration, the entry looks like this.

```json
{
  "mcpServers": {
    "treecrdt": {
      "url": "http://127.0.0.1:8787/mcp"
    }
  }
}
```

Requests use the sync server’s rate limit and authentication hooks. Each tool call checks authorization for its selected document before opening it. A URL with `?docId=my-document` pins the connection to that document and lets calls omit the ID. With its default unauthenticated configuration, reachable documents are writable. Set `TREECRDT_SYNC_AUTH_TOKEN` to require a bearer token and send it in the MCP client’s `Authorization` header. The default accepted Host and Origin hostnames are `localhost`, `127.0.0.1`, and `[::1]`. For a public or reverse-proxied endpoint, set `TREECRDT_MCP_ALLOWED_HOSTS` to a comma-separated list of trusted hostnames, without ports. Library callers can pass `mcpAllowedHosts`.

## Tools

| Tool | Example arguments | Result |
| --- | --- | --- |
| `tree_read_nodes` | `{"docId":"my-document","ids":["root"],"limit":10}` | Visible nodes in request order, with parent and ordered child IDs. Use `nextOffset` as `offset` to continue a node's children. Missing or deleted nodes return `null`. |
| `tree_read_operations` | `{"docId":"my-document","parent":"root","limit":10}` | Operation summaries for the parent's child index. Omit `parent` to read document history. Continue with `after` set to the returned `cursor` and the same scope. `hasMore` indicates another page. |
| `tree_edit` | `{"docId":"my-document","edit":{"type":"insert","parent":"root","payload":"Meeting notes"}}` | The generated node ID, operation kind, replica, counter, and Lamport timestamp. Also supports `move`, `payload`, and `delete`. |

Read up to 20 node IDs per call. Both page sizes default to 20 and allow up to 100. Request `payloads: true` on node reads or `details: true` on operation reads to include data. Text payloads are UTF-8 strings, binary payloads use `{"base64":"…"}`, and `null` clears the value. Replica IDs, order keys, and known-state bytes use hex.

Node IDs are 32 lowercase hex characters. Use `root` to start navigation. An insert without a node ID generates one. Insert and move accept `placement` as `{"type":"first"}`, `{"type":"last"}` (the default), or `{"type":"after","after":"<sibling ID>"}`. A move names its destination with `newParent`.

Pages reflect the current tree. Concurrent edits can shift child offsets or introduce operations before a previously returned cursor.

A successful edit is committed to the document and triggers the server's existing peer notifications. If notification fails after commit, the operation receipt includes a warning.

## Embed the tools

To embed the tools, supply a resolver that authorizes the caller for the requested ID and returns its document and writer. For a server bound to a single document, pass its ID as the third argument.

```ts
import { registerTreecrdtTools } from '@treecrdt/mcp';

registerTreecrdtTools(mcpServer, async (docId) => {
  const client = await openAuthorizedDocument(docId);
  return { client, writer: client.local.forReplica(replica), release: () => client.close() };
});
```

For a custom TreeCRDT sync server, set `documentRoute: createTreecrdtMcpRoute({ open, onWrite })` on `startWebSocketSyncServer`. The route calls `open(docId)` for each validated tool invocation and closes the returned engine afterward. Use `onWrite(docId, op)` to notify peers after a commit.
