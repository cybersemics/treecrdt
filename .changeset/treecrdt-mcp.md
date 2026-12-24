---
'@treecrdt/mcp': patch
'@treecrdt/sync-server-core': minor
'@treecrdt/sync-server-postgres-node': minor
---

Add opt-in Streamable HTTP MCP support on the sync server with document-scoped access checks, paginated node and operation reads, and tree edits. Connect at `/mcp` and select a document with the `docId` tool argument. Document-specific URLs continue to pin calls to one document.
