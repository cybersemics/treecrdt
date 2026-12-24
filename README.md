# treecrdt

TreeCRDT is a SQLite-backed tree CRDT workspace for browser clients, Node clients, sync protocol packages, and sync server packages.

## Quick Start

```sh
pnpm install
pnpm build
pnpm test
```

## Main Packages

- `@treecrdt/wa-sqlite`: browser SQLite client adapter (in-memory WASM on Node).
- `@treecrdt/sync`: client sync over discovery + WebSocket + SQLite backends.
- `@treecrdt/interface`: shared operation and engine types, adapter contracts, and SQLite bindings.
- `@treecrdt/sync-protocol`: transport-agnostic sync protocol runtime.
- `@treecrdt/discovery`: bootstrap contract for resolving docs to sync attachments.
- `@treecrdt/sync-server-postgres-node`: Postgres-backed WebSocket sync server.
- [`@treecrdt/mcp`](packages/treecrdt-mcp/README.md) provides an opt-in HTTP endpoint on the sync server for reading and editing a document.

See the package READMEs for package-specific setup and API details.

## Playground

- Live demo: https://cybersemics.github.io/treecrdt/
- Local playground instructions: [examples/playground/README.md](examples/playground/README.md)
- Local Postgres sync server instructions: [packages/sync-protocol/server/postgres-node/README.md](packages/sync-protocol/server/postgres-node/README.md)

## Benchmarks

For benchmark commands, product-facing note/sync scenarios, and the sync target matrix, see [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Contributing

For implementation and review expectations, see [AGENTS.md](AGENTS.md).
