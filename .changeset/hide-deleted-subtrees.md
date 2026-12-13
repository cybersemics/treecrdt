---
'@treecrdt/wa-sqlite': minor
'@treecrdt/wasm': minor
---

Deleting a node hides its descendants. Undo shows them again unless they remain hidden by an independent deletion. Reads, change events and catch-up now follow the same inherited visibility rule.
