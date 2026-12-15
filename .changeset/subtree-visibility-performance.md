---
'@treecrdt/wa-sqlite': patch
'@treecrdt/wasm': patch
---

Avoid rescanning restored subtrees on edits and moves when an earlier deletion cannot apply. Reuse the subtree scan for immediate local deletes.
