---
'@treecrdt/wa-sqlite': patch
'@treecrdt/interface': patch
---

SQLite clients now report each committed chunk of `ops.appendMany` with its original write ID. If a chunk fails, the call rejects with the original error without retrying or sending the remaining chunks.
