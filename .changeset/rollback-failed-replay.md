---
'@treecrdt/wa-sqlite': patch
---

Roll back a failed SQLite append even when only the failing statement aborted. The next write can retry on the same connection.
