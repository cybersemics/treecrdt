---
'@treecrdt/wa-sqlite': patch
---

Preserve zero-length SQLite payloads and order keys on write, read, restore and replay. A payload containing zero bytes remains distinct from a clear.
