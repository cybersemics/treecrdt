---
'@treecrdt/interface': patch
'@treecrdt/wa-sqlite': patch
---

Release the SQLite savepoint before authorizing a local operation. Denying a write now preserves concurrent writes and reports prior committed recovery without the candidate’s write ID. If the candidate changes, authorize it again, up to four attempts. Update the adapter and extension together.
