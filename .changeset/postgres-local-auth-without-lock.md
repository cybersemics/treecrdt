---
'@treecrdt/interface': patch
---

Release PostgreSQL transaction locks before authorizing a local write. A denied candidate preserves concurrent writes. Committed recovery keeps its own sequence and omits the candidate’s write ID.
