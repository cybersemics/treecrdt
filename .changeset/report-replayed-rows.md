---
'@treecrdt/wa-sqlite': patch
---

Compare the stored rows with the final replay to report changed placement, visibility and payload. Detach removes a node from the visible tree. Hidden placement changes advance the durable stamp, while unchanged rows keep their stamps.
