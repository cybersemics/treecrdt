---
'@treecrdt/wa-sqlite': patch
---

Report the edge actually stored after local or remote placement. A refused move emits no change. A refused insertion can still write a payload. Reinsertion under a different parent reports both affected child lists.
