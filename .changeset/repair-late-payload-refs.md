---
'@treecrdt/wa-sqlite': patch
---

Keep parent operation references in canonical order when an older payload loses. Later rewinds can then truncate at the right sequence without dropping an earlier reference.
