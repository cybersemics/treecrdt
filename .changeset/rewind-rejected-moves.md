---
'@treecrdt/wa-sqlite': patch
---

Prevent a late append from hanging after a rejected move. Only rewind an existing suffix of payload edits in place. If direct replay succeeds, skip the full catch-up.
