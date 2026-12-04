---
'octane': patch
---

Fix a stale read in `octane/data` when two tabs share an owner. If the newer request finishes first, both tabs now show its value after the older request finishes.
