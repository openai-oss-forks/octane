---
'octane': patch
---

In `octane/data`, a local read cancelled before dispatch no longer calls the transport. Replicas still tell the owner when a replacement needs fresh data.
