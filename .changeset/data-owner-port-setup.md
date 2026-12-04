---
'octane': patch
---

You can retry `owner.connect(port)` after a port fails to start. The owner keeps requests the port already delivered and avoids installing a second active listener.
