---
'octane': minor
---

Call `owner.disconnect(port)` when the host learns that a replica has gone away. This releases its reads and feeds, as does disposing the replica. The owner aborts a read when its last waiting replica leaves. The owner still processes writes it received before the port closed.
