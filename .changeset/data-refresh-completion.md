---
'octane': patch
---

In `octane/data`, invalidating a pending `handle.refresh()` now starts a replacement even without subscribers. The promise waits for the replacement even if the old request ignores cancellation. Check the snapshot for the result or error. Closing the store releases pending callers.
