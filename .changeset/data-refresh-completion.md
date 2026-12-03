---
'octane': patch
---

In `octane/data`, `await handle.refresh()` now waits for a replacement read even if the old request ignores cancellation. If the store cancels the read without replacing it, the promise resolves. Check the snapshot for a stale value, pending status or error. Closing the store also releases pending callers.
