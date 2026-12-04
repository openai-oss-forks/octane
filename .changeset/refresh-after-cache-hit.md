---
'octane': patch
---

In `octane/data`, calling `refresh()` on a read that restores a saved value now waits for a live result even when the read has no subscribers. If the request fails, the snapshot can show the saved value and the error together.
