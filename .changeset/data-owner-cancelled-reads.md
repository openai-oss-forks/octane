---
'octane': patch
---

The shared owner skips a read if every waiting replica cancels before the request starts. If the request was already sent, the owner ignores a late reply after cancellation.
