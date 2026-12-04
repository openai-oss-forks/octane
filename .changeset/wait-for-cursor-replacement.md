---
'octane': patch
---

In `octane/data`, a cursor list keeps its rows until the live replacement page arrives, even if storage already supplied a fresh copy. A failed replacement can be retried with `loadMore()`.
