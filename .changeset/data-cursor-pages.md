---
'octane': patch
---

In `octane/data`, subscribed cursor lists keep the displayed rows and preview status when a cursor changes during a load. A subscriber that calls `loadMore()` during a refresh or retry now waits for that work. Retrying a replacement page joins a live request and waits through invalidation.

Leaving the list as a page starts cancels that load when the read allows cancellation and no other reader needs it. Lists also hide retained rows when the store retires or waits for account confirmation.
