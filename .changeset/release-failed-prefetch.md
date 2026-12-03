---
'octane': patch
---

In `octane/data`, if a subscriber throws when a prefetch or refresh starts, the store can cancel work that no other caller needs. A second error during cancellation no longer causes an unhandled promise rejection.
