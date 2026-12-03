---
'octane': patch
---

In `octane/data`, deleting an unrelated joined record no longer makes a later page load again. For example, a page of messages can finish refreshing when you delete a user who wrote none of its messages.
