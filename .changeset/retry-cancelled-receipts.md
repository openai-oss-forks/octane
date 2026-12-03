---
'octane': patch
---

In `octane/data`, a shared owner now retries a cancelled write receipt lookup when a tab asks again. A late failure from the cancelled lookup can no longer erase the new result.
