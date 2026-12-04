---
'octane': patch
---

If the port throws while sending the first sign-out request, the replica clears local data and reports the error to the caller. While connected, it keeps retrying until the owner confirms sign-out, even if later sends throw.
