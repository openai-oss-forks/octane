---
'octane': patch
---

Keep encrypted tag history in a separate record so advancing a shared feed cursor alone does not rewrite it. Older readers and readers missing the record can resume at the saved cursor and recheck more cached values.
