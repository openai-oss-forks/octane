---
'octane': patch
---

In `octane/data`, calling `loadMore()` again during a page retry waits for that retry. It no longer cancels the request or skips ahead to another page.
