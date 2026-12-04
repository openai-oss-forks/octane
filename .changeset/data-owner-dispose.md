---
'octane': patch
---

Disposing a replica now releases its pending reads as well as its feeds. The owner keeps work that another replica still needs and processes writes, saves and sign-out requests it received before disposal once it checks the account.
