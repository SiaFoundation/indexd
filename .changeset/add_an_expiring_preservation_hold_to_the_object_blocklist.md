---
default: minor
---

# Add an expiring preservation hold to the object blocklist

`[PUT] /objects/blocklist/:objectkey` now accepts a `preserveUntil` timestamp.
Until it passes, accounts can not delete the blocked object and pruning keeps it.
