---
default: minor
---

# Track spending from lost revisions as its own category

When a contract's revision is synced with the host and the remaining allowance is lower than expected, the difference is now tracked per host. It is returned as `lostRevisionSpending` on hosts and `lostRevisionUsage` on host stats, and exported to Prometheus as `indexd_host_lost_revision_usage`. It is still included in the host's total spending. Spending from before this release can't be told apart and only shows up in the total.
