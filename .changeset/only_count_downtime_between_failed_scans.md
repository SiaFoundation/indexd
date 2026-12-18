---
default: minor
---

# Only count downtime between failed scans

The time between a successful scan and the next scan now counts as uptime, and the time between a failed scan and the next scan as downtime. Failed hosts are now rescanned after 5 minutes, doubling up to 96 hours. New hosts start with a recent uptime of 0.95 instead of 0.9.
