---
default: minor
---

# Add an admin endpoint to fetch the slabs of a blocked object

`GET /objects/blocklist/:objectkey/slabs` returns the slab slices of a blocked
object so admins can locate its data, which the app API refuses to serve.
