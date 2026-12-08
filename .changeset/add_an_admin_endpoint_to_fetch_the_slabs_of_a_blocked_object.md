---
default: minor
---

# Add an admin endpoint to fetch the slabs of an object

`GET /object/:objectkey/slabs` returns the slab slices of a pinned object,
including blocked objects, so admins can locate data the app API refuses to
serve.
