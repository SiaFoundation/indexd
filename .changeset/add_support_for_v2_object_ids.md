---
default: major
---

# Add support for V2 object IDs

Changes an object's ID to a Merkle root of its slabs. This is a substantial change to object IDs that enables significantly more efficient resumable uploads.

Both ID formats are still supported, so clients do not need to migrate or worry about their objects breaking.