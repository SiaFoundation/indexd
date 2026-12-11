---
default: minor
---

# Keep using hosts that stopped accepting contracts

Hosts that stop accepting contracts are no longer considered unusable and blocked. They are funded for reads and their contracts refreshed where supported, so they remain available for downloads and as a source for migrations. They are not good for upload, no new contracts are formed or renewed with them, and their sectors are migrated.

`usability.acceptingContracts` is still reported but no longer affects whether a host is usable. Host stats and the new `indexd_host_accepting_contracts` metric expose whether a host is accepting contracts.
