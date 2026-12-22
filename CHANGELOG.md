## 0.6.6 (2026-12-22)

### Features

- Add `unrecoverable` field to object events
- Track sectors queued for contract pruning

#### Add an admin endpoint to fetch the slabs of an object

`GET /object/:objectkey/slabs` returns the slab slices of a pinned object,
including blocked objects, so admins can locate data the app API refuses to
serve.

#### Add an expiring preservation hold to the object blocklist

`[PUT] /objects/blocklist/:objectkey` now accepts a `preserveUntil` timestamp.
Until it passes, accounts can not delete the blocked object and pruning keeps it.

#### Added log file rotation

The log file is now rotated once it reaches `log.file.maxSize` MB (default 100). Up to `log.file.maxBackups` (default 10) compressed backups are kept. Set `maxSize` to 0 to disable rotation.

#### Allow setting a friendly name and description for apps

The `[PATCH] /account/:accountkey` admin route now accepts a `friendlyName` and `friendlyDescription` to label the apps attached to a connect key. This makes it easier to tell apart multiple accounts with the same app ID registered with the same connect key. The `[GET] /accounts` endpoint can now also be sorted by `lastUsed` using the `sortby` and `desc` query parameters.

### Fixes

- Allow re-pinning slabs with lost sectors
- Prevent multiple indexers from pruning the same contract
- Prune the sectors of expired contracts in the background instead of blocking chain updates.
- Return every sector from `GET /slabs/:slabid`, with a zero host key for lost sectors
- Tweak pruning config
- Update coreutils from v0.25.7 to v0.25.8.
- Update coreutils to v0.25.5

#### Renew full contracts with minimal funding

Contracts that reached their maximum size are renewed with the minimum allowance and no additional collateral, since new contracts with the host take over uploads and account funding. Full contracts are no longer used to fund accounts.

## 0.6.5 (2026-11-25)

### Fixes

- Update core from v0.21.8 to v0.21.9.
- Update coreutils from v0.25.3 to v0.25.4.

## 0.6.4 (2026-11-19)

### Features

- Add metrics for account funding
- Added `exceedsquota` query parameter to `GET /apps/connect/keys`

#### Added support for shared spaces

Spaces are private collections of encrypted objects shared with registered accounts. Owners can invite additional members with read, write, delete, or admin access. Space objects are listed separately from personal objects. Pins count against the owner's storage quota. Objects are retained when members leave. Owners and admins can revoke access at any time.

Unlike sharing keys, this enables apps to implement shared folders or drives while data stays encrypted, private, and access is limited to invited members.
Apps can synchronize space objects through a cursor-based event stream that includes updates and deletions.

#### Return 403 when pinning slabs exceeds a storage limit

`POST /slabs` now responds with `403 Forbidden` instead of `500` when the account's quota or the app's storage limit is full, with the stable body `account storage limit exceeded` or `app storage limit exceeded`.

### Fixes

- Don't increment consecutive funding failures when `TryLock` fails
- Fix `TestAuthConnectRateLimit` NDF
- Fix the math in HostFundTarget by dropping the division by 2.
- Lock contracts per batch when pruning instead of for the whole contract
- Reject pinning objects with duplicate slabs
- Reject oversized signed URL credentials instead of panicking
- Simplify the prunable contract roots query to avoid scanning the unpinnable sector index
- Wait up to 5 seconds for a locked contract when funding accounts instead of skipping it

## 0.6.3 (2026-10-30)

### Fixes

- Add endpoint to get accounts who pinned an object

#### Fix admin API spec mismatches

The admin OpenAPI spec now matches what the API sends and accepts. Protocol versions are strings like `v1.2.3`, the hosts blocklist request uses `hostKeys` and its Go example passes reasons as a slice, the lost sectors reset route is `/host/{hostkey}/lostsectors/reset`, `/state` includes `syncHeight`, hosts include `accountFunding`, `totalSpent`, and `stuckSince` instead of `fundsSpent` and report `recentUptime` as a number, account stats include `pinnedData` and `pinnedSize`, and detailed host stats include `protocolVersion` and `release`.

#### Update coreutils

Update `go.sia.tech/coreutils` to v0.25.3.

## 0.6.2 (2026-10-26)

### Fixes

- Fix panic when updating pinned settings with the explorer disabled
- The app authorization page draws its logo itself instead of loading it from sia.tech

#### Fix blocking hosts that are not in the hosts table

Blocking a host that indexd has not seen yet no longer fails when no reasons are given, and blocking it again now merges the new reasons with the existing ones instead of replacing them.

## 0.6.1 (2026-10-08)

### Features

- Implement sparse object listing for sharing API

#### Report object size when listing objects without slabs

Object events and objects listed without their slabs (`includeslabs=false` on
`GET /objects`, `GET /sharing/:key/objects`, and `GET /shared/objects`) now
include the object's logical `size` in bytes, so callers no longer need to page
through every slab slice to learn how large an object is. The size is stored
when the object is pinned and existing objects are backfilled by a database
migration.

`SealedObjectWithoutSlabs` gains a `Size` field, and `SealedObject` and
`PinObjectRequest` gain a `Size()` method that sums their slab slice lengths.

### Fixes

- Don't scan offline hosts more than once per hour after enough consecutive failures
- Fix parallel host scanning
- Interleave remote migration passes so workers don't idle behind the slowest slab of a pass
- Limit concurrent account funding to 10 hosts

#### Skip fully attached pools when looking for pending pool attachments

Funding no longer rescans every account of every pool on every host each cycle, only pools that gained accounts since they were last fully attached.

## 0.6.0 (2026-09-28)

### Breaking Changes

#### Negotiate CBOR responses on every app endpoint

Every application API endpoint that returns a body now returns CBOR when the
request's `Accept` header names `application/cbor`, and JSON otherwise. The
negotiated responses set `Vary: Accept`. The Sia binary encoding previously
served for `Accept: application/octet-stream` has been replaced, so
`slabs.PinnedSlab` no longer implements `types.EncoderTo` and
`types.DecoderFrom`.

### Features

- Add object listing without slab slices and object slab-slice pagination
- Track file contract tax

#### Prune node by default

The consensus prune target now defaults to a week of blocks (1008) when it is
not set in the config file. Setting `consensus.pruneTarget` to 0 explicitly
disables pruning.

### Fixes

- Don't validate an existing slab's bad hosts count when pinning
- Only rebind a lost sector to a host with a good contract
- Reset a sector's failed integrity checks when it is rebound to a host

#### Fix funding backoff overflow

Fixed the account and pool funding backoff overflowing after ~28 consecutive failures, which caused funding to spin on a single failing host and stall funding for all other hosts.

#### Fix object events being skipped by the cursor

An event now takes its position in the stream from a background publisher rather
than from the transaction that wrote it, so a slow commit can no longer land
behind a cursor that has already moved on. Clients need no update, though an
event normally becomes visible within two seconds of the write instead of
within the same second.

#### Fix offline detection

Determine indexer connectivity by probing known external sites instead of relying
on syncer peers, which can remain connected while offline. Cache connectivity
results for 30 seconds to avoid excessive probes during host scans.

#### Mark slabs unrecoverable after 30 days of failed recovery

A slab is marked unrecoverable once its shards have failed to recover for 30
days while fewer than MinShards of its sectors are stored on a host. A
successful recovery resets the window, even if uploading the recovered shards
fails.

#### Require RHP 5.1.0 hosts by default

A new deployment initializes `MinProtocolVersion` at 5.1.0 rather than 5.0.2, so
a host needs balance pool support to pass the default usability check. Existing
deployments keep the minimum already stored in their settings.

## 0.5.0 (2026-09-09)

### Breaking Changes

- ReadSector takes an account token instead of an account key.

### Features

#### Exclude unrecoverable slabs from repairs

A shard that doesn't hash to its pinned root after being reconstructed from its
peers can never be migrated, so the slab it belongs to is now marked
unrecoverable with a reason and taken out of the repair rotation instead of
being retried forever. Such a mismatch no longer interrupts the migration
either: the slab's remaining shards finish migrating first.

Two metrics were added to track slab repair health:
`indexd_num_unrecoverable_slabs` and `indexd_num_stuck_slabs`, the latter
counting slabs that failed more than one consecutive repair attempt and are
still being retried. Both are maintained by a trigger and reported by
`GET /stats/sectors`.

### Fixes

- Raise contract growth-rate funding bounds to 256 GiB minimum and 1 TiB maximum
- Reject sectors that have been uploaded more than the temporary storage duration ago
- Remove the remote migration worker's exponential backoff and pause between productive passes

## 0.4.4 (2026-08-21)

### Features

#### Add support for blocking objects

Adds an object blocklist for content moderation, managed through the new admin
endpoints `GET /objects/blocklist` and `GET`/`PUT`/`DELETE
/objects/blocklist/{objectkey}`. Blocked objects are filtered out in the
database, so they are hidden from `GET /objects`, `GET /sharing/{key}/objects`
and `GET /shared/objects` without disturbing pagination. Fetching one by key
returns `451 Unavailable For Legal Reasons`, as does pinning it or attaching it
to a sharing key — an object key is derived from its slabs, so a blocked key
covers that content for every account, including content that has not been
pinned yet.

Blocking never unpins data. Unblocking restores access and refreshes the
object's event timestamp so clients that already paged past it pick it up again.

### Fixes

- Batch object queries for better performance.
- Fix a bug where an approved request could be reused to register multiple apps.

## 0.4.3 (2026-08-17)

### Features

- Add manual admin host import and scan endpoint

### Fixes

- Improved performance of object events pagination queries.
- Rank hosts that stall until the deadline by the implied throughput
- Speed up pruning

## 0.4.2 (2026-08-06)

### Features

- Delete slabs of an object after deleting the object if the slabs become unreferenced

#### Added support for sharing keys

Sharing keys let an app grant read-only access to a specific set of objects without requiring the viewer to sign up or log in. Each key is a scoped, read-only credential derived from the app's own key and limited to the objects explicitly attached to it.

SDKs can access objects using the `/shared` endpoints and a valid sharing key

#### Unpinning a slab that is still referenced by an object returns an error

`DELETE /slabs/:slabid` now fails with `409 Conflict` if one of the account's
objects still references the slab. Previously the slab was unpinned anyway,
freeing up the account's quota while the object kept the slab alive.

### Fixes

- Check tip height of host against local height in AppendSectors.
- Don't consider sectors lost when they are pinned to a contract beyond its proof height.
- Fix objects_events.updated_at not truncating default.
- Skip redundant host settings signature verification on cache hits

## 0.4.1 (2026-07-23)

### Features

- Add `remote` subcommand for spinning up a migration-only remote indexer which can help the main indexer migrate faster.
- Added tracking for active connect key metrics.

#### Added support for pre-authorized keys

Pre-authorized keys let developers connect apps without requiring users to complete an interactive approval flow first.

### Fixes

- Bound host connects in the RHP4 client with a 10 second connect timeout
- Clamp value of failureRate at sane epsilon to make sure hosts go back to 0 failures eventually
- Extend ContractsStats and HostStats with information about locked allowance
- Treat corrupt sectors as lost
- Unblock usable hosts that were automatically blocked due to being unusable
- Update default cutoff when pruning slabs to 72 hours

## 0.4.0 (2026-07-08)

### Breaking Changes

#### Added support for slab versioning

Slab versioning lets us change the encoding scheme of slabs to add new features or change functionality

### Fixes

- Updated coreutils to v0.23.3

## 0.3.2 (2026-07-04)

### Fixes

- Updated coreutils to v0.23.1 for new sector read error message.

## 0.3.0 (2026-06-30)

### Breaking Changes

#### Add basic pool support.

Fund one pool per connect key instead of individual accounts. Accounts attached to a pool draw from its shared balance.

### Features

- Added `reconnecting` field to auth connect status so apps can tell if a user is returning or connecting for the first time.

#### Add network read and write throughput estimates to the client.

The client now exposes `ReadEstimate` and `WriteEstimate`, returning the expected duration to transfer a given number of bytes from the network-wide observed throughput. Both fall back to a default rate before any bulk transfers have been sampled.

### Fixes

- Chunk downloads for slab migrations rather than downloading full sectors to spread downloads out over more hosts.
- Chunk RecordIntegrityCheck UPDATEs to bound per-statement latency and shorten row-lock windows.
- Don't renew a contract with capacity 0 if there is another active contract with capacity 0 already
- Ensure that pruning slabs/sectors in parallel doesn't leave orphaned slabs/sectors
- Rework the unhealthy slabs query to avoid full table scans on large databases.
- Register additional sharing account for each user
- Take into account inflight uploads and downloads when scheduling hosts.

#### Return a typed HTTPError from the app client on non-2xx responses.

The app client previously returned `errors.New("")` when an upstream proxy returned a non-2xx status code with an empty body, making failures impossible to diagnose. It now returns an `*HTTPError` carrying both the status code and body, formatted as `HTTP <code>: <message>`. Callers can `errors.As` on it to branch retry behavior on the status code.

## 0.2.3 (2026-06-04)

### Features

- Add cutoff argument to PruneSlabs to only prune slabs that have been pinned for some amount of time.
- Remove ErrAbortedRPC.

### Fixes

- Repinning a slab now rebinds host sectors that have been lost.
- Use `ErrorCodeClientError` to prevent transport reset for all client errors.
- Expose AddFailedRPC on the client
- Fetch unhealthy slabs for migration in separate goroutine to keep pipeline saturated.
- Slab migrations no longer move sectors whose contracts are healthy but excluded from appends, e.g. because they are in the renew window, at max size, or low on allowance/collateral.
- Support compressed Geo IP database downloads from CDN.
- Update mux to v1.5.1.

## 0.2.2 (2026-05-13)

### Features

#### Make slab migration concurrency configurable

Added a new `slabs.migrationWorkers` config field that controls the number of slabs migrated in parallel by the slab manager.

### Fixes

#### Default to a stable order in the contracts query

Paginated callers of `Store.Contracts` that didn't pass a sort option were issuing `LIMIT/OFFSET` without an `ORDER BY`, which is non-deterministic in PostgreSQL and could cause rows to be silently skipped or duplicated between batches. The contracts query now defaults to ordering by `c.contract_id ASC` when no sort is specified.

## 0.2.1 (2026-05-07)

### Fixes

- Don't reset transport for invalid proof errors.
- Reduce funding interval to 5m
- Truncate object event timestamps in database to seconds

## 0.2.0 (2026-04-27)

### Breaking Changes

- The SDK has been moved to its own package `go.sia.tech/siastorage`

### Features

- Add a Prometheus metrics endpoint to the admin API.
- Add warmup connections to the client.
- Download geoip database on demand rather than embedding it.

### Fixes

- Adjust max fund limit to exclude uploads when account remaining storage is 0
- Call managers from admin API instead of the store
- Don't consider hosts on "bad" QUIC ports usable
- Fix a bug where contracts weren't renewed due to invalid signatures.
- Fixed auth check succeeding for soft deleted accounts.
- Increment default MinProtocolVersion to 5.0.2.
- Only consider a host good when scanning if they are reachable on both Siamux and Quic
- Reduce account fund interval to 15 minutes. This reduces the initial fund for new accounts and reduces the amount of time a high-usage account has to wait to be refilled.
- Update lastUsed field for Accounts every time an account authenticates with the indexer.
- Use deltas for stats to reduce contention
