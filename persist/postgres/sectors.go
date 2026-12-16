package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/contracts"
	"go.sia.tech/indexd/slabs"
	"go.uber.org/zap"
)

const (
	minRepairBackoff = time.Hour
	maxRepairBackoff = 24 * time.Hour
	// maxBadParityShards is the maximum proportion of parity shards that can be
	// on bad hosts when pinning a slab that doesn't exist yet.
	maxBadParityShards = 0.2
	// integrityCheckClaimInterval is how far into the future
	// SectorsForIntegrityCheck pushes the next_integrity_check of the sectors
	// it hands out. It acts as a lease so that concurrent integrity-check
	// workers never fetch the same sectors. If a check is interrupted before
	// its result is recorded, the sectors are retried after this interval
	// instead of immediately.
	integrityCheckClaimInterval = 30 * time.Minute
)

// MarkSectorsLost marks the sectors as lost by setting both the contract ID and
// host ID to NULL. This is meant to be used in 2 cases:
// - The host reports that the sector is lost (e.g. when pinning it, during the integrity check or when fetching it for migration)
// - The host has failed the integrity check for that sector enough times
//
// A sector only counts against the host's lost_sectors counter if it is
// unpinned or pinned to a contract that has not reached its proof height yet,
// since past the proof height the host might have submitted a proof and
// fulfilled its obligation to hold on to the data.
func (s *Store) MarkSectorsLost(hostKey types.PublicKey, roots []types.Hash256) error {
	if len(roots) == 0 {
		return nil
	}

	sqlRoots := make([]sqlHash256, len(roots))
	for i, root := range roots {
		sqlRoots[i] = sqlHash256(root)
	}

	err := s.transaction(func(ctx context.Context, tx *txn) error {
		var hostID int64
		err := tx.QueryRow(ctx, "SELECT id FROM hosts WHERE public_key = $1", sqlPublicKey(hostKey)).Scan(&hostID)
		if err != nil {
			return fmt.Errorf("failed to get host ID: %w", err)
		}

		rows, err := tx.Query(ctx, `
			SELECT s.id, s.contract_sectors_map_id,
				COALESCE(c.proof_height > g.scanned_height, TRUE) AS lost
			FROM sectors s
			LEFT JOIN contract_sectors_map csm ON s.contract_sectors_map_id = csm.id
			LEFT JOIN contracts c ON csm.contract_id = c.contract_id
			CROSS JOIN (SELECT scanned_height FROM global_settings) g
			WHERE s.host_id = $1 AND s.sector_root = ANY($2)
			FOR UPDATE OF s`, hostID, sqlRoots)
		if err != nil {
			return fmt.Errorf("failed to query sectors: %w", err)
		}
		defer rows.Close()

		sectorIDs, pinned, unpinned, lost, err := scanLostSectorIDs(rows)
		if err != nil {
			return fmt.Errorf("failed to scan sectors: %w", err)
		} else if len(sectorIDs) == 0 {
			return nil
		}

		detached := pinned + unpinned
		if err := detachLostSectors(ctx, tx, sectorIDs); err != nil {
			return fmt.Errorf("failed to mark sectors as lost: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE hosts SET lost_sectors = lost_sectors + $1 WHERE id = $2`, lost, hostID); err != nil {
			return fmt.Errorf("failed to increment host's lost sectors: %w", err)
		}
		if err := updateSectorStats(ctx, tx, -pinned, -unpinned, detached, lost); err != nil {
			return fmt.Errorf("failed to update sector stats: %w", err)
		} else if err := incrementHostUnpinnedSectors(ctx, tx, hostID, -unpinned); err != nil {
			return fmt.Errorf("failed to update host %v unpinned sectors: %w", hostKey, err)
		}

		return nil
	})
	return err
}

const integrityCheckChunkSize = 100

// RecordIntegrityCheck records the result of integrity checks for the given
// sectors stored on the given host.
func (s *Store) RecordIntegrityCheck(success bool, nextCheck time.Time, hostKey types.PublicKey, roots []types.Hash256) error {
	for start := 0; start < len(roots); start += integrityCheckChunkSize {
		end := min(start+integrityCheckChunkSize, len(roots))
		if err := s.transaction(func(ctx context.Context, tx *txn) error {
			return recordIntegrityCheck(ctx, tx, success, nextCheck, hostKey, roots[start:end])
		}); err != nil {
			return fmt.Errorf("chunk [%d:%d] of %d: %w", start, end, len(roots), err)
		}
	}
	return nil
}

func recordIntegrityCheck(ctx context.Context, tx *txn, success bool, nextCheck time.Time, hostKey types.PublicKey, roots []types.Hash256) error {
	sqlRoots := make([]sqlHash256, len(roots))
	for i, root := range roots {
		sqlRoots[i] = sqlHash256(root)
	}
	var err error
	if success {
		_, err = tx.Exec(ctx, `
			UPDATE sectors
			SET next_integrity_check = $1, consecutive_failed_checks = 0
			WHERE host_id = (SELECT id FROM hosts WHERE public_key = $2) AND
				sector_root = ANY($3)
		`, nextCheck, sqlPublicKey(hostKey), sqlRoots)
	} else {
		_, err = tx.Exec(ctx, `
			UPDATE sectors
			SET next_integrity_check = $1, consecutive_failed_checks = consecutive_failed_checks + 1
			WHERE host_id = (SELECT id FROM hosts WHERE public_key = $2) AND
				sector_root = ANY($3)
		`, nextCheck, sqlPublicKey(hostKey), sqlRoots)
	}
	if err != nil {
		return fmt.Errorf("failed to record integrity check: %w", err)
	}

	if err := incrementNumSectorsChecked(ctx, tx, uint64(len(roots))); err != nil {
		return fmt.Errorf("failed to increment sectors checked stat: %w", err)
	}
	if !success {
		if err := incrementNumSectorsFailed(ctx, tx, uint64(len(roots))); err != nil {
			return fmt.Errorf("failed to increment sectors failed stat: %w", err)
		}
	}
	return nil
}

// SectorsForIntegrityCheck returns up to `limit` sectors that are due for an
// integrity check, claiming them by pushing their next_integrity_check
// integrityCheckClaimInterval into the future. The claim is atomic (FOR UPDATE
// SKIP LOCKED) so that concurrent callers receive disjoint sets of sectors
// rather than re-verifying the same ones. Once a sector is checked,
// RecordIntegrityCheck overwrites next_integrity_check with the real
// (success/failure) interval; if the check is interrupted before that, the
// sector is retried after the claim interval.
func (s *Store) SectorsForIntegrityCheck(hostKey types.PublicKey, limit int) ([]types.Hash256, error) {
	var sectors []types.Hash256
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		sectors = sectors[:0] // reuse same slice if transaction retries

		rows, err := tx.Query(ctx, `
			WITH hid AS (
				SELECT id FROM hosts WHERE public_key = $1
			)
			UPDATE sectors
			SET next_integrity_check = NOW() + make_interval(secs => $3)
			WHERE id IN (
				SELECT id
				FROM sectors
				WHERE
					host_id = (SELECT id FROM hid)
					AND next_integrity_check <= NOW()
				ORDER BY next_integrity_check ASC
				LIMIT $2
				FOR UPDATE SKIP LOCKED
			)
			RETURNING sector_root
		`, sqlPublicKey(hostKey), limit, integrityCheckClaimInterval.Seconds())
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var root types.Hash256
			if err := rows.Scan((*sqlHash256)(&root)); err != nil {
				return err
			}
			sectors = append(sectors, root)
		}
		return rows.Err()
	})
	return sectors, err
}

// MarkFailingSectorsLost marks sectors as lost if they have failed the
// integrity checks >= maxChecks times.
func (s *Store) MarkFailingSectorsLost(hostKey types.PublicKey, maxChecks uint) error {
	const batchSize = 1000
	for {
		updated, err := s.markFailingSectorsLostBatch(hostKey, maxChecks, batchSize)
		if err != nil {
			return err
		} else if updated < batchSize {
			break
		}
	}
	return nil
}

// markFailingSectorsLostBatch marks a batch of failing sectors as lost and
// returns the number of sectors that were detached from the host. We have to
// batch it because we first need to select all sectors to update in order to
// correctly updated the pinned sectors statistics.
func (s *Store) markFailingSectorsLostBatch(hostKey types.PublicKey, maxChecks, batchSize uint) (int64, error) {
	var detached int64
	if err := s.transaction(func(ctx context.Context, tx *txn) error {
		detached = 0
		var hostID int64
		err := tx.QueryRow(ctx, "SELECT id FROM hosts WHERE public_key = $1", sqlPublicKey(hostKey)).Scan(&hostID)
		if err != nil {
			return fmt.Errorf("failed to get host ID: %w", err)
		}

		rows, err := tx.Query(ctx, `
			SELECT s.id, s.contract_sectors_map_id,
				COALESCE(c.proof_height > g.scanned_height, TRUE) AS lost
			FROM sectors s
			LEFT JOIN contract_sectors_map csm ON s.contract_sectors_map_id = csm.id
			LEFT JOIN contracts c ON csm.contract_id = c.contract_id
			CROSS JOIN (SELECT scanned_height FROM global_settings) g
			WHERE s.host_id = $1 AND s.consecutive_failed_checks >= $2
			LIMIT $3
			FOR UPDATE OF s
		`, hostID, maxChecks, batchSize)
		if err != nil {
			return fmt.Errorf("failed to mark failing sectors as lost: %w", err)
		}
		defer rows.Close()

		sectorIDs, pinned, unpinned, lost, err := scanLostSectorIDs(rows)
		if err != nil {
			return fmt.Errorf("failed to scan sectors: %w", err)
		} else if len(sectorIDs) == 0 {
			return nil
		}

		detached = pinned + unpinned
		if err := detachLostSectors(ctx, tx, sectorIDs); err != nil {
			return fmt.Errorf("failed to mark failing sectors as lost: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE hosts SET lost_sectors = lost_sectors + $1 WHERE id = $2`, lost, hostID); err != nil {
			return fmt.Errorf("failed to mark failing sectors as lost: %w", err)
		}
		if err := updateSectorStats(ctx, tx, -pinned, -unpinned, detached, lost); err != nil {
			return fmt.Errorf("failed to update sector stats: %w", err)
		} else if err := incrementHostUnpinnedSectors(ctx, tx, hostID, -unpinned); err != nil {
			return fmt.Errorf("failed to update host %v unpinned sectors: %w", hostKey, err)
		}
		return nil
	}); err != nil {
		return 0, err
	}

	return detached, nil
}

// PinSlabs adds slabs to the database for pinning. The slabs are associated
// with the provided account. A sector's reported upload time, capped at now,
// becomes its uploaded_at. A slab with lost sectors is only attached to the
// account if it already exists, leaving its stored sectors untouched.
func (s *Store) PinSlabs(account proto.Account, nextIntegrityCheck time.Time, toPin ...slabs.SlabPinParams) ([]slabs.SlabID, error) {
	var digests []slabs.SlabID
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		var err error
		digests, err = s.pinSlabs(ctx, tx, account, nextIntegrityCheck, toPin...)
		return err
	})
	return digests, err
}

func (s *Store) pinSlabs(ctx context.Context, tx *txn, account proto.Account, nextIntegrityCheck time.Time, toPin ...slabs.SlabPinParams) ([]slabs.SlabID, error) {
	var digests []slabs.SlabID

	var accountID int64
	var connectKeyID int64
	err := tx.QueryRow(ctx, "SELECT id, connect_key_id FROM accounts WHERE public_key = $1", sqlPublicKey(account)).Scan(&accountID, &connectKeyID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, accounts.ErrNotFound
	} else if err != nil {
		return nil, err
	}

	hostRows, err := tx.Query(ctx, `WITH globals AS (SELECT scanned_height FROM global_settings) SELECT h.public_key FROM contracts c INNER JOIN hosts h ON c.host_id = h.id CROSS JOIN globals WHERE state IN (0,1) AND renewed_to IS NULL AND good AND proof_height > globals.scanned_height`)
	if err != nil {
		return nil, fmt.Errorf("failed to get good hosts: %w", err)
	}
	defer hostRows.Close()

	goodHosts := make(map[types.PublicKey]struct{})
	for hostRows.Next() {
		var hk types.PublicKey
		if err := hostRows.Scan((*sqlPublicKey)(&hk)); err != nil {
			return nil, fmt.Errorf("failed to scan host key: %w", err)
		}
		goodHosts[hk] = struct{}{}
	}
	if err := hostRows.Err(); err != nil {
		return nil, fmt.Errorf("failed to get good host rows: %w", err)
	}

	// validate the slabs and compute their digests
	digestArgs := make([]any, 0, len(toPin))
	rootArgs := make([]any, 0, len(toPin))
	for _, slab := range toPin {
		if slab.MinShards <= 0 || uint(len(slab.Sectors)) < slab.MinShards {
			return nil, slabs.ErrMinShards
		}
		digest := slab.Digest()
		digests = append(digests, digest)
		digestArgs = append(digestArgs, sqlHash256(digest))
		for _, sector := range slab.Sectors {
			rootArgs = append(rootArgs, sqlHash256(sector.Root))
		}
	}

	// lock the slabs and sectors that already exist up front, in the
	// same order the other lockers use (slabs by digest, then sectors by
	// root), so the row locks the upserts below take can't deadlock with
	// concurrent deletions and prunes. Rows the upserts insert are
	// invisible to concurrent lockers, so the upserts themselves may run
	// in the caller's order, which also determines the order sectors are
	// pinned to contracts in.
	if _, err := tx.Exec(ctx, `SELECT digest FROM slabs WHERE digest = ANY($1) ORDER BY digest FOR NO KEY UPDATE`, digestArgs); err != nil {
		return nil, fmt.Errorf("failed to lock slabs: %w", err)
	}
	if _, err := tx.Exec(ctx, `SELECT sector_root FROM sectors WHERE sector_root = ANY($1) ORDER BY sector_root FOR NO KEY UPDATE`, rootArgs); err != nil {
		return nil, fmt.Errorf("failed to lock sectors: %w", err)
	}

	var newPinnedData, newPinnedSize uint64
	for idx, slab := range toPin {
		digest := digests[idx]

		// insert slab
		var slabID int64
		var existingSlab bool
		err = tx.QueryRow(ctx, `
		INSERT INTO slabs (digest, encryption_key, min_shards, version)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (digest) DO UPDATE SET pinned_at = NOW()
		RETURNING id, (xmax <> 0)
		`, sqlHash256(digest), sqlHash256(slab.EncryptionKey), slab.MinShards, slab.Version).Scan(&slabID, &existingSlab)
		if err != nil {
			return nil, err
		}

		// insert slab into join table
		res, err := tx.Exec(ctx, `
		INSERT INTO account_slabs (account_id, slab_id) VALUES ($1, $2)
		ON CONFLICT (account_id, slab_id) DO NOTHING
	`, accountID, slabID)
		if err != nil {
			return nil, fmt.Errorf("failed to insert slab into account_slabs: %w", err)
		}

		// track amount of data from newly pinned slabs so we can check later
		// that we didn't exceed account and connect key storage limits
		if res.RowsAffected() > 0 {
			newPinnedData += slab.DataSize()
			newPinnedSize += slab.Size()
		}

		if slab.HasLostSectors() {
			if !existingSlab {
				return nil, fmt.Errorf("%w: slab %d: a new slab requires a host key for every sector", slabs.ErrInvalidPinParams, idx)
			}
			continue
		}

		if !existingSlab {
			if err := incrementNumSlabs(ctx, tx, 1); err != nil {
				return nil, fmt.Errorf("failed to increment number of slabs: %w", err)
			}
		}

		// insert the slab's sectors. For a slab that already exists this
		// may rebind sectors that were marked lost since it was pinned,
		// but only to a host with a good contract. An existing sector
		// keeps the later upload time.
		batch := &pgx.Batch{}
		goodHost := make([]bool, len(slab.Sectors))
		for i, sector := range slab.Sectors {
			_, goodHost[i] = goodHosts[sector.HostKey]
			batch.Queue(`
			INSERT INTO sectors (sector_root, host_id, next_integrity_check, uploaded_at)
			SELECT $1, h.id, $3, LEAST(NOW(), $4::timestamptz)
			FROM hosts h
			WHERE h.public_key = $2
			ON CONFLICT (sector_root) DO UPDATE SET
				uploaded_at = GREATEST(sectors.uploaded_at, EXCLUDED.uploaded_at),
				host_id = COALESCE(sectors.host_id, CASE WHEN $5::boolean THEN EXCLUDED.host_id END),
				consecutive_failed_checks = CASE WHEN sectors.host_id IS NULL THEN 0 ELSE sectors.consecutive_failed_checks END
			RETURNING id, host_id, (OLD.host_id IS NULL AND NEW.host_id IS NOT NULL) AS bound, (OLD.id IS NOT NULL) AS existed`,
				sqlHash256(sector.Root),
				sqlPublicKey(sector.HostKey),
				nextIntegrityCheck,
				sector.UploadedAt,
				goodHost[i])
		}

		var badHosts int
		var reboundSectorIDs []int64
		var unpinnedDeltas []unpinnedDelta
		br := tx.SendBatch(ctx, batch)
		sectorIDs := make([]int64, len(slab.Sectors))
		for i, sector := range slab.Sectors {
			if !goodHost[i] {
				badHosts++
			}

			var bound, existed bool
			var hostID sql.NullInt64
			if err := br.QueryRow().Scan(&sectorIDs[i], &hostID, &bound, &existed); err != nil {
				br.Close()
				if errors.Is(err, sql.ErrNoRows) {
					return nil, fmt.Errorf("unknown host %q for sector: %w", sector.HostKey, slabs.ErrBadHosts)
				}
				return nil, fmt.Errorf("failed to insert sector %q: %w", sector.Root, err)
			} else if !bound {
				continue
			}
			unpinnedDeltas = append(unpinnedDeltas, unpinnedDelta{hostID: hostID.Int64, delta: 1})
			if existed {
				reboundSectorIDs = append(reboundSectorIDs, sectorIDs[i])
			}
		}
		br.Close()

		// if more than 20% of parity shards are on bad hosts, don't allow
		// the slab to be pinned. Only a slab that doesn't exist yet is
		// rejected; an existing slab can always be re-pinned, by any
		// account, after its sectors end up on bad hosts.
		if !existingSlab {
			parityShards := len(slab.Sectors) - int(slab.MinShards)
			if float64(badHosts) > maxBadParityShards*float64(parityShards) {
				return nil, slabs.ErrBadHosts
			}
		}

		// update number of unpinned sectors
		if unpinned := int64(len(unpinnedDeltas)); unpinned > 0 {
			if err := incrementNumUnpinnedSectors(ctx, tx, unpinned); err != nil {
				return nil, fmt.Errorf("failed to increment number of unpinned sectors: %w", err)
			} else if err := incrementHostsUnpinnedSectors(ctx, tx, unpinnedDeltas); err != nil {
				return nil, fmt.Errorf("failed to update hosts unpinned sectors: %w", err)
			}
		}

		if len(reboundSectorIDs) > 0 {
			if err := incrementNumUnpinnableSectors(ctx, tx, -int64(len(reboundSectorIDs))); err != nil {
				return nil, fmt.Errorf("failed to decrement number of unpinnable sectors: %w", err)
			} else if _, err := tx.Exec(ctx, `
			UPDATE slabs SET
				unrecoverable_since = NULL,
				unrecoverable_reason = NULL,
				consecutive_failed_repairs = CASE WHEN unrecoverable_reason IS NOT NULL THEN 0 ELSE consecutive_failed_repairs END,
				next_repair_attempt = CASE WHEN unrecoverable_reason IS NOT NULL THEN NOW() ELSE next_repair_attempt END
			WHERE id IN (
				SELECT s.id FROM slabs s
				INNER JOIN slab_sectors ss ON ss.slab_id = s.id
				WHERE ss.sector_id = ANY($1) AND s.unrecoverable_since IS NOT NULL
				ORDER BY s.digest FOR NO KEY UPDATE OF s NOWAIT
			)`, reboundSectorIDs); err != nil {
				return nil, fmt.Errorf("failed to reset repair state: %w", err)
			}
		}

		// insert slab sectors into join table
		batch = &pgx.Batch{}
		for i, sectorID := range sectorIDs {
			batch.Queue(`
			INSERT INTO slab_sectors (slab_id, slab_index, sector_id)
			VALUES ($1, $2, $3)
			ON CONFLICT (slab_id, slab_index) DO NOTHING
		`, slabID, i, sectorID)
		}
		if err = tx.Tx.SendBatch(ctx, batch).Close(); err != nil {
			return nil, fmt.Errorf("failed to insert slab sectors: %w", err)
		}
	}

	// check whether adding the newly pinned data would exceed the account's
	// storage limit and if not, update the account's pinned data
	var pinnedData, maxPinnedData uint64
	err = tx.QueryRow(ctx, `UPDATE accounts SET pinned_data = pinned_data + $1, pinned_size = pinned_size + $2 WHERE id = $3 AND deleted_at IS NULL RETURNING pinned_data, max_pinned_data`, newPinnedData, newPinnedSize, accountID).Scan(&pinnedData, &maxPinnedData)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, accounts.ErrNotFound
	} else if err != nil {
		return nil, fmt.Errorf("failed to update account's pinned data: %w", err)
	} else if pinnedData > maxPinnedData {
		return nil, accounts.ErrAccountStorageLimitExceeded
	}

	// check whether adding the newly pinned data would exceed the connect
	// key's storage limit and if not, update the connect key's pinned data
	err = tx.QueryRow(ctx, `
		UPDATE app_connect_keys ack SET pinned_data = pinned_data + $1, pinned_size = pinned_size + $2
		FROM quotas q
		WHERE ack.id = $3 AND q.name = ack.quota_name
		RETURNING ack.pinned_data, q.max_pinned_data`, newPinnedData, newPinnedSize, connectKeyID).Scan(&pinnedData, &maxPinnedData)
	if err != nil {
		return nil, fmt.Errorf("failed to update connect key's pinned data: %w", err)
	} else if pinnedData > maxPinnedData {
		return nil, accounts.ErrAppKeyStorageLimitExceeded
	}

	return digests, nil
}

// lockSlabs locks the given slabs FOR UPDATE. Locks are always acquired in
// ascending digest order — the same order PinSlabs upserts slab rows in — so
// concurrent transactions locking overlapping sets can't deadlock. Every
// other slab locker must use the same order.
func lockSlabs(ctx context.Context, tx *txn, sIDs []int64) error {
	if len(sIDs) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `SELECT digest FROM slabs WHERE id = ANY($1) ORDER BY digest FOR UPDATE`, sIDs); err != nil {
		return fmt.Errorf("failed to lock slabs: %w", err)
	}
	return nil
}

// unpinUnreferencedSlabs unpins the subset of the given slabs that are pinned
// by the account but not referenced by any of the account's objects, queueing
// them for deletion by deleteOrphanedSlabs. Only slabs pinned before cutoff
// are unpinned; a nil cutoff unpins them regardless of when they were pinned.
// The slabs are locked first so the reference check can't race a concurrent
// PinObject or another unpinner.
func (s *Store) unpinUnreferencedSlabs(ctx context.Context, tx *txn, accountID int64, sIDs []int64, cutoff *time.Time) error {
	if err := lockSlabs(ctx, tx, sIDs); err != nil {
		return err
	}

	rows, err := tx.Query(ctx, `SELECT s.id
FROM slabs s
JOIN account_slabs a ON s.id = a.slab_id
WHERE a.account_id = $1
	AND s.id = ANY($2)
	AND ($3::TIMESTAMPTZ IS NULL OR s.pinned_at < $3)
	AND NOT EXISTS (
		SELECT 1
		FROM objects o
		JOIN object_slabs os ON o.id = os.object_id
		WHERE o.account_id = a.account_id
		AND os.slab_digest = s.digest
	)
	AND NOT EXISTS (SELECT 1 FROM space_slabs p WHERE p.account_id = a.account_id AND p.slab_id = s.id)
	AND NOT EXISTS (
		SELECT 1 FROM spaces sp
		JOIN space_objects o ON o.space_id = sp.id
		JOIN space_object_slabs os ON os.object_id = o.id
		WHERE sp.owner_account_id = a.account_id AND os.slab_digest = s.digest
	)`, accountID, sIDs, cutoff)
	if err != nil {
		return fmt.Errorf("failed to query unreferenced slabs: %w", err)
	}
	toUnpin, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return fmt.Errorf("failed to collect unreferenced slabs: %w", err)
	}

	if len(toUnpin) == 0 {
		return nil
	}
	return s.unpinSlabs(ctx, tx, accountID, toUnpin)
}

// unpinSlabs removes the account's association with the given slabs and updates
// the account's pinned totals. Slabs the account no longer pins are ignored, so
// a concurrent unpin of the same slab can't double-decrement the totals. The
// slabs and their sectors are not deleted inline; they are queued for
// deleteOrphanedSlabs to prune in a background loop.
func (s *Store) unpinSlabs(ctx context.Context, tx *txn, accountID int64, sIDs []int64) error {
	// delete the association between the account and the slab, keeping track
	// of the associations that actually existed
	rows, err := tx.Query(ctx, `DELETE FROM account_slabs a
WHERE a.account_id = $1 AND a.slab_id = ANY($2)
RETURNING a.slab_id`, accountID, sIDs)
	if err != nil {
		return fmt.Errorf("failed to delete account slabs: %w", err)
	}
	unpinned, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return fmt.Errorf("failed to collect unpinned slab ids: %w", err)
	}

	if len(unpinned) == 0 {
		return nil // all slabs were already unpinned
	}

	// update the account's pinned data and pinned size
	var pinnedDataDelta, pinnedSizeDelta uint64
	if err := tx.QueryRow(ctx, `SELECT
		(SELECT COALESCE(SUM(min_shards::bigint), 0) * $1 FROM slabs WHERE id = ANY($2)),
		(SELECT COUNT(*) * $1 FROM slab_sectors WHERE slab_id = ANY($2))`,
		proto.SectorSize, unpinned).Scan(&pinnedDataDelta, &pinnedSizeDelta); err != nil {
		return fmt.Errorf("failed to get storage delta: %w", err)
	}

	var connectKeyID int64
	var active bool
	err = tx.QueryRow(ctx, `UPDATE accounts
SET pinned_data = pinned_data - $1, pinned_size = pinned_size - $2
WHERE id = $3
RETURNING connect_key_id, deleted_at IS NULL`, pinnedDataDelta, pinnedSizeDelta, accountID).Scan(&connectKeyID, &active)
	if err != nil {
		return fmt.Errorf("failed to update account's pinned data: %w", err)
	}

	if active {
		if _, err := tx.Exec(ctx, `UPDATE app_connect_keys SET pinned_data = pinned_data - $1, pinned_size = pinned_size - $2 WHERE id = $3`, pinnedDataDelta, pinnedSizeDelta, connectKeyID); err != nil {
			return fmt.Errorf("failed to update connect key pinned data: %w", err)
		}
	}

	// queue the slabs for background deletion; the queue is append-only so a
	// concurrent prune can't swallow a re-queue
	if _, err := tx.Exec(ctx, `INSERT INTO slab_deletion_queue (slab_id)
SELECT * FROM unnest($1::bigint[])`, unpinned); err != nil {
		return fmt.Errorf("failed to queue slabs for deletion: %w", err)
	}
	return nil
}

// deleteOrphanedSlabs deletes the slabs in sIDs that are no longer pinned by
// any account nor referenced by any object, along with any sectors that are
// only referenced by those slabs, and updates the relevant sector and slab
// statistics. Callers must have already removed the relevant account_slabs
// associations.
func (s *Store) deleteOrphanedSlabs(ctx context.Context, tx *txn, sIDs []int64) error {
	// lock the candidate slabs so a concurrent re-pin serializes against the
	// pinned check below
	if err := lockSlabs(ctx, tx, sIDs); err != nil {
		return err
	}

	// get the slabs that are neither pinned by an account nor referenced by
	// an object; a slab can be re-pinned and attached to a new object after
	// it was queued for deletion
	rows, err := tx.Query(ctx, `SELECT s.id FROM slabs s
WHERE s.id = ANY($1)
	AND NOT EXISTS (SELECT 1 FROM account_slabs a WHERE a.slab_id = s.id)
	AND NOT EXISTS (SELECT 1 FROM object_slabs os WHERE os.slab_digest = s.digest)
	AND NOT EXISTS (SELECT 1 FROM space_object_slabs os WHERE os.slab_digest = s.digest)`, sIDs)
	if err != nil {
		return fmt.Errorf("failed to query deletable slabs: %w", err)
	}
	toDelete, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return fmt.Errorf("failed to collect deletable slabs: %w", err)
	}

	// delete sectors
	var pinned, unpinned, unpinnable int64
	var unpinnedDeltas []unpinnedDelta
	if len(toDelete) > 0 {
		// lock the candidate sectors too, so a concurrent re-pin reusing a
		// shared sector serializes against the orphan check below. Locks are
		// acquired in ascending root order to match the order PinSlabs
		// upserts sectors in.
		if _, err := tx.Exec(ctx, `SELECT sector_root FROM sectors WHERE id IN (
	SELECT sector_id FROM slab_sectors WHERE slab_id = ANY($1)
) ORDER BY sector_root FOR UPDATE`, toDelete); err != nil {
			return fmt.Errorf("failed to lock sectors: %w", err)
		}

		// atomically delete candidate sectors and derive stats from the
		// returned rows to avoid races with concurrent PinSectors or
		// MarkSectorsUnpinnable calls
		rows, err := tx.Query(ctx, `
			WITH candidate_sectors AS (
				SELECT ss.sector_id
				FROM slab_sectors ss
				WHERE ss.slab_id = ANY($1) AND NOT EXISTS (
					SELECT 1
					FROM slab_sectors ss2
					WHERE ss2.sector_id = ss.sector_id AND NOT (ss2.slab_id = ANY($1))
				)
			)
			DELETE FROM sectors s
			USING candidate_sectors cs
			WHERE s.id = cs.sector_id
			RETURNING s.host_id, s.contract_sectors_map_id
		`, toDelete)
		if err != nil {
			return fmt.Errorf("failed to delete candidate sectors: %w", err)
		}
		defer rows.Close()

		hostUnpinned := make(map[int64]int64)
		for rows.Next() {
			var hostID sql.NullInt64
			var contractMapID sql.NullInt64
			if err := rows.Scan(&hostID, &contractMapID); err != nil {
				return fmt.Errorf("failed to scan deleted sector: %w", err)
			} else if contractMapID.Valid {
				pinned++
			} else if hostID.Valid {
				unpinned++
				hostUnpinned[hostID.Int64]++
			} else {
				unpinnable++
			}
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("failed to read deleted sectors: %w", err)
		}

		for hid, delta := range hostUnpinned {
			unpinnedDeltas = append(unpinnedDeltas, unpinnedDelta{hostID: hid, delta: -delta})
		}
	}

	// prune the slabs, counting rows actually deleted since the queue can hold
	// a slab twice
	res, err := tx.Exec(ctx, `DELETE FROM slabs WHERE id = ANY($1)`, toDelete)
	if err != nil {
		return fmt.Errorf("failed to prune slabs: %w", err)
	}
	deletedSlabs := res.RowsAffected()

	// update sector stats
	if err := incrementNumPinnedSectors(ctx, tx, -pinned); err != nil {
		return fmt.Errorf("failed to decrement number of pinned sectors: %w", err)
	} else if err := incrementNumUnpinnedSectors(ctx, tx, -unpinned); err != nil {
		return fmt.Errorf("failed to decrement number of unpinned sectors: %w", err)
	} else if err := incrementNumUnpinnableSectors(ctx, tx, -unpinnable); err != nil {
		return fmt.Errorf("failed to decrement number of unpinnable sectors: %w", err)
	} else if err := incrementHostsUnpinnedSectors(ctx, tx, unpinnedDeltas); err != nil {
		return fmt.Errorf("failed to update hosts unpinned sectors: %w", err)
	}

	// update slab stats
	if err := incrementNumSlabs(ctx, tx, -deletedSlabs); err != nil {
		return fmt.Errorf("failed to decrement number of slabs: %w", err)
	}

	return nil
}

// UnpinSlab removes the association between the account and the given slab. A
// slab that is still referenced by one of the account's objects can not be
// unpinned and returns ErrSlabInUse. If this slab is no longer owned by any
// account, it and its sectors are queued for deletion by PruneDeletedSlabs in
// a background loop.
func (s *Store) UnpinSlab(account proto.Account, slabID slabs.SlabID) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		id, _, err := accountID(ctx, tx, account)
		if err != nil {
			return fmt.Errorf("failed to get account ID: %w", err)
		}

		// lock the slab before the checks so they serialize against
		// concurrent unpins and against PinObject attaching the slab to a
		// new object; the checks run in a separate statement after the lock,
		// so they see the state committed by whoever held the lock before us
		var sID int64
		err = tx.QueryRow(ctx, `SELECT id FROM slabs WHERE digest = $1 FOR UPDATE`, sqlHash256(slabID)).Scan(&sID)
		if errors.Is(err, sql.ErrNoRows) {
			return slabs.ErrSlabNotFound
		} else if err != nil {
			return fmt.Errorf("failed to lock slab: %w", err)
		}

		// the slab must still be pinned by the account and must not be
		// referenced by one of its objects; refusing the unpin while an object
		// references the slab stops the account from freeing quota while the
		// object keeps the slab alive
		var pinned, inUse bool
		err = tx.QueryRow(ctx, `SELECT
			EXISTS (SELECT 1 FROM account_slabs WHERE account_id = $1 AND slab_id = $2),
			EXISTS (
				SELECT 1
				FROM objects o
				JOIN object_slabs os ON o.id = os.object_id
				WHERE o.account_id = $1 AND os.slab_digest = $3
			) OR EXISTS (SELECT 1 FROM space_slabs WHERE account_id = $1 AND slab_id = $2) OR EXISTS (
				SELECT 1 FROM spaces sp
				JOIN space_objects o ON o.space_id = sp.id
				JOIN space_object_slabs os ON os.object_id = o.id
				WHERE sp.owner_account_id = $1 AND os.slab_digest = $3
			)`, id, sID, sqlHash256(slabID)).Scan(&pinned, &inUse)
		if err != nil {
			return fmt.Errorf("failed to check slab pin state: %w", err)
		} else if !pinned {
			return slabs.ErrSlabNotFound
		} else if inUse {
			return slabs.ErrSlabInUse
		}

		if err := s.unpinSlabs(ctx, tx, id, []int64{sID}); err != nil {
			return fmt.Errorf("failed to unpin slab: %w", err)
		}
		return nil
	})
}

// SlabIDs returns the IDs of slabs associated with the given account. The IDs
// are returned in descending order of the `pinned_at` timestamp, which is the
// time when the slab was pinned to the indexer.
func (s *Store) SlabIDs(account proto.Account, offset, limit int) ([]slabs.SlabID, error) {
	if err := validateOffsetLimit(offset, limit); err != nil {
		return nil, err
	} else if limit == 0 {
		return nil, nil
	}

	var ids []slabs.SlabID
	if err := s.transaction(func(ctx context.Context, tx *txn) (err error) {
		ids = ids[:0] // reuse same slice if transaction retries

		rows, err := tx.Query(ctx, `SELECT digest
			FROM slabs s
			INNER JOIN account_slabs ac ON s.id = ac.slab_id
			INNER JOIN accounts a ON a.id = ac.account_id
			WHERE a.public_key = $1
			ORDER BY s.pinned_at DESC
			LIMIT $2 OFFSET $3`, sqlPublicKey(account), limit, offset)
		if err != nil {
			return fmt.Errorf("failed to query slab digests: %w", err)
		}
		defer rows.Close()

		for rows.Next() {
			var id slabs.SlabID
			if err := rows.Scan((*sqlHash256)(&id)); err != nil {
				return fmt.Errorf("failed to scan slab digest: %w", err)
			}
			ids = append(ids, id)
		}
		return rows.Err()
	}); err != nil {
		return nil, err
	}

	return ids, nil
}

// Slabs returns the slabs with the given IDs from the database.
func (s *Store) Slabs(account proto.Account, slabIDs []slabs.SlabID) ([]slabs.Slab, error) {
	if len(slabIDs) == 0 {
		return nil, nil
	}

	results := make([]slabs.Slab, len(slabIDs))
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		dbIDMap := make(map[int64]int)
		var dbIDs []int64
		slabBatch := &pgx.Batch{}
		for i, slabID := range slabIDs {
			slabBatch.Queue(`SELECT s.id, s.encryption_key, s.min_shards, s.version, s.pinned_at
				FROM slabs s
				INNER JOIN account_slabs ac ON s.id = ac.slab_id
				INNER JOIN accounts a ON a.id = ac.account_id
				WHERE digest = $1 AND a.public_key = $2`, sqlHash256(slabID), sqlPublicKey(account)).QueryRow(func(row pgx.Row) error {
				results[i].ID = slabID
				var dbID int64
				if err := row.Scan(&dbID, (*sqlHash256)(&results[i].EncryptionKey), &results[i].MinShards, &results[i].Version, &results[i].PinnedAt); err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						err = slabs.ErrSlabNotFound
					}
					return fmt.Errorf("failed to get slab %q: %w", slabID, err)
				}
				dbIDs = append(dbIDs, dbID)
				dbIDMap[dbID] = i
				return nil
			})
		}
		if err := tx.Tx.SendBatch(ctx, slabBatch).Close(); err != nil {
			return fmt.Errorf("failed to get slabs: %w", err)
		}

		sectorsBatch := &pgx.Batch{}
		for _, slabID := range dbIDs {
			sectorsBatch.Queue(`SELECT s.sector_root, h.public_key, csm.contract_id
FROM sectors s
INNER JOIN slab_sectors ss ON s.id = ss.sector_id
LEFT JOIN hosts h ON h.id = s.host_id
LEFT JOIN contract_sectors_map csm ON s.contract_sectors_map_id = csm.id
WHERE ss.slab_id = $1
ORDER BY ss.slab_index ASC`, slabID).Query(func(rows pgx.Rows) error {
				defer rows.Close()
				for rows.Next() {
					var sector slabs.Sector
					var hostKey sql.Null[sqlPublicKey]
					var contractID sql.Null[sqlHash256]

					if err := rows.Scan((*sqlHash256)(&sector.Root), &hostKey, &contractID); err != nil {
						return fmt.Errorf("failed to scan sector: %w", err)
					}

					if hostKey.Valid {
						sector.HostKey = (*types.PublicKey)(&hostKey.V)
					}
					if contractID.Valid {
						sector.ContractID = (*types.FileContractID)(&contractID.V)
					}
					results[dbIDMap[slabID]].Sectors = append(results[dbIDMap[slabID]].Sectors, sector)
				}
				return rows.Err()
			})
		}
		if err := tx.Tx.SendBatch(ctx, sectorsBatch).Close(); err != nil {
			return fmt.Errorf("failed to get slab sectors: %w", err)
		}

		return nil
	})
	return results, err
}

// PinSectors pins a batch of sector roots to a given contract. Only sectors
// that are currently on the contract's host or have no host set are updated.
// Sectors that were migrated to a different host in the meantime are skipped.
func (s *Store) PinSectors(contractID types.FileContractID, roots []types.Hash256) error {
	if len(roots) == 0 {
		return nil
	}

	sqlRoots := make([]sqlHash256, len(roots))
	for i, root := range roots {
		sqlRoots[i] = sqlHash256(root)
	}

	return s.transaction(func(ctx context.Context, tx *txn) error {
		var hostID, contractMapID int64
		err := tx.QueryRow(ctx, `
			SELECT c.host_id, csm.id
			FROM contract_sectors_map csm
			INNER JOIN contracts c ON c.contract_id = csm.contract_id
			WHERE csm.contract_id = $1
		`, sqlHash256(contractID)).Scan(&hostID, &contractMapID)
		if errors.Is(err, sql.ErrNoRows) {
			return contracts.ErrNotFound
		} else if err != nil {
			return fmt.Errorf("failed to get contract's host: %w", err)
		}

		rows, err := tx.Query(ctx, `
			SELECT id, host_id, contract_sectors_map_id
			FROM sectors
			WHERE sector_root = ANY($1) AND (host_id IS NULL OR host_id = $2) AND (contract_sectors_map_id IS NULL OR contract_sectors_map_id != $3)
			FOR UPDATE`, sqlRoots, hostID, contractMapID)
		if err != nil {
			return fmt.Errorf("failed to query sectors: %w", err)
		}
		defer rows.Close()

		sectorIDs, _, unpinned, unpinnable, err := scanSectorIDs(rows)
		if err != nil {
			return fmt.Errorf("failed to scan sectors: %w", err)
		}

		if len(sectorIDs) > 0 {
			if _, err := tx.Exec(ctx, `UPDATE sectors SET host_id = $1, contract_sectors_map_id = $2, consecutive_failed_checks = CASE WHEN host_id IS NULL THEN 0 ELSE consecutive_failed_checks END WHERE id = ANY($3)`, hostID, contractMapID, sectorIDs); err != nil {
				return fmt.Errorf("failed to pin sectors: %w", err)
			}
		}
		// pinning trashes roots before appending them, clear the ones that
		// are pinned to the contract now. the others stay trashed since
		// their slab was deleted or migrated
		if _, err := tx.Exec(ctx, `DELETE FROM sector_trash t
			WHERE t.contract_sectors_map_id = $1 AND t.sector_root = ANY($2) AND EXISTS (
				SELECT 1 FROM sectors s WHERE s.sector_root = t.sector_root AND s.contract_sectors_map_id = $1
			)`, contractMapID, sqlRoots); err != nil {
			return fmt.Errorf("failed to clear trash of pinned sectors: %w", err)
		}

		newlyPinned := unpinned + unpinnable
		if newlyPinned > 0 {
			if err := incrementNumPinnedSectors(ctx, tx, newlyPinned); err != nil {
				return fmt.Errorf("failed to update number of pinned sectors: %w", err)
			}
		}
		if unpinned > 0 {
			if err := incrementNumUnpinnedSectors(ctx, tx, -unpinned); err != nil {
				return fmt.Errorf("failed to update number of unpinned sectors: %w", err)
			} else if err := incrementHostUnpinnedSectors(ctx, tx, hostID, -unpinned); err != nil {
				return fmt.Errorf("failed to update host unpinned sectors: %w", err)
			}
		}
		if unpinnable > 0 {
			if err := incrementNumUnpinnableSectors(ctx, tx, -unpinnable); err != nil {
				return fmt.Errorf("failed to update number of unpinnable sectors: %w", err)
			}
		}

		return nil
	})
}

// MarkSectorsUnpinnable sets the host ID for sectors that haven't been pinned
// by the threshold time to NULL.
func (s *Store) MarkSectorsUnpinnable(threshold time.Time) error {
	const batchSize = 1000
	for {
		done, err := s.markSectorsUnpinnableBatch(threshold, batchSize)
		if err != nil {
			return err
		} else if done {
			return nil
		}
	}
}

func (s *Store) markSectorsUnpinnableBatch(threshold time.Time, limit uint64) (bool, error) {
	var done bool
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		done = false // reset on retry
		rows, err := tx.Query(ctx, `
			WITH selected AS (
				SELECT id, host_id
				FROM sectors
				WHERE host_id IS NOT NULL
					AND contract_sectors_map_id IS NULL
					AND uploaded_at <= $1
				LIMIT $2
				FOR UPDATE
			), updated AS (
				UPDATE sectors s
				SET host_id = NULL, consecutive_failed_checks = 0
				FROM selected
				WHERE s.id = selected.id
				RETURNING selected.host_id
			)
			SELECT host_id, COUNT(*) FROM updated GROUP BY host_id`, threshold, limit)
		if err != nil {
			return fmt.Errorf("failed to prune unpinnable sectors: %w", err)
		}
		defer rows.Close()

		var totalUnpinnable int64
		var unpinnedDeltas []unpinnedDelta
		for rows.Next() {
			var hostID, unpinnable int64
			if err := rows.Scan(&hostID, &unpinnable); err != nil {
				return fmt.Errorf("failed to scan unpinnable counts: %w", err)
			}
			unpinnedDeltas = append(unpinnedDeltas, unpinnedDelta{hostID: hostID, delta: -unpinnable})
			totalUnpinnable += unpinnable
		}
		if err := rows.Err(); err != nil {
			return err
		} else if totalUnpinnable == 0 {
			done = true
			return nil
		}

		if err := incrementNumUnpinnableSectors(ctx, tx, totalUnpinnable); err != nil {
			return fmt.Errorf("failed to increment unpinnable sectors: %w", err)
		} else if err := incrementNumUnpinnedSectors(ctx, tx, -totalUnpinnable); err != nil {
			return fmt.Errorf("failed to decrement unpinned sectors: %w", err)
		} else if err := incrementHostsUnpinnedSectors(ctx, tx, unpinnedDeltas); err != nil {
			return fmt.Errorf("failed to update hosts unpinned sectors: %w", err)
		}
		return nil
	})
	return done, err
}

// UnpinnedSectors returns up to 'limit' sectors which have been uploaded to a host but
// not pinned to a contract yet.
func (s *Store) UnpinnedSectors(hostKey types.PublicKey, limit int) ([]types.Hash256, error) {
	roots := make([]types.Hash256, 0, limit)
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		roots = roots[:0] // reuse same slice if transaction retries

		rows, err := tx.Query(ctx, `
			WITH hid AS (
				SELECT id FROM hosts WHERE public_key = $1
			)
			SELECT sector_root
			FROM sectors
				WHERE host_id = (SELECT id FROM hid)
				AND contract_sectors_map_id IS NULL
			ORDER BY uploaded_at ASC
			LIMIT $2
		`, sqlPublicKey(hostKey), limit)
		if err != nil {
			return fmt.Errorf("failed to query sectors: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var root types.Hash256
			err = rows.Scan((*sqlHash256)(&root))
			if err != nil {
				return fmt.Errorf("failed to scan unpinned sector: %w", err)
			}
			roots = append(roots, root)
		}
		return rows.Err()
	})
	return roots, err
}

// UnhealthySlabs returns the IDs of slabs which have at least one sector that
// needs to be migrated. It walks the sectors table by id starting after cursor
// and returns the next cursor to resume from, or 0 once the end is reached.
//
// The condition for such a sector is that it's either not stored on a host or
// it's not pinned to a good contract. Slabs marked unrecoverable are skipped.
//
// NOTE: Subsequent calls to this function do not return the same slabs because
// a minimum of 1 hour must pass between consecutive migration attempts. The
// caller is expected to update the slab with the repair result after the
// migration was attempted.
//
// NOTE: For the sake of scalability, we don't prioritize slabs based on their
// health but walk the sectors table by id, which roughly follows upload order.
func (s *Store) UnhealthySlabs(cursor int64, limit int) (unhealthy []slabs.SlabID, nextCursor int64, err error) {
	start := time.Now()
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		unhealthy = unhealthy[:0] // reuse same slice if transaction retries
		nextCursor = 0            // reset on retry

		const query = `WITH lost AS (
				SELECT id FROM sectors
				WHERE host_id IS NULL AND id > $1
				ORDER BY id LIMIT $2
			), bad AS (
				SELECT sec.id
				FROM contract_sectors_map csm
				JOIN contracts c ON c.contract_id = csm.contract_id
				CROSS JOIN LATERAL (
					SELECT id FROM sectors
					WHERE contract_sectors_map_id = csm.id AND id > $1
					ORDER BY id LIMIT $2
				) sec
				WHERE c.good = FALSE OR c.state NOT IN (0, 1)
			), batch AS (
				SELECT id FROM (SELECT id FROM lost UNION ALL SELECT id FROM bad) u
				ORDER BY id LIMIT $2
			), unhealthy AS (
				SELECT DISTINCT ss.slab_id AS id
				FROM slab_sectors ss
				WHERE ss.sector_id IN (SELECT id FROM batch)
			), claimed AS (
				UPDATE slabs SET next_repair_attempt = $3
				WHERE id IN (
					SELECT id FROM slabs
					WHERE id IN (SELECT id FROM unhealthy) AND next_repair_attempt < NOW() AND unrecoverable_reason IS NULL
					FOR UPDATE SKIP LOCKED
				)
				RETURNING id, digest
			)
			SELECT cur.next_cursor, c.id, c.digest
			FROM (SELECT max(id) AS next_cursor FROM batch) cur
			LEFT JOIN claimed c ON true;`

		rows, err := tx.Query(ctx, query, cursor, limit, time.Now().Add(minRepairBackoff))
		if err != nil {
			return fmt.Errorf("failed to query unhealthy slabs: %w", err)
		}
		defer rows.Close()

		for rows.Next() {
			var nc, slabID sql.NullInt64
			var digest sql.Null[sqlHash256]
			if err := rows.Scan(&nc, &slabID, &digest); err != nil {
				return fmt.Errorf("failed to scan unhealthy slab: %w", err)
			}
			nextCursor = nc.Int64
			if slabID.Valid {
				unhealthy = append(unhealthy, slabs.SlabID(digest.V))
			}
		}
		return rows.Err()
	})
	if err == nil {
		s.log.Debug("unhealthy slabs", zap.Int64("cursor", cursor), zap.Int64("nextCursor", nextCursor), zap.Int("slabs", len(unhealthy)), zap.Duration("elapsed", time.Since(start)))
	}
	return
}

// RecordSlabMigrated updates the database to reflect that a slab was migrated.
// This should be called after a slab was migrated and one or more of its
// sectors were updated.
func (s *Store) RecordSlabMigrated(slabID slabs.SlabID) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		_, err := tx.Exec(ctx, `
			UPDATE object_events
			SET updated_at = NULL
			WHERE object_key IN (
				SELECT DISTINCT o.object_key
				FROM object_slabs os
				INNER JOIN objects o ON os.object_id = o.id
				WHERE os.slab_digest = $1
			)
		`, sqlHash256(slabID))
		if err != nil {
			return fmt.Errorf("failed to update affected object events: %w", err)
		}
		_, err = tx.Exec(ctx, `
			UPDATE space_object_events
			SET updated_at = NULL
			WHERE (space_id, object_key) IN (
				SELECT o.space_id, o.object_key
				FROM space_object_slabs os
				INNER JOIN space_objects o ON os.object_id = o.id
				WHERE os.slab_digest = $1
			)
		`, sqlHash256(slabID))
		if err != nil {
			return fmt.Errorf("failed to update affected space object events: %w", err)
		}
		return nil
	})
}

// MigrateSector updates a sector that was just migrated in the database to be
// linked to the new host identified by 'hostKey'. This will reset the contract
// ID since a freshly migrated sector isn't pinned yet. To pin a sector
// 'PinSectors' is used. If the host is not found, e.g. due to being deleted in
// the meantime, this operation is a no-op. The caller is responsible for
// invoking RecordSlabMigrated once per slab after the batch completes to
// republish the corresponding object_events rows.
func (s *Store) MigrateSector(root types.Hash256, hostKey types.PublicKey) (migrated bool, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		var oldHostID sql.NullInt64
		var contractMapID sql.NullInt64
		err := tx.QueryRow(ctx, `
			SELECT host_id, contract_sectors_map_id
			FROM sectors
			WHERE sector_root = $1
			FOR UPDATE
		`, sqlHash256(root)).Scan(&oldHostID, &contractMapID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil // not migrated
		} else if err != nil {
			return fmt.Errorf("failed to get sector: %w", err)
		}

		var newHostID int64
		err = tx.QueryRow(ctx, `
			UPDATE sectors
			SET host_id = hosts.id, contract_sectors_map_id = NULL, consecutive_failed_checks = 0, num_migrated = num_migrated + 1, uploaded_at=NOW()
			FROM hosts
			WHERE sector_root = $1 AND hosts.public_key = $2
			RETURNING hosts.id
		`, sqlHash256(root), sqlPublicKey(hostKey)).Scan(&newHostID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		} else if err != nil {
			return err
		}

		migrated = true
		if err := incrementNumMigratedSectors(ctx, tx); err != nil {
			return fmt.Errorf("failed to increment number of migrated sectors: %w", err)
		} else if contractMapID.Valid {
			// sector was pinned before, update stats
			if err := incrementNumPinnedSectors(ctx, tx, -1); err != nil {
				return fmt.Errorf("failed to decrement pinned sectors: %w", err)
			} else if err := incrementNumUnpinnedSectors(ctx, tx, 1); err != nil {
				return fmt.Errorf("failed to increment unpinned sectors: %w", err)
			} else if err := incrementHostUnpinnedSectors(ctx, tx, newHostID, 1); err != nil {
				return fmt.Errorf("failed to update host unpinned sectors: %w", err)
			}
		} else if oldHostID.Valid {
			// sector was unpinned before, update host stats
			if err := incrementHostUnpinnedSectors(ctx, tx, oldHostID.Int64, -1); err != nil {
				return fmt.Errorf("failed to update old host unpinned sectors: %w", err)
			} else if err := incrementHostUnpinnedSectors(ctx, tx, newHostID, 1); err != nil {
				return fmt.Errorf("failed to update new host unpinned sectors: %w", err)
			}
		} else {
			// sector was unpinnable before, update stats
			if err := incrementNumUnpinnableSectors(ctx, tx, -1); err != nil {
				return fmt.Errorf("failed to decrement unpinnable sectors: %w", err)
			} else if err := incrementNumUnpinnedSectors(ctx, tx, 1); err != nil {
				return fmt.Errorf("failed to increment unpinned sectors: %w", err)
			} else if err := incrementHostUnpinnedSectors(ctx, tx, newHostID, 1); err != nil {
				return fmt.Errorf("failed to update host unpinned sectors: %w", err)
			}
		}

		return nil
	})
	return
}

// detachLostSectors detaches the given sectors from their host and contract
// and trashes them. The sector trash trigger is only skipped for the duration
// of the update so later statements in the transaction still trash sectors.
func detachLostSectors(ctx context.Context, tx *txn, sectorIDs []int64) error {
	if _, err := tx.Exec(ctx, sqlSkipSectorTrash); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `WITH detached AS (
		UPDATE sectors SET host_id = NULL, contract_sectors_map_id = NULL
		WHERE id = ANY($1)
		RETURNING OLD.contract_sectors_map_id, OLD.sector_root
	)
	INSERT INTO sector_trash (contract_sectors_map_id, sector_root)
	SELECT contract_sectors_map_id, sector_root FROM detached WHERE contract_sectors_map_id IS NOT NULL
	ON CONFLICT (contract_sectors_map_id, sector_root) DO UPDATE SET id = EXCLUDED.id`, sectorIDs); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `SET LOCAL indexd.skip_sector_trash = 'off'`)
	return err
}

func updateSectorStats(ctx context.Context, tx *txn, pinnedDelta, unpinnedDelta, unpinnableDelta, lostDelta int64) error {
	if err := incrementNumPinnedSectors(ctx, tx, pinnedDelta); err != nil {
		return fmt.Errorf("failed to update pinned sectors: %w", err)
	}
	if err := incrementNumUnpinnedSectors(ctx, tx, unpinnedDelta); err != nil {
		return fmt.Errorf("failed to update unpinned sectors: %w", err)
	}
	if err := incrementNumUnpinnableSectors(ctx, tx, unpinnableDelta); err != nil {
		return fmt.Errorf("failed to update unpinnable sectors: %w", err)
	}
	if err := incrementNumSectorsLost(ctx, tx, uint64(lostDelta)); err != nil {
		return fmt.Errorf("failed to update sectors lost: %w", err)
	}

	return nil
}

// scanSectorIDs scans sector IDs from the given rows. It also counts how many
// of the sectors are currently pinned, unpinned, and unpinnable.
func scanSectorIDs(rows *rows) (sectorIDs []int64, pinned, unpinned, unpinnable int64, err error) {
	for rows.Next() {
		var sectorID int64
		var hostID sql.NullInt64
		var contractMapID sql.NullInt64
		if err := rows.Scan(&sectorID, &hostID, &contractMapID); err != nil {
			return nil, 0, 0, 0, fmt.Errorf("failed to scan sector row: %w", err)
		} else if contractMapID.Valid {
			pinned++
		} else if hostID.Valid {
			unpinned++
		} else {
			unpinnable++
		}
		sectorIDs = append(sectorIDs, sectorID)
	}
	err = rows.Err()
	return
}

// scanLostSectorIDs scans sector IDs from the given rows. It also counts how
// many of the sectors are currently pinned and unpinned as well as how many
// count as lost for the host, i.e. are unpinned or pinned to a contract that
// has not reached its proof height yet.
//
// Unpinned sectors always count as lost because [Store.MarkSectorsUnpinnable]
// detaches sectors from their host once they have been unpinned for longer
// than the retention window, so any unpinned sector that still has a host is
// implicitly within the window the host is expected to retain it for.
func scanLostSectorIDs(rows *rows) (sectorIDs []int64, pinned, unpinned, lost int64, err error) {
	for rows.Next() {
		var sectorID int64
		var contractMapID sql.NullInt64
		var isLost bool
		if err := rows.Scan(&sectorID, &contractMapID, &isLost); err != nil {
			return nil, 0, 0, 0, fmt.Errorf("failed to scan sector row: %w", err)
		}
		if contractMapID.Valid {
			pinned++
		} else {
			unpinned++
		}
		if isLost {
			lost++
		}
		sectorIDs = append(sectorIDs, sectorID)
	}
	err = rows.Err()
	return
}
