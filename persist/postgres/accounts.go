package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/accounts"
)

// sqlAccountReady returns a boolean expression that is true when the account
// aliased as "a" is funded on at least the number of distinct hosts bound to
// thresholdParam, either directly or through an attached pool.
func sqlAccountReady(thresholdParam string) string {
	return `((SELECT COUNT(*) FROM (
	SELECT pa.host_id
	FROM pool_attachments pa
	INNER JOIN pool_hosts ph ON ph.pool_id = pa.pool_id AND ph.host_id = pa.host_id
	WHERE pa.account_id = a.id AND ph.consecutive_failed_funds = 0
	UNION
	SELECT ah.host_id
	FROM account_hosts ah
	WHERE ah.account_id = a.id AND ah.consecutive_failed_funds = 0
	LIMIT ` + thresholdParam + `
) ready) >= ` + thresholdParam + `)`
}

// sqlAccountColumns returns the columns scanned by scanAccount. It expects the
// aliases a (accounts), ak (app_connect_keys) and q (quotas).
func sqlAccountColumns(thresholdParam string) string {
	return `a.public_key, ak.app_key, a.max_pinned_data, q.max_pinned_data, ak.pinned_data, a.pinned_data, a.pinned_size, ` + sqlAccountReady(thresholdParam) + `, a.app_id, a.name, a.description, a.logo_url, a.service_url, a.friendly_name, a.friendly_description, a.last_used`
}

// Accounts returns a list of account keys.
func (s *Store) Accounts(offset, limit int, opts ...accounts.QueryAccountsOpt) (accs []accounts.Account, err error) {
	if err := validateOffsetLimit(offset, limit); err != nil {
		return nil, err
	} else if limit == 0 {
		return nil, nil
	}

	var queryOpts accounts.QueryAccountsOptions
	for _, opt := range opts {
		opt(&queryOpts)
	}

	orderClause, err := buildAccountOrderByClause(queryOpts.Sorting)
	if err != nil {
		return nil, err
	}

	if err := s.transaction(func(ctx context.Context, tx *txn) (err error) {
		accs = accs[:0] // reuse same slice if transaction retries

		var connectKeyID sql.NullInt64
		if queryOpts.ConnectKey != nil {
			if err := tx.QueryRow(ctx, `SELECT id FROM app_connect_keys WHERE app_key = $1`, *queryOpts.ConnectKey).Scan(&connectKeyID); errors.Is(err, sql.ErrNoRows) {
				return accounts.ErrKeyNotFound
			} else if err != nil {
				return fmt.Errorf("failed to get connect key ID: %w", err)
			}
		}

		rows, err := tx.Query(ctx, fmt.Sprintf(`
			SELECT %s
			FROM accounts a
			INNER JOIN app_connect_keys ak ON ak.id = a.connect_key_id
			INNER JOIN quotas q ON q.name = ak.quota_name
			WHERE a.deleted_at IS NULL AND
			($1::integer IS NULL OR connect_key_id = $1::integer)
			%s
			LIMIT $2 OFFSET $3
			`, sqlAccountColumns("$4"), orderClause), connectKeyID, limit, offset, accounts.ReadyHostThreshold)
		if err != nil {
			return fmt.Errorf("failed to query accounts: %w", err)
		}
		defer rows.Close()

		for rows.Next() {
			account, err := scanAccount(rows)
			if err != nil {
				return fmt.Errorf("failed to scan account key: %w", err)
			}
			accs = append(accs, account)
		}
		return rows.Err()
	}); err != nil {
		return nil, err
	}

	return accs, nil
}

// Account returns information about the account with the given public key.
func (s *Store) Account(ak types.PublicKey) (accounts.Account, error) {
	var account accounts.Account
	account.AccountKey = proto.Account(ak) // no need to fetch key
	err := s.transaction(func(ctx context.Context, tx *txn) (err error) {
		account, err = scanAccount(tx.QueryRow(ctx, `SELECT `+sqlAccountColumns("$2")+`
FROM accounts a
INNER JOIN app_connect_keys ak ON ak.id = a.connect_key_id
INNER JOIN quotas q ON q.name = ak.quota_name
WHERE public_key = $1`, sqlPublicKey(ak), accounts.ReadyHostThreshold))
		return err
	})
	return account, err
}

// HasAccount reports whether an account with the given public key exists and
// has not been soft-deleted. As a side effect, when the account exists its
// last_used timestamp is bumped to NOW() so we can track active accounts.
func (s *Store) HasAccount(ak types.PublicKey) (bool, error) {
	var exists bool
	if err := s.transaction(func(ctx context.Context, tx *txn) error {
		err := tx.QueryRow(ctx, `UPDATE accounts SET last_used = NOW() WHERE public_key = $1 AND deleted_at IS NULL RETURNING TRUE`, sqlPublicKey(ak)).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}); err != nil {
		return false, fmt.Errorf("failed to check if account exists: %w", err)
	}
	return exists, nil
}

// DeleteAccount soft deletes the account in the database with the given account
// key. The account's pinned totals are reclaimed from its connect key
// immediately so freed space is reflected right away; the account's objects,
// slabs and the row itself are cleaned up later by PruneAccounts.
func (s *Store) DeleteAccount(acc proto.Account) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		// mark the account deleted and decrement the connect key's pinned totals
		// by the account's current usage
		var deleted bool
		err := tx.QueryRow(ctx, `
WITH deleted AS (
	UPDATE accounts SET deleted_at = NOW()
	WHERE public_key = $1 AND deleted_at IS NULL
	RETURNING connect_key_id, pinned_data, pinned_size
)
UPDATE app_connect_keys ack
SET pinned_data = ack.pinned_data - deleted.pinned_data,
	pinned_size = ack.pinned_size - deleted.pinned_size
FROM deleted
WHERE ack.id = deleted.connect_key_id
RETURNING TRUE`, sqlPublicKey(acc)).Scan(&deleted)
		if errors.Is(err, sql.ErrNoRows) {
			return accounts.ErrNotFound
		} else if err != nil {
			return fmt.Errorf("failed to delete account: %w", err)
		}
		return nil
	})
}

// UpdateAccount updates the given account with any non-null fields provided.
func (s *Store) UpdateAccount(ak types.PublicKey, updates accounts.UpdateAccountRequest) error {
	if updates.MaxPinnedData == nil && updates.FriendlyName == nil && updates.FriendlyDescription == nil {
		return nil // no changes
	}
	return s.transaction(func(ctx context.Context, tx *txn) error {
		// nil fields leave the column unchanged
		res, err := tx.Exec(ctx, `
			UPDATE accounts SET
				max_pinned_data = COALESCE($1, max_pinned_data),
				friendly_name = COALESCE($2, friendly_name),
				friendly_description = COALESCE($3, friendly_description)
			WHERE public_key = $4 AND deleted_at IS NULL`, updates.MaxPinnedData, updates.FriendlyName, updates.FriendlyDescription, sqlPublicKey(ak))
		if err != nil {
			return fmt.Errorf("failed to update account: %w", err)
		} else if res.RowsAffected() != 1 {
			return accounts.ErrNotFound
		}
		return nil
	})
}

// resumePruning makes an account skipped by PruneAccounts eligible again. Call
// it after removing one of the account's held objects.
func resumePruning(ctx context.Context, tx *txn, accountID int64) error {
	if _, err := tx.Exec(ctx, `UPDATE accounts SET prune_skipped = FALSE WHERE id = $1 AND prune_skipped`, accountID); err != nil {
		return fmt.Errorf("failed to resume pruning: %w", err)
	}
	return nil
}

// PruneAccounts deletes up to `limit` combined objects, spaces, object events,
// invitations, memberships, and slab associations from one soft-deleted account.
// Once no objects remain, the slab associations are
// removed and the slabs queued for background deletion by PruneDeletedSlabs.
// Once no slab associations remain the account is hard deleted. Returns
// accounts.ErrNotFound when no soft-deleted accounts are pending.
// Held objects, and what they need, are kept until their hold is lifted.
func (s *Store) PruneAccounts(limit int) error {
	if limit < 0 {
		return errors.New("limit can not be negative")
	}

	return s.transaction(func(ctx context.Context, tx *txn) error {
		remaining := limit // reset per transaction attempt

		// a skipped account is picked again once one of its objects is unheld
		var accountID int64
		err := tx.QueryRow(ctx, `SELECT a.id FROM accounts a
 WHERE a.deleted_at IS NOT NULL AND (
  NOT a.prune_skipped
  OR EXISTS (SELECT 1 FROM objects o WHERE o.account_id = a.id AND NOT `+sqlObjectHeld("o.object_key")+`)
  OR EXISTS (SELECT 1 FROM space_objects o JOIN spaces s ON s.id = o.space_id WHERE s.owner_account_id = a.id AND NOT `+sqlObjectHeld("o.object_key")+`)
 )
 ORDER BY a.deleted_at LIMIT 1`).Scan(&accountID)
		if errors.Is(err, sql.ErrNoRows) {
			return accounts.ErrNotFound
		} else if err != nil {
			return fmt.Errorf("failed to find an account to delete: %w", err)
		}

		// lock each batch before deleting it so the delete sees new holds
		for _, query := range []struct{ lock, delete string }{
			{
				lock: `SELECT o.id FROM objects o
 WHERE o.account_id = $1 AND NOT ` + sqlObjectHeld("o.object_key") + `
 ORDER BY o.id LIMIT $2 FOR UPDATE`,
				delete: `DELETE FROM objects o WHERE o.id = ANY($1) AND NOT ` + sqlObjectHeld("o.object_key"),
			},
			{
				lock: `SELECT o.id FROM space_objects o JOIN spaces s ON s.id = o.space_id
 WHERE s.owner_account_id = $1 AND NOT ` + sqlObjectHeld("o.object_key") + `
 ORDER BY o.id LIMIT $2 FOR UPDATE OF o`,
				delete: `DELETE FROM space_objects o WHERE o.id = ANY($1) AND NOT ` + sqlObjectHeld("o.object_key"),
			},
		} {
			if remaining == 0 {
				break
			}
			rows, err := tx.Query(ctx, query.lock, accountID, remaining)
			if err != nil {
				return fmt.Errorf("failed to lock account objects: %w", err)
			}
			ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
			if err != nil {
				return fmt.Errorf("failed to collect account objects: %w", err)
			}
			res, err := tx.Exec(ctx, query.delete, ids)
			if err != nil {
				return fmt.Errorf("failed to prune account objects: %w", err)
			}
			remaining -= int(res.RowsAffected())
		}

		for _, query := range []string{
			`DELETE FROM space_invitations WHERE (space_id, account_id) IN (
 SELECT i.space_id, i.account_id FROM space_invitations i JOIN spaces s ON s.id = i.space_id
 WHERE s.owner_account_id = $1 OR i.inviter_account_id = $1 OR i.account_id = $1
 ORDER BY i.space_id, i.account_id LIMIT $2
)`,
			`DELETE FROM space_members WHERE (space_id, account_id) IN (
 SELECT m.space_id, m.account_id FROM space_members m JOIN spaces s ON s.id = m.space_id
 WHERE s.owner_account_id = $1 OR m.account_id = $1
 ORDER BY m.space_id, m.account_id LIMIT $2
)`,
			// keep slab associations used by the space's held objects
			`DELETE FROM space_slabs WHERE (space_id, slab_id) IN (
 SELECT p.space_id, p.slab_id FROM space_slabs p JOIN slabs sl ON sl.id = p.slab_id
 WHERE p.account_id = $1 AND NOT EXISTS (
  SELECT 1 FROM space_objects o JOIN space_object_slabs os ON os.object_id = o.id
  WHERE o.space_id = p.space_id AND os.slab_digest = sl.digest
 )
 ORDER BY p.space_id, p.slab_id LIMIT $2
)`,
			`UPDATE space_slabs SET uploader_account_id = NULL WHERE (space_id, slab_id) IN (
 SELECT space_id, slab_id FROM space_slabs WHERE uploader_account_id = $1 ORDER BY space_id, slab_id LIMIT $2
)`,
			`DELETE FROM space_object_events WHERE (space_id, object_key) IN (
 SELECT e.space_id, e.object_key FROM space_object_events e JOIN spaces s ON s.id = e.space_id
 WHERE s.owner_account_id = $1 ORDER BY e.space_id, e.object_key LIMIT $2
)`,
			// keep spaces with held objects since deletes cascade
			`DELETE FROM spaces WHERE id IN (
 SELECT s.id FROM spaces s WHERE s.owner_account_id = $1
 AND NOT EXISTS (SELECT 1 FROM space_objects o WHERE o.space_id = s.id)
 ORDER BY s.id LIMIT $2
)`,
			`DELETE FROM object_events WHERE account_id = $1 AND object_key IN (
 SELECT object_key FROM object_events WHERE account_id = $1 ORDER BY object_key LIMIT $2
)`,
			// keep slab associations used by the account's held objects
			`
			WITH deleted AS (
				DELETE FROM account_slabs
				WHERE account_id = $1 AND slab_id IN (
					SELECT a.slab_id FROM account_slabs a
					JOIN slabs sl ON sl.id = a.slab_id
					WHERE a.account_id = $1
					AND NOT EXISTS (
						SELECT 1 FROM objects o
						JOIN object_slabs os ON os.object_id = o.id
						WHERE o.account_id = $1 AND os.slab_digest = sl.digest
					)
					AND NOT EXISTS (SELECT 1 FROM space_slabs p WHERE p.account_id = $1 AND p.slab_id = a.slab_id)
					AND NOT EXISTS (
						SELECT 1 FROM spaces s
						JOIN space_objects o ON o.space_id = s.id
						JOIN space_object_slabs os ON os.object_id = o.id
						WHERE s.owner_account_id = $1 AND os.slab_digest = sl.digest
					)
					ORDER BY a.slab_id
					LIMIT $2
				)
				RETURNING slab_id
			)
			INSERT INTO slab_deletion_queue (slab_id)
			SELECT slab_id FROM deleted;`,
		} {
			if remaining == 0 {
				break
			}
			res, err := tx.Exec(ctx, query, accountID, remaining)
			if err != nil {
				return fmt.Errorf("failed to prune account data: %w", err)
			}
			remaining -= int(res.RowsAffected())
		}

		// skip the account once only held data remains
		var hasData bool
		if remaining > 0 {
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM objects WHERE account_id = $1)
 OR EXISTS (SELECT 1 FROM spaces WHERE owner_account_id = $1)
 OR EXISTS (SELECT 1 FROM account_slabs WHERE account_id = $1)`, accountID).Scan(&hasData); err != nil {
				return fmt.Errorf("failed to check for remaining account data: %w", err)
			}
		}
		if remaining == 0 || hasData {
			if _, err := tx.Exec(ctx, `UPDATE accounts SET prune_skipped = $2 WHERE id = $1 AND prune_skipped <> $2`, accountID, hasData); err != nil {
				return fmt.Errorf("failed to update prune skip: %w", err)
			}
			return nil
		}

		// no slabs left; hard delete the account. its connect key's pinned
		// totals were already reclaimed when the account was soft deleted
		if _, err := tx.Exec(ctx, `DELETE FROM accounts WHERE id = $1`, accountID); err != nil {
			return fmt.Errorf("failed to delete account: %w", err)
		} else if err := incrementNumAccounts(ctx, tx, -1); err != nil {
			return fmt.Errorf("failed to decrement account count: %w", err)
		}

		return nil
	})
}

// PruneDeletedSlabs processes up to `limit` queued entries, deleting any of
// their slabs that are no longer pinned by an account along with their orphaned
// sectors. It returns the number of entries processed so callers can prune the
// queue until it returns 0.
func (s *Store) PruneDeletedSlabs(limit int) (int, error) {
	if limit < 0 {
		return 0, errors.New("limit can not be negative")
	}

	var processed int
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		processed = 0 // reset per transaction attempt

		// read a batch of queue rows; only the rows we read are deleted (by id),
		// so a row appended after this read waits for a later pass
		rows, err := tx.Query(ctx, `SELECT id, slab_id FROM slab_deletion_queue ORDER BY id LIMIT $1`, limit)
		if err != nil {
			return fmt.Errorf("failed to query slabs for deletion: %w", err)
		}

		var queueIDs []int64
		var slabIDs []int64
		seen := make(map[int64]struct{})
		for rows.Next() {
			var id, slabID int64
			if err := rows.Scan(&id, &slabID); err != nil {
				rows.Close()
				return fmt.Errorf("failed to scan queued slab: %w", err)
			}
			queueIDs = append(queueIDs, id)
			if _, ok := seen[slabID]; !ok {
				seen[slabID] = struct{}{}
				slabIDs = append(slabIDs, slabID)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("failed to get slabs for deletion: %w", err)
		}

		if len(queueIDs) == 0 {
			return nil
		}

		if err := s.deleteOrphanedSlabs(ctx, tx, slabIDs); err != nil {
			return fmt.Errorf("failed to delete orphaned slabs: %w", err)
		}

		// clear only the rows we read
		if _, err := tx.Exec(ctx, `DELETE FROM slab_deletion_queue WHERE id = ANY($1)`, queueIDs); err != nil {
			return fmt.Errorf("failed to clear queued slabs: %w", err)
		}

		processed = len(queueIDs)
		return nil
	})
	return processed, err
}

func addAccount(ctx context.Context, tx *txn, connectKey string, account types.PublicKey, meta accounts.AppMeta, opts ...accounts.AddAccountOption) error {
	aao := accounts.AddAccountOptions{
		MaxPinnedData: math.MaxInt64, // no limit by default
	}
	for _, opt := range opts {
		opt(&aao)
	}

	var connectKeyID int64
	if err := tx.QueryRow(ctx, `SELECT id FROM app_connect_keys WHERE app_key = $1`, connectKey).Scan(&connectKeyID); errors.Is(err, sql.ErrNoRows) {
		return accounts.ErrKeyNotFound
	} else if err != nil {
		return fmt.Errorf("failed to get app connect key ID: %w", err)
	}

	res, err := tx.Exec(ctx, `INSERT INTO accounts (public_key, connect_key_id, max_pinned_data, app_id, name, description, logo_url, service_url) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING`, sqlPublicKey(account), connectKeyID, aao.MaxPinnedData, sqlHash256(meta.ID), meta.Name, meta.Description, meta.LogoURL, meta.ServiceURL)
	if err != nil {
		return fmt.Errorf("failed to add account: %w", err)
	} else if res.RowsAffected() == 0 {
		return accounts.ErrExists
	}
	if _, err := tx.Exec(ctx, `UPDATE pools SET accounts_seq = accounts_seq + 1 WHERE connect_key_id = $1`, connectKeyID); err != nil {
		return fmt.Errorf("failed to bump pool accounts sequence: %w", err)
	}
	if err := incrementNumAccounts(ctx, tx, 1); err != nil {
		return fmt.Errorf("failed to increment registered accounts: %w", err)
	}
	return nil
}

func scanAccount(s scanner) (account accounts.Account, err error) {
	err = s.Scan(
		(*sqlPublicKey)(&account.AccountKey),
		&account.ConnectKey,
		&account.MaxPinnedData,
		&account.QuotaMaxPinnedData,
		&account.ConnectKeyPinnedData,
		&account.PinnedData,
		&account.PinnedSize,
		&account.Ready,
		(*sqlHash256)(&account.App.ID),
		&account.App.Name,
		&account.App.Description,
		&account.App.LogoURL,
		&account.App.ServiceURL,
		&account.FriendlyName,
		&account.FriendlyDescription,
		&account.LastUsed,
	)
	return
}

func buildAccountOrderByClause(sorts []accounts.AccountSortOpt) (string, error) {
	// a.id breaks ties so pagination is deterministic
	if len(sorts) == 0 {
		return "ORDER BY a.id", nil
	}

	sortMapping := map[string]string{
		"lastUsed": "a.last_used",
	}

	parts := make([]string, 0, len(sorts)+1)
	for _, sort := range sorts {
		column, ok := sortMapping[sort.Field]
		if !ok {
			return "", fmt.Errorf("%w: invalid sort column: %q, must be one of %v", accounts.ErrInvalidSortField, sort.Field, slices.Collect(maps.Keys(sortMapping)))
		}

		if sort.Descending {
			parts = append(parts, fmt.Sprintf("%s DESC", column))
		} else {
			parts = append(parts, fmt.Sprintf("%s ASC", column))
		}
	}

	parts = append(parts, "a.id")
	return "ORDER BY " + strings.Join(parts, ", "), nil
}
