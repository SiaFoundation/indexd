package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"go.sia.tech/core/types"
	"go.sia.tech/indexd/slabs"
)

// assertObjectNotBlocked returns slabs.ErrObjectBlocked if the given object key
// is on the blocklist.
func assertObjectNotBlocked(ctx context.Context, tx *txn, objectKey types.Hash256) error {
	var blocked bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM blocked_objects WHERE object_key = $1)`, sqlHash256(objectKey)).Scan(&blocked); err != nil {
		return fmt.Errorf("failed to check blocklist: %w", err)
	} else if blocked {
		return slabs.ErrObjectBlocked
	}
	return nil
}

// sqlObjectHeld returns a condition that is true while the object key in the
// given column is under an unexpired preservation hold.
func sqlObjectHeld(column string) string {
	return `EXISTS (SELECT 1 FROM blocked_objects b WHERE b.object_key = ` + column + ` AND b.preserve_until > NOW())`
}

// objectHeld reports whether the object key is under an unexpired preservation
// hold. Lock the object's row before calling it.
func objectHeld(ctx context.Context, tx *txn, objectKey types.Hash256) (held bool, err error) {
	if err := tx.QueryRow(ctx, `SELECT `+sqlObjectHeld("$1"), sqlHash256(objectKey)).Scan(&held); err != nil {
		return false, fmt.Errorf("failed to check preservation hold: %w", err)
	}
	return held, nil
}

// BlockObject adds the given object key to the blocklist. If the key is already
// blocked its reason is updated. A non-nil preserveUntil places a preservation
// hold on the object until that time. Blocking an already blocked key never
// shortens or clears an existing hold. Newly blocking a key republishes its
// object events.
func (s *Store) BlockObject(objectKey types.Hash256, reason string, preserveUntil *time.Time) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		// lock the key's objects so deletions see the hold
		if preserveUntil != nil {
			if _, err := tx.Exec(ctx, `SELECT id FROM objects WHERE object_key = $1 ORDER BY id FOR UPDATE`, sqlHash256(objectKey)); err != nil {
				return fmt.Errorf("failed to lock objects: %w", err)
			} else if _, err := tx.Exec(ctx, `SELECT id FROM space_objects WHERE object_key = $1 ORDER BY id FOR UPDATE`, sqlHash256(objectKey)); err != nil {
				return fmt.Errorf("failed to lock space objects: %w", err)
			}
		}

		// GREATEST ignores NULLs, keeping the later hold. xmax is non-zero
		// if the row already existed.
		var alreadyBlocked bool
		err := tx.QueryRow(ctx, `
			INSERT INTO blocked_objects (object_key, reason, preserve_until)
			VALUES ($1, $2, $3)
			ON CONFLICT (object_key) DO UPDATE SET
				reason = EXCLUDED.reason,
				preserve_until = GREATEST(blocked_objects.preserve_until, EXCLUDED.preserve_until)
			RETURNING (xmax <> 0)
		`, sqlHash256(objectKey), reason, preserveUntil).Scan(&alreadyBlocked)
		if err != nil {
			return fmt.Errorf("failed to block object: %w", err)
		} else if alreadyBlocked {
			return nil // already published as blocked
		}
		return unpublishObjectEvents(ctx, tx, objectKey)
	})
}

// unpublishObjectEvents clears the position of the key's object events so the
// publisher republishes them.
func unpublishObjectEvents(ctx context.Context, tx *txn, objectKey types.Hash256) error {
	if _, err := tx.Exec(ctx, `
		UPDATE object_events
		SET updated_at = NULL
		WHERE object_key = $1
	`, sqlHash256(objectKey)); err != nil {
		return fmt.Errorf("failed to unpublish object events: %w", err)
	} else if _, err := tx.Exec(ctx, `
		UPDATE space_object_events
		SET updated_at = NULL
		WHERE object_key = $1
	`, sqlHash256(objectKey)); err != nil {
		return fmt.Errorf("failed to unpublish space object events: %w", err)
	}
	return nil
}

// UnblockObject removes an object key from the blocklist. Unblocking a key that
// is not blocked is a no-op.
func (s *Store) UnblockObject(objectKey types.Hash256) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		res, err := tx.Exec(ctx, `DELETE FROM blocked_objects WHERE object_key = $1`, sqlHash256(objectKey))
		if err != nil {
			return fmt.Errorf("failed to unblock object: %w", err)
		} else if res.RowsAffected() == 0 {
			return nil // nothing was blocked, so there is no event to republish
		}
		return unpublishObjectEvents(ctx, tx, objectKey)
	})
}

// BlockedObject returns the blocklist entry for the given object key.
func (s *Store) BlockedObject(objectKey types.Hash256) (obj slabs.BlockedObject, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		err := tx.QueryRow(ctx, `
			SELECT object_key, reason, created_at, preserve_until
			FROM blocked_objects
			WHERE object_key = $1
		`, sqlHash256(objectKey)).Scan((*sqlHash256)(&obj.Key), &obj.Reason, &obj.CreatedAt, &obj.PreserveUntil)
		if errors.Is(err, sql.ErrNoRows) {
			return slabs.ErrObjectNotBlocked
		} else if err != nil {
			return fmt.Errorf("failed to get blocked object: %w", err)
		}
		return nil
	})
	return
}

// BlockedObjects returns a paginated list of the blocked object keys, most
// recently blocked first.
func (s *Store) BlockedObjects(offset, limit int) (blocked []slabs.BlockedObject, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		blocked = blocked[:0] // reuse same slice if transaction retries

		rows, err := tx.Query(ctx, `
			SELECT object_key, reason, created_at, preserve_until
			FROM blocked_objects
			ORDER BY created_at DESC, object_key ASC
			LIMIT $1 OFFSET $2
		`, limit, offset)
		if err != nil {
			return fmt.Errorf("failed to query blocklist: %w", err)
		}
		defer rows.Close()

		for rows.Next() {
			var obj slabs.BlockedObject
			if err := rows.Scan((*sqlHash256)(&obj.Key), &obj.Reason, &obj.CreatedAt, &obj.PreserveUntil); err != nil {
				return fmt.Errorf("failed to scan blocked object: %w", err)
			}
			blocked = append(blocked, obj)
		}
		return rows.Err()
	})
	return
}
