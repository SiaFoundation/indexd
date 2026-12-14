package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/slabs"
)

const sqlObjectsByKey = `
	SELECT id, object_key, encrypted_data_key, encrypted_meta_key, encrypted_metadata, data_signature, meta_signature, created_at, updated_at, size
	FROM objects
	WHERE account_id = $1 AND object_key = ANY($2::bytea[])`

const sqlObjectSlabs = `
	SELECT object_slabs.object_id, slabs.id, slab_offset, slab_length, slabs.encryption_key, slabs.min_shards, slabs.version
	FROM object_slabs
	JOIN slabs ON slabs.digest = object_slabs.slab_digest`

const sqlUnrecoverableObjects = `
	SELECT DISTINCT os.object_id
	FROM object_slabs os
	JOIN slabs s ON s.digest = os.slab_digest
	WHERE os.object_id = ANY($1) AND s.unrecoverable_reason IS NOT NULL`

const sqlUnrecoverableSpaceObjects = `
	SELECT DISTINCT os.object_id
	FROM space_object_slabs os
	JOIN slabs s ON s.digest = os.slab_digest
	WHERE os.object_id = ANY($1) AND s.unrecoverable_reason IS NOT NULL`

// A dbObject is an object row and its IDs. The row holds everything but the
// slabs, which are loaded separately.
type dbObject struct {
	id  int64
	key types.Hash256
	slabs.SealedObjectWithoutSlabs
}

// SharedObject retrieves the shared object with the given key for the given account.
func (s *Store) SharedObject(key types.Hash256) (obj slabs.SharedObject, _ error) {
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		obj = slabs.SharedObject{} // reset if transaction retries

		if err := assertObjectNotBlocked(ctx, tx, key); err != nil {
			return err
		}

		var objID int64
		err := tx.QueryRow(ctx, `SELECT id FROM objects WHERE object_key = $1
		`, sqlHash256(key)).Scan(&objID)
		if errors.Is(err, sql.ErrNoRows) {
			return slabs.ErrObjectNotFound
		} else if err != nil {
			return fmt.Errorf("failed to query shared object: %w", err)
		}

		return loadObjectSlabs(ctx, tx, map[int64]*[]slabs.SlabSlice{objID: &obj.Slabs})
	})
	return obj, err
}

// Object retrieves the object with the given key for the given account.
func (s *Store) Object(account proto.Account, key types.Hash256) (obj slabs.SealedObject, _ error) {
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		accountID, _, err := accountID(ctx, tx, account)
		if err != nil {
			return err
		}

		if err := assertObjectNotBlocked(ctx, tx, key); err != nil {
			return err
		}

		rows, err := tx.Query(ctx, sqlObjectsByKey, accountID, []sqlHash256{sqlHash256(key)})
		if err != nil {
			return fmt.Errorf("failed to query object: %w", err)
		}
		o, err := pgx.CollectExactlyOneRow(rows, scanObject)
		if errors.Is(err, sql.ErrNoRows) {
			return slabs.ErrObjectNotFound
		} else if err != nil {
			return fmt.Errorf("failed to query object: %w", err)
		}

		var objectSlabs []slabs.SlabSlice
		if err := loadObjectSlabs(ctx, tx, map[int64]*[]slabs.SlabSlice{o.id: &objectSlabs}); err != nil {
			return err
		}
		obj = *o.WithSlabs(objectSlabs)
		return nil
	})
	return obj, err
}

// ListObjects lists object events for the given account that were published
// after the given cursor.
func (s *Store) ListObjects(account proto.Account, cursor slabs.Cursor, limit int) (events []slabs.ObjectEvent, err error) {
	err = s.readSnapshot(func(ctx context.Context, tx *txn) error {
		accountID, _, err := accountID(ctx, tx, account)
		if err != nil {
			return err
		}

		page, eventByID, err := listObjectEvents(ctx, tx, accountID, cursor, limit, false)
		if err != nil {
			return err
		}

		pageSlabs := make([][]slabs.SlabSlice, len(page))
		objectSlabs := make(map[int64]*[]slabs.SlabSlice, len(eventByID))
		for id, i := range eventByID {
			objectSlabs[id] = &pageSlabs[i]
		}
		if err := loadObjectSlabs(ctx, tx, objectSlabs); err != nil {
			return err
		}

		events = make([]slabs.ObjectEvent, len(page))
		for i, event := range page {
			events[i] = slabs.ObjectEvent{
				Key:           event.Key,
				Deleted:       event.Deleted,
				Unrecoverable: event.Unrecoverable,
				UpdatedAt:     event.UpdatedAt,
			}
			if event.Object != nil {
				events[i].Object = event.Object.WithSlabs(pageSlabs[i])
			}
		}
		return nil
	})
	return
}

// ListObjectsWithoutSlabs lists object events without their slabs, which are
// paginated separately with ObjectSlabs.
func (s *Store) ListObjectsWithoutSlabs(account proto.Account, cursor slabs.Cursor, limit int, opts ...slabs.ListObjectsOpt) (events []slabs.ObjectEventWithoutSlabs, err error) {
	var listOpts slabs.ListObjectsOptions
	for _, opt := range opts {
		opt(&listOpts)
	}

	err = s.readSnapshot(func(ctx context.Context, tx *txn) error {
		accountID, _, err := accountID(ctx, tx, account)
		if err != nil {
			return err
		}

		events, _, err = listObjectEvents(ctx, tx, accountID, cursor, limit, listOpts.IncludeBlocked)
		return err
	})
	return
}

// listObjectEvents returns the page of object events selected by the cursor
// and the index of each non-deleted event's object keyed by its database ID,
// so the objects' slabs can be loaded separately. Blocked objects are omitted
// unless includeBlocked is set.
func listObjectEvents(ctx context.Context, tx *txn, accountID int64, cursor slabs.Cursor, limit int, includeBlocked bool) (events []slabs.ObjectEventWithoutSlabs, eventByID map[int64]int, err error) {
	rows, err := tx.Query(ctx, `
		SELECT oe.object_key, oe.was_deleted, b.object_key IS NOT NULL AS blocked, oe.updated_at
		FROM object_events oe
		LEFT JOIN blocked_objects b ON b.object_key = oe.object_key
		WHERE oe.account_id = $1
		  AND (oe.updated_at, oe.object_key) > ($2, $3)
		  AND ($5::boolean OR b.object_key IS NULL)
		ORDER BY oe.updated_at ASC, oe.object_key ASC
		LIMIT $4
	`, accountID, cursor.After, sqlHash256(cursor.Key), limit, includeBlocked)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to query object events: %w", err)
	}
	events, err = pgx.CollectRows(rows, scanObjectEvent)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to scan object events: %w", err)
	}

	objectKeys := make([]sqlHash256, 0, len(events))
	eventByKey := make(map[types.Hash256]int, len(events))
	for i := range events {
		if events[i].Deleted {
			continue
		}
		objectKeys = append(objectKeys, sqlHash256(events[i].Key))
		eventByKey[events[i].Key] = i
	}
	if len(objectKeys) == 0 {
		return events, nil, nil
	}

	rows, err = tx.Query(ctx, sqlObjectsByKey, accountID, objectKeys)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to query objects: %w", err)
	}
	eventByID = make(map[int64]int, len(objectKeys))
	err = forEachRow(rows, func(row pgx.CollectableRow) error {
		obj, err := scanObject(row)
		if err != nil {
			return err
		}
		eventIndex, ok := eventByKey[obj.key]
		if !ok {
			return fmt.Errorf("queried object not present in event page (developer error): %v", obj.key)
		}
		events[eventIndex].Object = &obj.SealedObjectWithoutSlabs
		eventByID[obj.id] = eventIndex
		return nil
	})
	if err != nil {
		return nil, nil, fmt.Errorf("failed to scan objects: %w", err)
	} else if len(eventByID) != len(objectKeys) {
		for _, i := range eventByKey {
			if events[i].Object == nil {
				events[i].Deleted = true
			}
		}
	}
	if err := markUnrecoverable(ctx, tx, sqlUnrecoverableObjects, events, eventByID); err != nil {
		return nil, nil, err
	}
	return events, eventByID, nil
}

// markUnrecoverable flags the events of the objects in eventByID that query
// finds to have an unrecoverable slab.
func markUnrecoverable(ctx context.Context, tx *txn, query string, events []slabs.ObjectEventWithoutSlabs, eventByID map[int64]int) error {
	if len(eventByID) == 0 {
		return nil
	}
	rows, err := tx.Query(ctx, query, slices.Collect(maps.Keys(eventByID)))
	if err != nil {
		return fmt.Errorf("failed to query unrecoverable objects: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return fmt.Errorf("failed to scan unrecoverable objects: %w", err)
	}
	for _, id := range ids {
		events[eventByID[id]].Unrecoverable = true
	}
	return nil
}

// ObjectSlabs returns a page of the object's slab slices in slab_index order,
// starting at slice index cursor. It returns slabs.ErrObjectNotFound if the
// object does not exist or was deleted while the page was being read.
func (s *Store) ObjectSlabs(account proto.Account, key types.Hash256, cursor int64, limit int) (objectSlabs []slabs.SlabSlice, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		accountID, _, err := accountID(ctx, tx, account)
		if err != nil {
			return err
		}

		if err := assertObjectNotBlocked(ctx, tx, key); err != nil {
			return err
		}

		var objectID int64
		err = tx.QueryRow(ctx, `SELECT id FROM objects WHERE account_id = $1 AND object_key = $2`,
			accountID, sqlHash256(key)).Scan(&objectID)
		if errors.Is(err, sql.ErrNoRows) {
			return slabs.ErrObjectNotFound
		} else if err != nil {
			return fmt.Errorf("failed to query object: %w", err)
		}

		var exists bool
		objectSlabs, exists, err = listObjectSlabs(ctx, tx, objectID, cursor, limit)
		if err != nil {
			return err
		} else if !exists {
			return slabs.ErrObjectNotFound
		}
		return nil
	})
	return
}

// listObjectSlabs returns a page of the object's slab slices in slab_index
// order, starting at slice index cursor. It reports false if the object was
// deleted before the page was read.
func listObjectSlabs(ctx context.Context, tx *txn, objectID, cursor int64, limit int) ([]slabs.SlabSlice, bool, error) {
	// the cursor is a position within the object rather than a slab ID so
	// an object referencing the same slab more than once still paginates
	objectSlabs := []slabs.SlabSlice{}
	rows, err := tx.Query(ctx, sqlObjectSlabs+`
		WHERE object_slabs.object_id = $1 AND object_slabs.slab_index >= $2
		ORDER BY object_slabs.slab_index ASC
		LIMIT $3
	`, objectID, cursor, limit)
	if err != nil {
		return nil, false, fmt.Errorf("failed to query object slabs: %w", err)
	} else if err := collectObjectSlabs(ctx, tx, rows, map[int64]*[]slabs.SlabSlice{objectID: &objectSlabs}); err != nil {
		return nil, false, err
	} else if len(objectSlabs) > 0 {
		return objectSlabs, true, nil
	}

	// an object always has at least one slab slice, so an empty first page
	// means it was deleted rather than that the cursor ran past the end
	if cursor == 0 {
		return nil, false, nil
	}
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM objects WHERE id = $1)`, objectID).Scan(&exists); err != nil {
		return nil, false, fmt.Errorf("failed to check object: %w", err)
	}
	return objectSlabs, exists, nil
}

// DeleteObject deletes the object with the given key for the given account.
// Slabs that were referenced by the object and are no longer referenced by any
// of the account's objects are unpinned and queued for deletion by
// PruneDeletedSlabs. An object under a preservation hold is not deleted and
// slabs.ErrObjectHeld is returned.
func (s *Store) DeleteObject(account proto.Account, objectKey types.Hash256) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		return s.deleteObject(ctx, tx, account, objectKey, false)
	})
}

// deleteObject deletes the account's object. Held objects return
// slabs.ErrObjectHeld unless ignoreHold is set.
func (s *Store) deleteObject(ctx context.Context, tx *txn, account proto.Account, objectKey types.Hash256, ignoreHold bool) error {
	accountID, _, err := accountID(ctx, tx, account)
	if err != nil {
		return err
	} else if ignoreHold {
		if err := resumePruning(ctx, tx, accountID); err != nil {
			return err
		}
	}

	var objectID int64
	err = tx.QueryRow(ctx, `SELECT id FROM objects WHERE object_key = $1 AND account_id = $2 FOR UPDATE`, sqlHash256(objectKey), accountID).Scan(&objectID)
	if errors.Is(err, sql.ErrNoRows) {
		return slabs.ErrObjectNotFound
	} else if err != nil {
		return fmt.Errorf("failed to get object id: %w", err)
	}
	held, err := objectHeld(ctx, tx, objectKey)
	if err != nil {
		return err
	} else if held && !ignoreHold {
		return slabs.ErrObjectHeld
	}

	rows, err := tx.Query(ctx, `SELECT s.id FROM slabs s
WHERE EXISTS (SELECT 1 FROM object_slabs os WHERE os.object_id = $1 AND os.slab_digest = s.digest)
ORDER BY s.digest
FOR UPDATE OF s`, objectID)
	if err != nil {
		return fmt.Errorf("failed to lock object slabs: %w", err)
	}
	objectSlabIDs, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return fmt.Errorf("failed to collect object slab ids: %w", err)
	}

	_, err = tx.Exec(ctx, `DELETE FROM objects WHERE id = $1`, objectID)
	if err != nil {
		return fmt.Errorf("failed to delete object: %w", err)
	}
	_, err = tx.Exec(ctx, `
                       UPDATE object_events SET was_deleted = TRUE, updated_at = NULL
                       WHERE account_id = $1 AND object_key = $2`,
		accountID, sqlHash256(objectKey))
	if err != nil {
		return fmt.Errorf("failed to update object events: %w", err)
	}

	// unpin the object's slabs that are no longer referenced by any of
	// the account's objects; the locking inside serializes concurrent
	// deletions of objects sharing a slab, which could otherwise each
	// still see the other's object and leave the shared slab pinned
	// forever
	return s.unpinUnreferencedSlabs(ctx, tx, accountID, objectSlabIDs, nil)
}

// DeleteSlabObject administratively deletes a personal or space object returned
// by ObjectsForSlab, including objects belonging to deleted accounts and objects
// under a preservation hold.
func (s *Store) DeleteSlabObject(obj slabs.SlabObject) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		if obj.SpaceKey == (types.PublicKey{}) {
			if err := s.deleteObject(ctx, tx, obj.Account, obj.ObjectID, true); errors.Is(err, accounts.ErrNotFound) {
				return slabs.ErrObjectNotFound
			} else {
				return err
			}
		}
		var id, ownerID int64
		err := tx.QueryRow(ctx, `SELECT id, owner_account_id FROM spaces WHERE space_key = $1 FOR UPDATE`, sqlPublicKey(obj.SpaceKey)).Scan(&id, &ownerID)
		if errors.Is(err, pgx.ErrNoRows) {
			return slabs.ErrObjectNotFound
		} else if err != nil {
			return err
		}
		return s.deleteSpaceObject(ctx, tx, id, ownerID, obj.ObjectID, true)
	})
}

// ObjectsForSlab returns all personal and space objects that reference the given
// slab. Space objects include the space key and its owner's account.
func (s *Store) ObjectsForSlab(slabID slabs.SlabID) (objects []slabs.SlabObject, _ error) {
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		objects = objects[:0] // reuse same slice if transaction retries

		rows, err := tx.Query(ctx, `
			SELECT a.public_key, o.object_key, NULL AS space_key
			FROM objects o
			JOIN object_slabs os ON o.id = os.object_id
			JOIN accounts a ON o.account_id = a.id
			WHERE os.slab_digest = $1
			UNION
			SELECT a.public_key, o.object_key, s.space_key
			FROM space_objects o
			JOIN space_object_slabs os ON o.id = os.object_id
			JOIN spaces s ON o.space_id = s.id
			JOIN accounts a ON s.owner_account_id = a.id
			WHERE os.slab_digest = $1`, sqlHash256(slabID))
		if err != nil {
			return fmt.Errorf("failed to query objects for slab: %w", err)
		}
		defer rows.Close()

		for rows.Next() {
			var obj slabs.SlabObject
			if err := rows.Scan((*sqlPublicKey)(&obj.Account), (*sqlHash256)(&obj.ObjectID), asNullable((*sqlPublicKey)(&obj.SpaceKey))); err != nil {
				return fmt.Errorf("failed to scan object for slab: %w", err)
			}
			objects = append(objects, obj)
		}
		return rows.Err()
	})
	return objects, err
}

// ObjectAccounts returns a paginated list of the accounts that have pinned an
// object with the given key, along with their connect keys. Space pins include
// the space key and its owner's account. It returns slabs.ErrObjectNotFound if
// no account or space has pinned an object with the key.
func (s *Store) ObjectAccounts(objectKey types.Hash256, offset, limit int) (objectAccounts []slabs.ObjectAccount, _ error) {
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		objectAccounts = objectAccounts[:0] // reuse same slice if transaction retries

		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM objects WHERE object_key = $1)
			OR EXISTS(SELECT 1 FROM space_objects WHERE object_key = $1)`, sqlHash256(objectKey)).Scan(&exists); err != nil {
			return fmt.Errorf("failed to check if object exists: %w", err)
		} else if !exists {
			return slabs.ErrObjectNotFound
		}

		rows, err := tx.Query(ctx, `
			SELECT a.public_key, ack.app_key, o.space_key
			FROM (
				SELECT account_id, NULL AS space_key, id, 0 AS kind
				FROM objects
				WHERE object_key = $1
				UNION ALL
				SELECT s.owner_account_id, s.space_key, o.id, 1 AS kind
				FROM space_objects o
				INNER JOIN spaces s ON s.id = o.space_id
				WHERE o.object_key = $1
			) o
			INNER JOIN accounts a ON a.id = o.account_id
			INNER JOIN app_connect_keys ack ON ack.id = a.connect_key_id
			ORDER BY o.kind ASC, o.id ASC
			LIMIT $2 OFFSET $3`, sqlHash256(objectKey), limit, offset)
		if err != nil {
			return fmt.Errorf("failed to query object accounts: %w", err)
		}
		defer rows.Close()

		for rows.Next() {
			var oa slabs.ObjectAccount
			if err := rows.Scan((*sqlPublicKey)(&oa.AccountKey), &oa.ConnectKey, asNullable((*sqlPublicKey)(&oa.SpaceKey))); err != nil {
				return fmt.Errorf("failed to scan object account: %w", err)
			}
			objectAccounts = append(objectAccounts, oa)
		}
		return rows.Err()
	})
	return objectAccounts, err
}

// PinnedObjectSlabs returns the slab slices of the object with the given key,
// including blocked objects. It returns slabs.ErrObjectNotFound if the key is
// not pinned.
func (s *Store) PinnedObjectSlabs(objectKey types.Hash256) (objectSlabs []slabs.SlabSlice, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		objectSlabs = nil // reset if transaction retries

		// every pin of a key has the same slabs
		var objectID int64
		var spacePin bool
		err := tx.QueryRow(ctx, `
			SELECT id, false FROM objects WHERE object_key = $1
			UNION ALL
			SELECT id, true FROM space_objects WHERE object_key = $1
			LIMIT 1`, sqlHash256(objectKey)).Scan(&objectID, &spacePin)
		if errors.Is(err, sql.ErrNoRows) {
			return slabs.ErrObjectNotFound
		} else if err != nil {
			return fmt.Errorf("failed to query object: %w", err)
		}

		if spacePin {
			return loadSpaceObjectSlabs(ctx, tx, map[int64]*[]slabs.SlabSlice{objectID: &objectSlabs})
		}
		return loadObjectSlabs(ctx, tx, map[int64]*[]slabs.SlabSlice{objectID: &objectSlabs})
	})
	return
}

// PinObject saves the given object for the given account. If an object with
// the given key exists for an account, it is overwritten.
func (s *Store) PinObject(account proto.Account, obj slabs.PinObjectRequest) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		accountID, deleted, err := accountID(ctx, tx, account)
		if err != nil {
			return err
		} else if deleted {
			return accounts.ErrNotFound
		}

		if err := assertObjectNotBlocked(ctx, tx, obj.ID); err != nil {
			return err
		}

		// ensure empty slices are passed as nil
		var encryptedMetaKey []byte
		if len(obj.EncryptedMetadataKey) > 0 {
			encryptedMetaKey = obj.EncryptedMetadataKey
		}
		var encryptedMeta []byte
		if len(obj.EncryptedMetadata) > 0 {
			encryptedMeta = obj.EncryptedMetadata
		}

		var objectID int64
		err = tx.QueryRow(ctx, `
			INSERT INTO objects (object_key, account_id, encrypted_data_key, encrypted_meta_key, encrypted_metadata, data_signature, meta_signature, size) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (account_id, object_key) DO UPDATE SET (encrypted_data_key, encrypted_meta_key, encrypted_metadata, data_signature, meta_signature, size, updated_at) = (EXCLUDED.encrypted_data_key, EXCLUDED.encrypted_meta_key, EXCLUDED.encrypted_metadata, EXCLUDED.data_signature, EXCLUDED.meta_signature, EXCLUDED.size, NOW())
			RETURNING id`,
			sqlHash256(obj.ID), accountID, obj.EncryptedDataKey, encryptedMetaKey, encryptedMeta, sqlSignature(obj.DataSignature), sqlSignature(obj.MetadataSignature), obj.Size()).Scan(&objectID)
		if err != nil {
			return fmt.Errorf("failed to insert object: %w", err)
		}

		slabIDs := make([]slabs.SlabID, 0, len(obj.Slabs))
		for _, slab := range obj.Slabs {
			slabIDs = append(slabIDs, slab.ID)
		}

		// check that this account has pinned these slabs
		args := make([]any, 0, len(obj.Slabs))
		seen := make(map[slabs.SlabID]struct{})
		for i := range obj.Slabs {
			seen[slabIDs[i]] = struct{}{}
			args = append(args, sqlHash256(slabIDs[i]))
		}

		// lock the slabs so a concurrent prune of the deletion queue can't
		// delete them between the pin check and the object_slabs insert
		// below. KEY SHARE is what the FK insert takes anyway; it conflicts
		// with the FOR UPDATE held by deleters but not with pinned_at
		// refreshes. Locks are acquired in digest order like everywhere else.
		if _, err := tx.Exec(ctx, `SELECT digest FROM slabs WHERE digest = ANY($1) ORDER BY digest FOR KEY SHARE`, args); err != nil {
			return fmt.Errorf("failed to lock slabs: %w", err)
		}

		// check that this account has pinned these slabs. The check runs as
		// a separate statement after the lock so its snapshot includes pins
		// removed by a concurrent unpin we may have waited on; a single
		// combined statement would count rows from before the wait.
		var count int
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM slabs
JOIN account_slabs ON account_slabs.slab_id = slabs.id
WHERE account_slabs.account_id = $1
AND slabs.digest = ANY($2)`, accountID, args).Scan(&count); err != nil {
			return fmt.Errorf("failed to check how many slab IDs exist: %w", err)
		} else if len(seen) != count {
			return slabs.ErrObjectUnpinnedSlab
		}

		// delete existing slabs
		batch := &pgx.Batch{}
		batch.Queue(`DELETE FROM object_slabs WHERE object_id = $1`, objectID)

		// insert new slabs
		for i, slab := range obj.Slabs {
			batch.Queue(`
				INSERT INTO object_slabs (object_id, slab_digest, slab_index, slab_offset, slab_length) VALUES ($1, $2, $3, $4, $5)
			`,
				objectID, sqlHash256(slabIDs[i]), i, slab.Offset, slab.Length)
		}
		res := tx.SendBatch(ctx, batch)
		if err := res.Close(); err != nil {
			return fmt.Errorf("failed to insert slabs for object: %w", err)
		}

		// slabs are locked before event rows everywhere, a pin holding its event
		// row while waiting for a slab could deadlock with a delete and a republish
		_, err = tx.Exec(ctx, `
			INSERT INTO object_events (object_key, account_id, was_deleted) VALUES ($1, $2, FALSE)
			ON CONFLICT (account_id, object_key) DO UPDATE SET (was_deleted, updated_at) = (FALSE, NULL)`,
			sqlHash256(obj.ID), accountID)
		if err != nil {
			return fmt.Errorf("failed to insert object event: %w", err)
		}
		return nil
	})
}

// objectEventPublishBatchSize bounds how many events take a position in one
// publish so a backlog cannot hold the settings row for the whole drain.
const objectEventPublishBatchSize = 25000

// slabRepublishBatchSize bounds how many queued slabs one republish drains.
const slabRepublishBatchSize = 1000

// PublishObjectEvents assigns stream positions to object events that do not
// have one yet. At most one batch of events is published per wall clock second.
func (s *Store) PublishObjectEvents() error {
	return s.publishObjectEvents(objectEventPublishBatchSize)
}

// publishObjectEvents assigns stream positions to at most limit events per object table.
func (s *Store) publishObjectEvents(limit int) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		// an idle tick skips the settings row entirely, the partial index on
		// unpublished events makes the probe cheap
		var pending bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM object_events WHERE updated_at IS NULL) OR EXISTS (SELECT 1 FROM space_object_events WHERE updated_at IS NULL)`).Scan(&pending); err != nil {
			return fmt.Errorf("failed to check for unpublished object events: %w", err)
		} else if !pending {
			return nil
		}

		// the row lock serializes publishers, so a batch's second is unique
		// and every event in it sorts after all existing cursors
		var published time.Time
		err := tx.QueryRow(ctx, `
			UPDATE global_settings
			SET object_events_last_published = date_trunc('second', NOW())
			WHERE date_trunc('second', NOW()) > object_events_last_published
			RETURNING object_events_last_published`).Scan(&published)
		if errors.Is(err, sql.ErrNoRows) {
			// the guard also fails when the last published second is ahead of
			// the database clock, which stalls publishing until it catches up
			var stalled bool
			if err := tx.QueryRow(ctx, `
				SELECT object_events_last_published > date_trunc('second', NOW())
				FROM global_settings`).Scan(&stalled); err != nil {
				return fmt.Errorf("failed to get publish state: %w", err)
			} else if stalled {
				s.log.Warn("object events are not being published, the last published second is ahead of the database clock")
			}
			return nil
		} else if err != nil {
			return fmt.Errorf("failed to advance publish state: %w", err)
		}

		// events locked by an in-flight writer are skipped here and take a
		// position in a later batch. Addressing the batch by ctid keeps the
		// update off a sequential scan, a locked row cannot move.
		_, err = tx.Exec(ctx, `
			WITH batch AS MATERIALIZED (
				SELECT ctid FROM object_events
				WHERE updated_at IS NULL
				ORDER BY account_id, object_key
				FOR UPDATE SKIP LOCKED
				LIMIT $2
			)
			UPDATE object_events SET updated_at = $1
			WHERE ctid IN (SELECT ctid FROM batch)`, published, limit)
		if err != nil {
			return fmt.Errorf("failed to publish object events: %w", err)
		}
		_, err = tx.Exec(ctx, `WITH batch AS MATERIALIZED (
 SELECT ctid FROM space_object_events WHERE updated_at IS NULL
 ORDER BY space_id, object_key FOR UPDATE SKIP LOCKED LIMIT $2
) UPDATE space_object_events SET updated_at = $1 WHERE ctid IN (SELECT ctid FROM batch)`, published, limit)
		return err
	})
}

// RepublishPendingSlabEvents republishes the events of the objects referencing
// queued slabs, draining at most one batch.
func (s *Store) RepublishPendingSlabEvents() error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		rows, err := tx.Query(ctx, `
			DELETE FROM slab_republish_queue
			WHERE id = ANY(ARRAY(
				SELECT id
				FROM slab_republish_queue
				ORDER BY id
				LIMIT $1
				FOR UPDATE SKIP LOCKED
			))
			RETURNING slab_digest`, slabRepublishBatchSize)
		if err != nil {
			return fmt.Errorf("failed to claim queued slabs: %w", err)
		}
		digests, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
		if err != nil {
			return fmt.Errorf("failed to collect queued slabs: %w", err)
		} else if len(digests) == 0 {
			return nil
		}

		// personal events are locked before space events, like UnblockObject does
		if _, err := tx.Exec(ctx, `
			UPDATE object_events SET updated_at = NULL
			WHERE updated_at IS NOT NULL AND NOT was_deleted AND (account_id, object_key) IN (
				SELECT o.account_id, o.object_key
				FROM object_slabs os
				INNER JOIN objects o ON os.object_id = o.id
				WHERE os.slab_digest = ANY($1)
			)`, digests); err != nil {
			return fmt.Errorf("failed to republish object events: %w", err)
		} else if _, err := tx.Exec(ctx, `
			UPDATE space_object_events SET updated_at = NULL
			WHERE updated_at IS NOT NULL AND NOT was_deleted AND (space_id, object_key) IN (
				SELECT o.space_id, o.object_key
				FROM space_object_slabs os
				INNER JOIN space_objects o ON os.object_id = o.id
				WHERE os.slab_digest = ANY($1)
			)`, digests); err != nil {
			return fmt.Errorf("failed to republish space object events: %w", err)
		}
		return nil
	})
}

func accountID(ctx context.Context, tx *txn, account proto.Account) (int64, bool, error) {
	var accountID int64
	var deleted bool
	err := tx.QueryRow(ctx, "SELECT id, deleted_at IS NOT NULL FROM accounts WHERE accounts.public_key = $1", sqlPublicKey(account)).Scan(&accountID, &deleted)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, accounts.ErrNotFound
	} else if err != nil {
		return 0, false, fmt.Errorf("failed to get account id: %w", err)
	}
	return accountID, deleted, nil
}

func scanObject(row pgx.CollectableRow) (obj dbObject, err error) {
	err = row.Scan(
		&obj.id,
		(*sqlHash256)(&obj.key),
		&obj.EncryptedDataKey,
		&obj.EncryptedMetadataKey,
		&obj.EncryptedMetadata,
		(*sqlSignature)(&obj.DataSignature),
		(*sqlSignature)(&obj.MetadataSignature),
		&obj.CreatedAt,
		&obj.UpdatedAt,
		&obj.Size,
	)
	return
}

func scanObjectEvent(row pgx.CollectableRow) (event slabs.ObjectEventWithoutSlabs, _ error) {
	err := row.Scan((*sqlHash256)(&event.Key), &event.Deleted, &event.Blocked, &event.UpdatedAt)
	return event, err
}

func scanObjectSlab(row pgx.CollectableRow) (objectID, slabID int64, slab slabs.SlabSlice, err error) {
	err = row.Scan(&objectID, &slabID, &slab.Offset, &slab.Length, (*sqlHash256)(&slab.EncryptionKey), &slab.MinShards, &slab.Version)
	return
}

func scanSlabSector(row pgx.CollectableRow) (slabID int64, sector slabs.PinnedSector, err error) {
	var hostKey sql.Null[sqlPublicKey]
	if err = row.Scan(&slabID, (*sqlHash256)(&sector.Root), &hostKey); err != nil {
		return
	}
	if hostKey.Valid {
		sector.HostKey = types.PublicKey(hostKey.V)
	}
	return
}

// forEachRow calls `scan` for every row
//
// rows is automatically closed before returning
func forEachRow(rows pgx.Rows, scan func(pgx.CollectableRow) error) error {
	defer rows.Close()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// loadObjectSlabs loads each object's slab slices in order and decorates them
// with their sectors.
func loadObjectSlabs(ctx context.Context, tx *txn, objects map[int64]*[]slabs.SlabSlice) error {
	if len(objects) == 0 {
		return nil
	}

	rows, err := tx.Query(ctx, sqlObjectSlabs+`
		WHERE object_slabs.object_id = ANY($1)
		ORDER BY object_slabs.object_id, slab_index ASC
	`, slices.Collect(maps.Keys(objects)))
	if err != nil {
		return fmt.Errorf("failed to query slabs: %w", err)
	}
	return collectObjectSlabs(ctx, tx, rows, objects)
}

// collectObjectSlabs scans slab slices selected by a sqlObjectSlabs query,
// appending each to the slices of the object it belongs to, and decorates them
// with their sectors. Lost sectors have a zero host key.
func collectObjectSlabs(ctx context.Context, tx *txn, rows pgx.Rows, objects map[int64]*[]slabs.SlabSlice) error {
	type slabLocation struct {
		objectID int64
		slab     int
	}
	slabLocations := make(map[int64][]slabLocation)
	err := forEachRow(rows, func(row pgx.CollectableRow) error {
		objectID, slabID, slab, err := scanObjectSlab(row)
		if err != nil {
			return err
		}
		objSlabs, ok := objects[objectID]
		if !ok {
			return fmt.Errorf("queried slab for unknown object (developer error): %d", objectID)
		}
		slabLocations[slabID] = append(slabLocations[slabID], slabLocation{objectID, len(*objSlabs)})
		*objSlabs = append(*objSlabs, slab)
		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to scan slabs: %w", err)
	} else if len(slabLocations) == 0 {
		return nil
	}

	rows, err = tx.Query(ctx, `
		SELECT ss.slab_id, s.sector_root, h.public_key
		FROM slab_sectors ss
		JOIN sectors s ON s.id = ss.sector_id
		LEFT JOIN hosts h ON h.id = s.host_id
		WHERE ss.slab_id = ANY($1)
		ORDER BY ss.slab_id, ss.slab_index ASC
	`, slices.Collect(maps.Keys(slabLocations)))
	if err != nil {
		return fmt.Errorf("failed to query slab sectors: %w", err)
	}
	err = forEachRow(rows, func(row pgx.CollectableRow) error {
		slabID, sector, err := scanSlabSector(row)
		if err != nil {
			return err
		}
		for _, loc := range slabLocations[slabID] {
			objSlabs := objects[loc.objectID]
			(*objSlabs)[loc.slab].Sectors = append((*objSlabs)[loc.slab].Sectors, sector)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to scan slab sectors: %w", err)
	}
	return nil
}
