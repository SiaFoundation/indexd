package postgres

import (
	"errors"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/sharing"
	"go.sia.tech/indexd/slabs"
	"go.uber.org/zap"
	"lukechampine.com/frand"
)

func TestBlocklist(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	keys := []types.Hash256{frand.Entropy256(), frand.Entropy256(), frand.Entropy256()}

	if _, err := store.BlockedObject(keys[0]); !errors.Is(err, slabs.ErrObjectNotBlocked) {
		t.Fatalf("expected ErrObjectNotBlocked, got %v", err)
	} else if err := store.UnblockObject(keys[0]); err != nil {
		t.Fatalf("expected unblocking an unblocked key to be a no-op, got %v", err)
	}

	// a key does not have to reference an existing object
	for _, key := range keys[:2] {
		if err := store.BlockObject(key, "dmca-1", nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.BlockObject(keys[2], "dmca-2", nil); err != nil {
		t.Fatal(err)
	}

	for _, key := range keys[:2] {
		blocked, err := store.BlockedObject(key)
		if err != nil {
			t.Fatal(err)
		} else if blocked.Key != key {
			t.Fatalf("expected key %v, got %v", key, blocked.Key)
		} else if blocked.Reason != "dmca-1" {
			t.Fatalf("expected reason %q, got %q", "dmca-1", blocked.Reason)
		} else if blocked.CreatedAt.IsZero() {
			t.Fatal("expected non-zero created at")
		}
	}

	// blocking an already blocked key updates its reason
	if err := store.BlockObject(keys[0], "dmca-3", nil); err != nil {
		t.Fatal(err)
	} else if blocked, err := store.BlockedObject(keys[0]); err != nil {
		t.Fatal(err)
	} else if blocked.Reason != "dmca-3" {
		t.Fatalf("expected reason %q, got %q", "dmca-3", blocked.Reason)
	}

	list, err := store.BlockedObjects(0, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	} else if len(list) != 3 {
		t.Fatalf("expected 3 blocked objects, got %d", len(list))
	}
	for i := 1; i < len(list); i++ {
		if list[i].CreatedAt.After(list[i-1].CreatedAt) {
			t.Fatal("expected blocklist sorted by created at descending")
		}
	}

	// pagination
	if page, err := store.BlockedObjects(1, 1); err != nil {
		t.Fatal(err)
	} else if len(page) != 1 {
		t.Fatalf("expected 1 blocked object, got %d", len(page))
	} else if page[0].Key != list[1].Key {
		t.Fatalf("expected key %v, got %v", list[1].Key, page[0].Key)
	}

	if err := store.UnblockObject(keys[0]); err != nil {
		t.Fatal(err)
	} else if _, err := store.BlockedObject(keys[0]); !errors.Is(err, slabs.ErrObjectNotBlocked) {
		t.Fatalf("expected ErrObjectNotBlocked, got %v", err)
	} else if list, err := store.BlockedObjects(0, math.MaxInt64); err != nil {
		t.Fatal(err)
	} else if len(list) != 2 {
		t.Fatalf("expected 2 blocked objects, got %d", len(list))
	}
}

func TestBlockedObjectAccess(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	obj := store.pinTestObject(t, acc, hk)
	key := obj.ID()

	if _, err := store.Object(acc, key); err != nil {
		t.Fatal(err)
	} else if _, err := store.SharedObject(key); err != nil {
		t.Fatal(err)
	} else if page, err := store.ObjectSlabs(acc, key, 0, 10); err != nil {
		t.Fatal(err)
	} else if len(page) == 0 {
		t.Fatal("expected the object's slabs")
	}

	if err := store.BlockObject(key, "dmca", nil); err != nil {
		t.Fatal(err)
	}

	if _, err := store.Object(acc, key); !errors.Is(err, slabs.ErrObjectBlocked) {
		t.Fatalf("expected ErrObjectBlocked, got %v", err)
	} else if _, err := store.SharedObject(key); !errors.Is(err, slabs.ErrObjectBlocked) {
		t.Fatalf("expected ErrObjectBlocked, got %v", err)
	} else if _, err := store.ObjectSlabs(acc, key, 0, 10); !errors.Is(err, slabs.ErrObjectBlocked) {
		t.Fatalf("expected ErrObjectBlocked, got %v", err)
	}

	if err := store.PinObject(acc, obj.PinRequest()); !errors.Is(err, slabs.ErrObjectBlocked) {
		t.Fatalf("expected ErrObjectBlocked, got %v", err)
	}

	other := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(other))
	if err := store.PinObject(other, obj.PinRequest()); !errors.Is(err, slabs.ErrObjectBlocked) {
		t.Fatalf("expected ErrObjectBlocked, got %v", err)
	}

	// unblocking restores access
	if err := store.UnblockObject(key); err != nil {
		t.Fatal(err)
	} else if got, err := store.Object(acc, key); err != nil {
		t.Fatal(err)
	} else if got.ID() != key {
		t.Fatalf("expected object %v, got %v", key, got.ID())
	} else if page, err := store.ObjectSlabs(acc, key, 0, 10); err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(page, got.Slabs) {
		t.Fatalf("expected slabs %+v, got %+v", got.Slabs, page)
	}
}

func TestBlockedObjectsHiddenFromListing(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	const n = 5
	objs := make([]slabs.SealedObject, n)
	for i := range objs {
		objs[i] = store.pinTestObject(t, acc, hk)
	}

	// listAll publishes pending events and pages through them two at a time,
	// asserting the listing without slabs selects the same events
	listAll := func() []slabs.ObjectEvent {
		t.Helper()
		store.publishEvents(t)

		var all []slabs.ObjectEvent
		var cursor slabs.Cursor
		for {
			events, err := store.ListObjects(acc, cursor, 2)
			if err != nil {
				t.Fatal(err)
			}
			withoutSlabs, err := store.ListObjectsWithoutSlabs(acc, cursor, 2)
			if err != nil {
				t.Fatal(err)
			} else if len(withoutSlabs) != len(events) {
				t.Fatalf("expected %d object events, got %d", len(events), len(withoutSlabs))
			}
			for i, event := range withoutSlabs {
				if event.Key != events[i].Key {
					t.Fatalf("expected object key %v, got %v", events[i].Key, event.Key)
				}
			}
			if len(events) == 0 {
				return all
			}
			all = append(all, events...)
			last := events[len(events)-1]
			cursor = slabs.Cursor{After: last.UpdatedAt, Key: last.Key}
		}
	}

	updatedAt := make(map[types.Hash256]time.Time)
	if events := listAll(); len(events) != n {
		t.Fatalf("expected %d objects, got %d", n, len(events))
	} else {
		for _, ev := range events {
			updatedAt[ev.Key] = ev.UpdatedAt
		}
	}

	// block a run larger than the page size: filtering after the limit would
	// return an empty page and stop a paginating client early
	blocked := []types.Hash256{objs[1].ID(), objs[2].ID(), objs[3].ID()}
	for _, key := range blocked {
		if err := store.BlockObject(key, "dmca", nil); err != nil {
			t.Fatal(err)
		}
	}

	events := listAll()
	if len(events) != n-len(blocked) {
		t.Fatalf("expected %d objects, got %d", n-len(blocked), len(events))
	}
	for _, ev := range events {
		for _, b := range blocked {
			if ev.Key == b {
				t.Fatalf("blocked object %v was listed", ev.Key)
			}
		}
	}

	// unblocking republishes the events so a caught-up client sees the objects
	// again, at positions past the one its cursor rests on
	for _, b := range blocked {
		if err := store.UnblockObject(b); err != nil {
			t.Fatal(err)
		}
	}

	all := listAll()
	if len(all) != n {
		t.Fatalf("expected %d objects after unblocking, got %d", n, len(all))
	}
	for _, ev := range all {
		if !slices.Contains(blocked, ev.Key) {
			continue
		} else if !ev.UpdatedAt.After(updatedAt[ev.Key]) {
			t.Fatalf("expected object %v to be bumped past %v, got %v", ev.Key, updatedAt[ev.Key], ev.UpdatedAt)
		} else if ev.Object == nil {
			t.Fatalf("expected object %v to be populated", ev.Key)
		}
	}
}

// TestUnblockObjectVisibleToLiveCursor checks that an unblocked object reaches a
// client whose cursor is parked on a newer event with a larger key.
func TestUnblockObjectVisibleToLiveCursor(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// the object we block has to sort before the one the cursor rests on
	first, second := store.pinTestObject(t, acc, hk), store.pinTestObject(t, acc, hk)
	firstID, secondID := first.ID(), second.ID()
	blocked, live := firstID, secondID
	if slices.Compare(firstID[:], secondID[:]) > 0 {
		blocked, live = secondID, firstID
	}

	if err := store.BlockObject(blocked, "dmca", nil); err != nil {
		t.Fatal(err)
	}

	// park a cursor on the live object, all a client can see for now
	events := store.listEvents(t, acc, slabs.Cursor{})
	if len(events) != 1 {
		t.Fatalf("expected 1 visible object, got %d", len(events))
	} else if events[0].Key != live {
		t.Fatalf("expected live object %v, got %v", live, events[0].Key)
	}
	cursor := slabs.Cursor{After: events[0].UpdatedAt, Key: events[0].Key}

	if err := store.UnblockObject(blocked); err != nil {
		t.Fatal(err)
	}

	events = store.listEvents(t, acc, cursor)
	if len(events) != 1 {
		t.Fatalf("expected unblocked object %v to be visible from the parked cursor, got %d events", blocked, len(events))
	} else if events[0].Key != blocked {
		t.Fatalf("expected unblocked object %v, got %v", blocked, events[0].Key)
	} else if events[0].Object == nil {
		t.Fatalf("expected object %v to be populated", blocked)
	}
}

func TestBlockedSharedObjects(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	sharingKey := store.addTestSharingKey(t, acc, "share")

	// listAll lists all of the sharing key's objects, asserting the listing
	// without slabs selects the same objects
	listAll := func() []slabs.SealedObject {
		t.Helper()

		objects, err := store.SharedObjects(sharingKey, 0, math.MaxInt16)
		if err != nil {
			t.Fatal(err)
		}
		withoutSlabs, err := store.SharedObjectsWithoutSlabs(sharingKey, 0, math.MaxInt16)
		if err != nil {
			t.Fatal(err)
		} else if len(withoutSlabs) != len(objects) {
			t.Fatalf("expected %d shared objects, got %d", len(objects), len(withoutSlabs))
		}
		for i, obj := range withoutSlabs {
			if obj.ObjectID != objects[i].ID() {
				t.Fatalf("expected object ID %v, got %v", objects[i].ID(), obj.ObjectID)
			}
		}
		return objects
	}

	const n = 4
	objs := make([]slabs.SealedObject, n)
	for i := range objs {
		objs[i] = store.pinTestObject(t, acc, hk)
		attachTestObject(t, store, acc, sharingKey, objs[i].ID())
	}

	key, err := store.SharingKey(sharingKey)
	if err != nil {
		t.Fatal(err)
	}
	total := key

	blockedKey := objs[0].ID()
	if err := store.BlockObject(blockedKey, "dmca", nil); err != nil {
		t.Fatal(err)
	}

	// blocked objects are dropped before the limit, so a full page is still full
	shared, err := store.SharedObjects(sharingKey, 0, n-1)
	if err != nil {
		t.Fatal(err)
	} else if len(shared) != n-1 {
		t.Fatalf("expected %d shared objects, got %d", n-1, len(shared))
	}
	for _, obj := range shared {
		if obj.ID() == blockedKey {
			t.Fatal("blocked object was listed")
		}
	}

	// paging to the end returns one object fewer than before
	if shared := listAll(); len(shared) != n-1 {
		t.Fatalf("expected %d shared objects, got %d", n-1, len(shared))
	}

	if _, err := store.SharingKeyObject(sharingKey, blockedKey); !errors.Is(err, slabs.ErrObjectBlocked) {
		t.Fatalf("expected ErrObjectBlocked, got %v", err)
	} else if _, err := store.SharingKeyObjectSlabs(sharingKey, blockedKey, 0, 10); !errors.Is(err, slabs.ErrObjectBlocked) {
		t.Fatalf("expected ErrObjectBlocked, got %v", err)
	}

	other := store.addTestSharingKey(t, acc, "other")
	err = store.AddSharedObject(acc, other, sharing.SharedObjectRequest{
		ObjectID:          blockedKey,
		EncryptedDataKey:  frand.Bytes(sharing.EncryptionKeySize),
		DataSignature:     types.Signature(frand.Bytes(64)),
		MetadataSignature: types.Signature(frand.Bytes(64)),
	})
	if !errors.Is(err, slabs.ErrObjectBlocked) {
		t.Fatalf("expected ErrObjectBlocked, got %v", err)
	}

	// blocking does not touch the key's totals
	assertKeyTotals(t, store, sharingKey, total.ObjectCount, total.ObjectSize, total.PinnedData, total.PinnedSize)

	// unblocking restores the listing and the object's slabs
	if err := store.UnblockObject(blockedKey); err != nil {
		t.Fatal(err)
	} else if shared := listAll(); len(shared) != n {
		t.Fatalf("expected %d shared objects, got %d", n, len(shared))
	} else if page, err := store.SharingKeyObjectSlabs(sharingKey, blockedKey, 0, 10); err != nil {
		t.Fatal(err)
	} else if slabs.ObjectID(page) != blockedKey {
		t.Fatalf("expected the object's slabs, got %+v", page)
	}
}

// expirePreservationHold moves the preservation hold on the given object key
// into the past.
func (s *Store) expirePreservationHold(t testing.TB, objectKey types.Hash256) {
	t.Helper()
	if _, err := s.pool.Exec(t.Context(), `UPDATE blocked_objects SET preserve_until = $1 WHERE object_key = $2`, time.Now().Add(-time.Second), sqlHash256(objectKey)); err != nil {
		t.Fatal(err)
	}
}

func TestBlocklistPreservationHold(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	key := frand.Entropy256()
	assertPreserveUntil := func(want *time.Time) {
		t.Helper()
		blocked, err := store.BlockedObject(key)
		if err != nil {
			t.Fatal(err)
		} else if want == nil && blocked.PreserveUntil != nil {
			t.Fatalf("expected no hold, got %v", *blocked.PreserveUntil)
		} else if want != nil && (blocked.PreserveUntil == nil || !blocked.PreserveUntil.Equal(*want)) {
			t.Fatalf("expected hold until %v, got %v", *want, blocked.PreserveUntil)
		}
	}

	if err := store.BlockObject(key, "csam-1", nil); err != nil {
		t.Fatal(err)
	}
	assertPreserveUntil(nil)

	preserveUntil := time.Now().Add(time.Hour).Truncate(time.Second)
	if err := store.BlockObject(key, "csam-2", &preserveUntil); err != nil {
		t.Fatal(err)
	}
	assertPreserveUntil(&preserveUntil)

	// blocking an already blocked key without a hold keeps the hold
	if err := store.BlockObject(key, "csam-3", nil); err != nil {
		t.Fatal(err)
	}
	assertPreserveUntil(&preserveUntil)

	// an earlier hold is ignored and a later one extends the hold
	earlier, later := preserveUntil.Add(-time.Minute), preserveUntil.Add(time.Minute)
	if err := store.BlockObject(key, "csam-4", &earlier); err != nil {
		t.Fatal(err)
	}
	assertPreserveUntil(&preserveUntil)
	if err := store.BlockObject(key, "csam-5", &later); err != nil {
		t.Fatal(err)
	}
	assertPreserveUntil(&later)

	if list, err := store.BlockedObjects(0, 10); err != nil {
		t.Fatal(err)
	} else if len(list) != 1 || list[0].PreserveUntil == nil || !list[0].PreserveUntil.Equal(later) {
		t.Fatalf("unexpected blocklist: %+v", list)
	}

	// removing the entry is the only way to clear a hold
	if err := store.UnblockObject(key); err != nil {
		t.Fatal(err)
	} else if err := store.BlockObject(key, "csam-6", nil); err != nil {
		t.Fatal(err)
	}
	assertPreserveUntil(nil)
}

// TestBlockedObjectPreservationHold asserts held objects can't be deleted until
// the hold expires.
func TestBlockedObjectPreservationHold(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)
	key := store.addTestSpace(t, acc).PublicKey()
	obj := store.pinTestObject(t, acc, hk)
	if err := store.PinSpaceObject(acc, key, obj.PinRequest()); err != nil {
		t.Fatal(err)
	}

	unheld := store.pinTestObject(t, acc, hk)
	if err := store.BlockObject(unheld.ID(), "dmca", nil); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteObject(acc, unheld.ID()); err != nil {
		t.Fatal(err)
	}

	preserveUntil := time.Now().Add(time.Hour)
	if err := store.BlockObject(obj.ID(), "csam", &preserveUntil); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteObject(acc, obj.ID()); !errors.Is(err, slabs.ErrObjectHeld) {
		t.Fatalf("expected ErrObjectHeld deleting the object, got %v", err)
	} else if err := store.DeleteSpaceObject(acc, key, obj.ID()); !errors.Is(err, slabs.ErrObjectHeld) {
		t.Fatalf("expected ErrObjectHeld deleting the space object, got %v", err)
	} else if err := store.DeleteSpace(acc, key); !errors.Is(err, slabs.ErrObjectHeld) {
		t.Fatalf("expected ErrObjectHeld deleting the space, got %v", err)
	}

	store.expirePreservationHold(t, obj.ID())
	if err := store.DeleteObject(acc, obj.ID()); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteSpaceObject(acc, key, obj.ID()); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteSpace(acc, key); err != nil {
		t.Fatal(err)
	}
	store.assertPinnedSlabs(t, acc)
}
