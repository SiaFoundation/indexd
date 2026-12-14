package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/slabs"
	"go.sia.tech/indexd/spaces"
	"go.uber.org/zap"
	"lukechampine.com/frand"
)

type beforeQuery func(string)

func (f beforeQuery) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	f(data.SQL)
	return ctx
}

func (beforeQuery) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestListObjectsDuringDelete(t *testing.T) {
	store := initPostgres(t, zap.NewNop())
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	host := store.addTestHost(t)
	store.addTestContract(t, host)
	slab := newTestSlab(host)
	id := store.pinTestSlabs(t, account, slab)[0]
	first := store.pinRandomObject(t, account, []slabs.SlabSlice{slab.Slice(0, 100)})
	second := store.pinRandomObject(t, account, []slabs.SlabSlice{slab.Slice(100, 100)})
	if err := store.MarkSlabUnrecoverable(id, "shard root mismatch"); err != nil {
		t.Fatal(err)
	}
	store.publishEvents(t)

	// delete the object after the listing loads it and before it reads the flag
	target := first.ID()
	cfg := store.pool.Config()
	cfg.ConnConfig.Tracer = beforeQuery(func(query string) {
		if query == sqlUnrecoverableObjects {
			if err := store.DeleteObject(account, target); err != nil {
				t.Fatal(err)
			}
		}
	})
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	reader := &Store{pool: pool, log: store.log}

	events, err := reader.ListObjects(account, slabs.Cursor{}, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(events) != 2 {
		t.Fatal("unexpected", len(events))
	}
	for _, event := range events {
		if event.Deleted || event.Object == nil || !event.Unrecoverable {
			t.Fatal("unexpected", event)
		}
	}

	target = second.ID()
	metadata, err := reader.ListObjectsWithoutSlabs(account, slabs.Cursor{}, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(metadata) != 1 {
		t.Fatal("unexpected", len(metadata))
	} else if e := metadata[0]; e.Key != target || e.Deleted || e.Object == nil || !e.Unrecoverable {
		t.Fatal("unexpected", e)
	}
}

// assertPinnedSlabs asserts the account pins exactly the expected slabs,
// ignoring order.
func (s *Store) assertPinnedSlabs(t testing.TB, acc proto.Account, expected ...slabs.SlabID) {
	t.Helper()

	got, err := s.SlabIDs(acc, 0, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	}
	sortIDs := func(ids []slabs.SlabID) {
		sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	}
	sortIDs(expected)
	sortIDs(got)
	if !reflect.DeepEqual(expected, got) {
		t.Fatalf("mismatched slab IDs: expected %v, got %v", expected, got)
	}
}

// assertStoreCleanedUp asserts no slabs, sectors, pins or queued deletions
// remain and all pinned totals are back to zero.
func (s *Store) assertStoreCleanedUp(t testing.TB) {
	t.Helper()

	var slabCount, sectorCount, accountSlabs, queued, pinned int64
	err := s.pool.QueryRow(t.Context(), `SELECT
		(SELECT COUNT(*) FROM slabs),
		(SELECT COUNT(*) FROM sectors),
		(SELECT COUNT(*) FROM account_slabs),
		(SELECT COUNT(*) FROM slab_deletion_queue),
		(SELECT COALESCE(SUM(pinned_data + pinned_size), 0) FROM accounts)`).Scan(&slabCount, &sectorCount, &accountSlabs, &queued, &pinned)
	if err != nil {
		t.Fatal(err)
	}
	if slabCount != 0 || sectorCount != 0 || accountSlabs != 0 || queued != 0 || pinned != 0 {
		t.Fatalf("expected everything cleaned up, got %d slabs, %d sectors, %d pins, %d queued, %d pinned data", slabCount, sectorCount, accountSlabs, queued, pinned)
	}
}

// listEvents publishes pending events and lists them from the cursor.
func (s *Store) listEvents(t testing.TB, acc proto.Account, cursor slabs.Cursor) []slabs.ObjectEvent {
	t.Helper()

	s.publishEvents(t)
	events, err := s.ListObjects(acc, cursor, 10)
	if err != nil {
		t.Fatal(err)
	}
	return events
}

func (s *Store) pinRandomObject(t testing.TB, acc proto.Account, ss []slabs.SlabSlice) slabs.SealedObject {
	obj := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		Slabs:                ss,
		EncryptedMetadata:    []byte("hello world"),
		DataSignature:        (types.Signature)(frand.Bytes(64)),
		MetadataSignature:    (types.Signature)(frand.Bytes(64)),
	}
	if err := s.PinObject(acc, obj.PinRequest()); err != nil {
		t.Fatal(err)
	}
	return obj
}

func (s *Store) pinRandomSpaceObject(t testing.TB, acc proto.Account, space types.PublicKey, ss []slabs.SlabSlice) slabs.SealedObject {
	t.Helper()
	obj := s.pinRandomObject(t, acc, ss)
	if err := s.PinSpaceObject(acc, space, obj.PinRequest()); err != nil {
		t.Fatal(err)
	}
	return obj
}

func TestObject(t *testing.T) {
	store := initPostgres(t, zap.NewNop())
	acc := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	fcid := store.addTestContract(t, hk)

	params := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{
				Root:    frand.Entropy256(),
				HostKey: hk,
			},
			{
				Root:    frand.Entropy256(),
				HostKey: hk,
			},
			{
				Root:    frand.Entropy256(),
				HostKey: hk,
			},
		},
	}

	_, err := store.PinSlabs(acc, time.Time{}, params)
	if err != nil {
		t.Fatal(err)
	}

	// pin sector 1, keep sector 2 the way it is and mark sector 3 as lost
	if err := store.PinSectors(fcid, []types.Hash256{params.Sectors[0].Root}); err != nil {
		t.Fatal(err)
	} else if err := store.MarkSectorsLost(hk, []types.Hash256{params.Sectors[2].Root}); err != nil {
		t.Fatal(err)
	}

	expected := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		EncryptedMetadata:    frand.Bytes(50),
		DataSignature:        types.Signature(frand.Bytes(64)),
		MetadataSignature:    types.Signature(frand.Bytes(64)),
		// note: created at and updated at are set by the server
		Slabs: []slabs.SlabSlice{
			params.Slice(0, 100),
		},
	}
	err = store.PinObject(acc, expected.PinRequest())
	if err != nil {
		t.Fatal(err)
	}

	expected.Slabs[0].Sectors[2].HostKey = types.PublicKey{}

	got, err := store.Object(acc, expected.ID())
	if err != nil {
		t.Fatal(err)
	} else if got.CreatedAt.IsZero() || got.UpdatedAt.IsZero() {
		t.Fatalf("expected non-zero timestamps, got %v and %v", got.CreatedAt, got.UpdatedAt)
	}

	got.CreatedAt = time.Time{}
	got.UpdatedAt = time.Time{}
	if !reflect.DeepEqual(expected, got) {
		t.Fatal("objects not equal", expected, got)
	}

	expectedShared := slabs.SharedObject{
		Slabs: expected.Slabs,
	}
	gotShared, err := store.SharedObject(expected.ID())
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(expectedShared, gotShared) {
		t.Fatal("shared objects not equal", expectedShared, gotShared)
	}
}

// TestObjectSize asserts every object read reports the sum of the object's
// slab slice lengths, including listings without slabs, which read the size
// stored when the object was pinned.
func TestObjectSize(t *testing.T) {
	store := initPostgres(t, zap.NewNop())
	acc := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)
	params := newTestPinParams(2, hk)
	store.pinTestSlabs(t, acc, params...)

	// a slab referenced by more than one slice counts once per slice
	obj := store.pinRandomObject(t, acc, []slabs.SlabSlice{
		params[0].Slice(0, 100),
		params[1].Slice(10, 50),
		params[0].Slice(100, 25),
	})
	const size = 175

	store.publishEvents(t)
	sharingKey := store.addTestSharingKey(t, acc, "size")
	attachTestObject(t, store, acc, sharingKey, obj.ID())

	var stored uint64
	if err := store.pool.QueryRow(t.Context(), `SELECT size FROM objects WHERE object_key = $1`, sqlHash256(obj.ID())).Scan(&stored); err != nil {
		t.Fatal(err)
	} else if stored != size {
		t.Fatalf("expected stored size %d, got %d", size, stored)
	}

	if got, err := store.Object(acc, obj.ID()); err != nil {
		t.Fatal(err)
	} else if got.Size() != size {
		t.Fatalf("expected object size %d, got %d", size, got.Size())
	}
	if events, err := store.ListObjects(acc, slabs.Cursor{}, 10); err != nil {
		t.Fatal(err)
	} else if len(events) != 1 || events[0].Object == nil || events[0].Object.Size() != size {
		t.Fatalf("expected one listed object of size %d, got %+v", size, events)
	}
	if events, err := store.ListObjectsWithoutSlabs(acc, slabs.Cursor{}, 10); err != nil {
		t.Fatal(err)
	} else if len(events) != 1 || events[0].Object == nil || events[0].Object.Size != size {
		t.Fatalf("expected one listed object without slabs of size %d, got %+v", size, events)
	}
	if got, err := store.SharingKeyObject(sharingKey, obj.ID()); err != nil {
		t.Fatal(err)
	} else if got.Size() != size {
		t.Fatalf("expected sharing key object size %d, got %d", size, got.Size())
	}
	if objects, err := store.SharedObjects(sharingKey, 0, 10); err != nil {
		t.Fatal(err)
	} else if len(objects) != 1 || objects[0].Size() != size {
		t.Fatalf("expected one sharing key object of size %d, got %+v", size, objects)
	}
	if objects, err := store.SharedObjectsWithoutSlabs(sharingKey, 0, 10); err != nil {
		t.Fatal(err)
	} else if len(objects) != 1 || objects[0].Size != size {
		t.Fatalf("expected one sharing key object without slabs of size %d, got %+v", size, objects)
	}
}

func TestObjectSlabVersion(t *testing.T) {
	store := initPostgres(t, zap.NewNop())
	acc := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	fcid := store.addTestContract(t, hk)

	params := slabs.SlabPinParams{
		Version:       1,
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{Root: frand.Entropy256(), HostKey: hk},
		},
	}
	if _, err := store.PinSlabs(acc, time.Time{}, params); err != nil {
		t.Fatal(err)
	} else if err := store.PinSectors(fcid, []types.Hash256{params.Sectors[0].Root}); err != nil {
		t.Fatal(err)
	}

	obj := slabs.SealedObject{
		EncryptedDataKey:  frand.Bytes(72),
		DataSignature:     types.Signature(frand.Bytes(64)),
		MetadataSignature: types.Signature(frand.Bytes(64)),
		Slabs:             []slabs.SlabSlice{params.Slice(0, 100)},
	}
	if obj.Slabs[0].Version != 1 {
		t.Fatalf("expected slice version 1 before save, got %d", obj.Slabs[0].Version)
	}
	if err := store.PinObject(acc, obj.PinRequest()); err != nil {
		t.Fatal(err)
	}

	got, err := store.Object(acc, obj.ID())
	if err != nil {
		t.Fatal(err)
	} else if got.Slabs[0].Version != 1 {
		t.Fatalf("Object: expected reloaded slice version 1, got %d", got.Slabs[0].Version)
	}

	shared, err := store.SharedObject(obj.ID())
	if err != nil {
		t.Fatal(err)
	} else if shared.Slabs[0].Version != 1 {
		t.Fatalf("SharedObject: expected reloaded slice version 1, got %d", shared.Slabs[0].Version)
	}
}

func TestObjects(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// create 2 accounts
	acc1, acc2 := proto.Account{1}, proto.Account{2}
	for _, acc := range []proto.Account{acc1, acc2} {
		store.addTestAccount(t, types.PublicKey(acc))
	}

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// pin slab for both accounts
	slab := slabs.SlabPinParams{
		MinShards: 1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	for _, acc := range []proto.Account{acc1, acc2} {
		_, err := store.PinSlabs(acc, time.Time{}, slab)
		if err != nil {
			t.Fatal(err)
		}
	}

	assertObjects := func(acc proto.Account, expectedDeleted, expectedExist int) []slabs.ObjectEvent {
		t.Helper()
		objects := store.listEvents(t, acc, slabs.Cursor{})

		var exist, deleted int
		for _, obj := range objects {
			if obj.Deleted {
				deleted++
			} else {
				exist++
			}
		}
		if expectedExist != exist {
			t.Fatalf("expected %d objects to exist, got %d", expectedExist, exist)
		}
		if expectedDeleted != deleted {
			t.Fatalf("expected %d objects to be deleted, got %d", expectedDeleted, deleted)
		}

		return objects
	}

	// no objects should exist
	assertObjects(acc1, 0, 0)
	assertObjects(acc2, 0, 0)

	// add objects for both accounts
	randomSlabs := func(n int) []slabs.SlabPinParams {
		s := make([]slabs.SlabPinParams, n)
		for i := range s {
			s[i] = slabs.SlabPinParams{
				EncryptionKey: frand.Entropy256(),
				MinShards:     1,
			}
			for range 10 {
				s[i].Sectors = append(s[i].Sectors, slabs.PinnedSector{
					Root:    types.Hash256(frand.Entropy256()),
					HostKey: hk,
				})
			}
		}
		return s
	}

	pinSlabs := func(acc proto.Account, params []slabs.SlabPinParams) []slabs.SlabSlice {
		t.Helper()

		var ss []slabs.SlabSlice
		for _, p := range params {
			_, err := store.PinSlabs(acc, time.Time{}, p)
			if err != nil {
				t.Fatal(err)
			}
			ss = append(ss, p.Slice(10, 120))
		}
		return ss
	}

	obj1Slabs := randomSlabs(3)
	pinSlabs(acc1, obj1Slabs)
	pinSlabs(acc2, obj1Slabs)
	obj1Acc1 := store.pinRandomObject(t, acc1, pinSlabs(acc1, obj1Slabs))

	// pin the same object for acc2 with different master key and sig to satisfy unique constraint
	obj1Acc2 := obj1Acc1
	obj1Acc2.EncryptedDataKey = frand.Bytes(72)
	obj1Acc2.DataSignature = (types.Signature)(frand.Bytes(64))
	obj1Acc2.EncryptedMetadataKey = frand.Bytes(72)
	obj1Acc2.MetadataSignature = (types.Signature)(frand.Bytes(64))
	if err := store.PinObject(acc2, obj1Acc2.PinRequest()); err != nil {
		t.Fatal(err)
	}

	if obj1Acc1.ID() != obj1Acc2.ID() {
		t.Fatal("expected object IDs to match")
	}

	assertObj := func(obj slabs.SealedObject, other slabs.ObjectEvent) {
		t.Helper()
		if other.Deleted {
			t.Fatal("object was unexpectedly deleted")
		}

		otherObj := *other.Object
		if otherObj.CreatedAt.IsZero() || otherObj.UpdatedAt.IsZero() {
			t.Fatalf("expected non-zero timestamps, got %v and %v", otherObj.CreatedAt, otherObj.UpdatedAt)
		}
		otherObj.CreatedAt = time.Time{}
		otherObj.UpdatedAt = time.Time{}
		if !reflect.DeepEqual(obj, otherObj) {
			t.Fatalf("objects not equal: expected %+v, got %+v", obj, otherObj)
		}
	}

	// 1 object should exist for both accounts
	objs := assertObjects(acc1, 0, 1)
	assertObj(obj1Acc1, objs[0])

	objs = assertObjects(acc2, 0, 1)
	assertObj(obj1Acc2, objs[0])

	// delete object for acc1
	if err := store.DeleteObject(acc1, obj1Acc1.ID()); err != nil {
		t.Fatal(err)
	}

	// no object should exist for acc1 (1 deleted), 1 for acc2
	assertObjects(acc1, 1, 0)

	objs = assertObjects(acc2, 0, 1)
	assertObj(obj1Acc2, objs[0])

	// add another object to acc2; sleep past the next second boundary since
	// updated_at has second precision
	time.Sleep(time.Second)
	obj2 := store.pinRandomObject(t, acc2, pinSlabs(acc2, randomSlabs(2)))

	// listing the objects should return obj1 first since it was updated first
	assertObjects(acc1, 1, 0)
	objs = assertObjects(acc2, 0, 2)
	assertObj(obj1Acc2, objs[0])
	assertObj(obj2, objs[1])

	// save object 1 again to update its timestamp; sleep past the next second
	// boundary since updated_at has second precision
	time.Sleep(time.Second)
	obj1Acc2.EncryptedMetadata = []byte("updated meta")
	if err := store.PinObject(acc2, obj1Acc2.PinRequest()); err != nil {
		t.Fatal(err)
	}

	// the order should be reversed now
	assertObjects(acc1, 1, 0)
	objs = assertObjects(acc2, 0, 2)
	assertObj(obj2, objs[0])
	assertObj(obj1Acc2, objs[1])

	// make sure the limit works
	objs, err := store.ListObjects(acc2, slabs.Cursor{}, 1)
	if err != nil {
		t.Fatal(err)
	} else if len(objs) != 1 {
		t.Fatalf("expected 1 objects, got %d", len(objs))
	}

	// increasing 'after' to now should not yield any results
	objs, err = store.ListObjects(acc2, slabs.Cursor{After: time.Now()}, 1)
	if err != nil {
		t.Fatal(err)
	} else if len(objs) != 0 {
		t.Fatalf("expected 0 objects, got %d", len(objs))
	}

	// assert we can fetch a single object
	obj, err := store.Object(acc2, obj2.ID())
	if err != nil {
		t.Fatal(err)
	} else if obj.CreatedAt.IsZero() || obj.UpdatedAt.IsZero() {
		t.Fatalf("expected non-zero timestamps, got %v and %v", obj.CreatedAt, obj.UpdatedAt)
	}
	obj.CreatedAt = time.Time{}
	obj.UpdatedAt = time.Time{}
	if !reflect.DeepEqual(obj2, obj) {
		t.Fatalf("expected object %+v, got %+v", obj2, obj)
	}

	// assert account is taken into consideration when fetching an object
	_, err = store.Object(acc1, obj2.ID())
	if !errors.Is(err, slabs.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound, got %v", err)
	}

	// assert fetching a non-existent object returns the correct error
	_, err = store.Object(acc2, frand.Entropy256())
	if !errors.Is(err, slabs.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound, got %v", err)
	}

	// assert listing objects for accounts that include a deleted object works
	store.pinRandomObject(t, acc1, pinSlabs(acc1, randomSlabs(3)))
	assertObjects(acc1, 1, 1)
}

// TestListObjectsRegression is a small regression tests that asserts proper
// handling of cursor.key which was not casted as a sqlHash256 at one point.
func TestListObjectsRegression(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// create account
	acc := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(acc))

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	randomSlabs := func() []slabs.SlabSlice {
		slab := slabs.SlabPinParams{
			EncryptionKey: frand.Entropy256(),
			MinShards:     1,
			Sectors: []slabs.PinnedSector{{
				Root:    frand.Entropy256(),
				HostKey: hk,
			}},
		}
		_, err := store.PinSlabs(acc, time.Time{}, slab)
		if err != nil {
			t.Fatal(err)
		}
		return []slabs.SlabSlice{
			slab.Slice(10, 100),
			slab.Slice(110, 200),
		}
	}

	// add multiple objects
	var objectIDs []types.Hash256
	for range 3 {
		obj := store.pinRandomObject(t, acc, randomSlabs())
		objectIDs = append(objectIDs, obj.ID())
	}
	// the objects are published in one batch, so they are ordered by ID
	sort.Slice(objectIDs, func(i, j int) bool {
		return bytes.Compare(objectIDs[i][:], objectIDs[j][:]) < 0
	})

	objs := store.listEvents(t, acc, slabs.Cursor{})
	if len(objs) != len(objectIDs) {
		t.Fatal("expected 3 objects, got", len(objs))
	}
	for i, obj := range objs {
		if obj.Object.ID() != objectIDs[i] {
			t.Fatalf("expected object ID %v, got %v", objectIDs[i], obj.Object.ID())
		}
	}
}

func TestListObjectsWithoutSlabs(t *testing.T) {
	store := initPostgres(t, zap.NewNop())
	acc := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	params := newTestPinParams(2, hk)
	params[0].Version = 1
	store.pinTestSlabs(t, acc, params...)
	obj := store.pinRandomObject(t, acc, []slabs.SlabSlice{
		params[0].Slice(10, 100),
		params[1].Slice(20, 200),
	})

	store.publishEvents(t)

	events, err := store.ListObjectsWithoutSlabs(acc, slabs.Cursor{}, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(events) != 1 {
		t.Fatalf("expected 1 object event, got %d", len(events))
	} else if events[0].Key != obj.ID() || events[0].Deleted || events[0].UpdatedAt.IsZero() {
		t.Fatalf("unexpected event: %+v", events[0])
	} else if events[0].Object == nil {
		t.Fatal("expected an object without slabs")
	}

	withoutSlabs := events[0].Object
	if withoutSlabs.UpdatedAt.IsZero() || withoutSlabs.CreatedAt.IsZero() {
		t.Fatalf("expected the object's timestamps, got %+v", withoutSlabs)
	} else if !bytes.Equal(withoutSlabs.EncryptedDataKey, obj.EncryptedDataKey) ||
		!bytes.Equal(withoutSlabs.EncryptedMetadataKey, obj.EncryptedMetadataKey) ||
		!bytes.Equal(withoutSlabs.EncryptedMetadata, obj.EncryptedMetadata) ||
		withoutSlabs.DataSignature != obj.DataSignature || withoutSlabs.MetadataSignature != obj.MetadataSignature {
		t.Fatal("expected the object without slabs to preserve keys, signatures, and metadata")
	} else if withoutSlabs.Size != obj.Size() {
		t.Fatalf("expected size %d, got %d", obj.Size(), withoutSlabs.Size)
	}

	if err := store.DeleteObject(acc, obj.ID()); err != nil {
		t.Fatal(err)
	}
	store.publishEvents(t)

	events, err = store.ListObjectsWithoutSlabs(acc, slabs.Cursor{}, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(events) != 1 || !events[0].Deleted || events[0].Object != nil {
		t.Fatalf("expected a deletion event, got %+v", events)
	}
}

func TestObjectSlabs(t *testing.T) {
	store := initPostgres(t, zap.NewNop())
	acc := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(acc))
	other := proto.Account{2}
	store.addTestAccount(t, types.PublicKey(other))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	params := newTestPinParams(2, hk)
	params[0].Version = 1
	store.pinTestSlabs(t, acc, params...)

	// the first slab is referenced twice in a row, which the cursor must
	// distinguish by position rather than by slab ID
	expected := []slabs.SlabSlice{
		params[0].Slice(0, 10),
		params[0].Slice(10, 20),
		params[1].Slice(20, 30),
	}
	obj := store.pinRandomObject(t, acc, expected)

	// signed URL reads use the same loader and must decorate every slice,
	// including multiple slices of the same slab, with its sectors
	if shared, err := store.SharedObject(obj.ID()); err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(shared.Slabs, expected) {
		t.Fatalf("expected shared slabs %+v, got %+v", expected, shared.Slabs)
	}

	// the whole object in one page
	page, err := store.ObjectSlabs(acc, obj.ID(), 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(page, expected) {
		t.Fatalf("expected slabs %+v, got %+v", expected, page)
	}

	// page through the object, asserting the cursor picks up where the last
	// page left off
	var paged []slabs.SlabSlice
	for {
		page, err = store.ObjectSlabs(acc, obj.ID(), int64(len(paged)), 2)
		if err != nil {
			t.Fatal(err)
		}
		paged = append(paged, page...)
		if len(page) < 2 {
			break
		}
	}
	if !reflect.DeepEqual(paged, expected) {
		t.Fatalf("expected slabs %+v, got %+v", expected, paged)
	}

	// a cursor past the end returns nothing
	if page, err := store.ObjectSlabs(acc, obj.ID(), int64(len(expected)), 10); err != nil {
		t.Fatal(err)
	} else if len(page) != 0 {
		t.Fatalf("expected no slabs, got %+v", page)
	}

	// another account's object is not visible
	if _, err := store.ObjectSlabs(other, obj.ID(), 0, 10); !errors.Is(err, slabs.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound, got %v", err)
	}

	// dropping only the slab rows reproduces the torn view left by a concurrent
	// delete, which must read as deleted rather than as an exhausted cursor
	if _, err := store.pool.Exec(t.Context(),
		`DELETE FROM object_slabs WHERE object_id = (SELECT id FROM objects WHERE object_key = $1)`,
		sqlHash256(obj.ID())); err != nil {
		t.Fatal(err)
	} else if _, err := store.ObjectSlabs(acc, obj.ID(), 0, 10); !errors.Is(err, slabs.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound, got %v", err)
	}

	if err := store.DeleteObject(acc, obj.ID()); err != nil {
		t.Fatal(err)
	} else if _, err := store.ObjectSlabs(acc, obj.ID(), 0, 10); !errors.Is(err, slabs.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound, got %v", err)
	}
}

// TestListObjectsWithholdsUnpublished checks that an event is only listed once
// it has been published, so a cursor cannot come to rest on a position that is
// still going to be filled.
func TestListObjectsWithholdsUnpublished(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	obj := store.pinTestObject(t, acc, hk)

	events, err := store.ListObjects(acc, slabs.Cursor{}, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(events) != 0 {
		t.Fatalf("expected the unpublished event to be withheld, got %d events", len(events))
	}

	events = store.listEvents(t, acc, slabs.Cursor{})
	if len(events) != 1 {
		t.Fatalf("expected 1 event once published, got %d", len(events))
	} else if events[0].Key != obj.ID() {
		t.Fatalf("expected object %v, got %v", obj.ID(), events[0].Key)
	}
}

// TestListObjectsLatePinCommit asserts that a pin's event is still delivered
// when its transaction commits after a listing already drained the stream.
func TestListObjectsLatePinCommit(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// build the objects by hand so a slab can be locked and the keys ordered
	newObject := func() (slabs.SlabPinParams, slabs.SealedObject) {
		params := slabs.SlabPinParams{
			EncryptionKey: frand.Entropy256(),
			MinShards:     1,
			Sectors:       []slabs.PinnedSector{{Root: frand.Entropy256(), HostKey: hk}},
		}
		return params, slabs.SealedObject{
			EncryptedDataKey:     frand.Bytes(72),
			EncryptedMetadataKey: frand.Bytes(72),
			EncryptedMetadata:    frand.Bytes(50),
			DataSignature:        types.Signature(frand.Bytes(64)),
			MetadataSignature:    types.Signature(frand.Bytes(64)),
			Slabs:                []slabs.SlabSlice{params.Slice(0, 100)},
		}
	}

	// the stalled pin has to sort below the other one, since events sharing a
	// batch are ordered by key and only a lower key can land behind the cursor
	slowParams, slow := newObject()
	fastParams, fast := newObject()
	for slowKey, fastKey := slow.ID(), fast.ID(); bytes.Compare(slowKey[:], fastKey[:]) >= 0; slowKey, fastKey = slow.ID(), fast.ID() {
		fastParams, fast = newObject()
	}
	if _, err := store.PinSlabs(acc, time.Time{}, slowParams, fastParams); err != nil {
		t.Fatal(err)
	}

	// hold a row lock the pin blocks on after inserting its event
	lockTx, err := store.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lockTx.Rollback(t.Context()) }()
	if _, err := lockTx.Exec(t.Context(), `SELECT digest FROM slabs WHERE digest = $1 FOR UPDATE`, sqlHash256(slowParams.Digest())); err != nil {
		t.Fatal(err)
	}

	// the pin writes its event, then blocks on the slab
	pinErr := make(chan error, 1)
	go func() {
		pinErr <- store.PinObject(acc, slow.PinRequest())
	}()
	var blocked bool
	for range 100 {
		var waiting int
		if err := store.pool.QueryRow(t.Context(), `
			SELECT COUNT(*) FROM pg_locks l
			JOIN pg_stat_activity a ON a.pid = l.pid
			WHERE NOT l.granted AND a.datname = current_database()`).Scan(&waiting); err != nil {
			t.Fatal(err)
		} else if waiting > 0 {
			blocked = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !blocked {
		t.Fatal("expected the pin to block on the locked slab")
	}

	// pin the other object while the slow one is uncommitted, then publish and
	// read everything on offer, advancing the cursor
	if err := store.PinObject(acc, fast.PinRequest()); err != nil {
		t.Fatal(err)
	}

	var cursor slabs.Cursor
	for events := store.listEvents(t, acc, cursor); len(events) > 0; events = store.listEvents(t, acc, cursor) {
		last := events[len(events)-1]
		cursor = slabs.Cursor{After: last.UpdatedAt, Key: last.Key}
	}

	// release the slow pin, its event commits after the cursor already passed
	// the position it would have been given had it been published on time
	if err := lockTx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	} else if err := <-pinErr; err != nil {
		t.Fatal(err)
	}

	events := store.listEvents(t, acc, cursor)
	if len(events) != 1 {
		t.Fatalf("expected the late pin to be delivered, got %d events", len(events))
	} else if events[0].Key != slow.ID() {
		t.Fatal("mismatch", events[0].Key)
	}
}

// eventPosition returns the position of the given object's event, or nil if it
// has not been published yet.
func (s *Store) eventPosition(t testing.TB, obj types.Hash256) *time.Time {
	t.Helper()

	var position *time.Time
	if err := s.pool.QueryRow(t.Context(), `SELECT updated_at FROM object_events WHERE object_key = $1`, sqlHash256(obj)).Scan(&position); err != nil {
		t.Fatal(err)
	}
	return position
}

// assertUnpublishedEvents asserts how many events are waiting for a position.
func (s *Store) assertUnpublishedEvents(t testing.TB, expected int64) {
	t.Helper()

	stats, err := s.ObjectStats()
	if err != nil {
		t.Fatal(err)
	} else if stats.UnpublishedEvents != expected {
		t.Fatalf("expected %d unpublished events, got %d", expected, stats.UnpublishedEvents)
	}
}

// TestPublishObjectEventsOncePerSecond asserts that an event never takes a
// position in a second that was already published, since a cursor may have come
// to rest on that second, and that it takes a later one instead.
func TestPublishObjectEventsOncePerSecond(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	store.pinTestObject(t, acc, hk)
	store.assertUnpublishedEvents(t, 1)
	store.publishEvents(t)
	store.assertUnpublishedEvents(t, 0)

	obj := store.pinTestObject(t, acc, hk)

	// claim the current second the way a preceding publish would have
	var published time.Time
	if err := store.pool.QueryRow(t.Context(), `
		UPDATE global_settings SET object_events_last_published = date_trunc('second', NOW())
		RETURNING object_events_last_published`).Scan(&published); err != nil {
		t.Fatal(err)
	}

	if err := store.PublishObjectEvents(); err != nil {
		t.Fatal(err)
	} else if position := store.eventPosition(t, obj.ID()); position != nil {
		t.Fatal("expected the event to stay unpublished, got", *position)
	}
	store.assertUnpublishedEvents(t, 1)

	store.publishEvents(t)
	store.assertUnpublishedEvents(t, 0)
	position := store.eventPosition(t, obj.ID())
	if position == nil {
		t.Fatal("expected the event to be published")
	} else if !position.After(published) {
		t.Fatalf("expected a position after %v, got %v", published, *position)
	}
}

// TestPublishObjectEventsSkipsLockedEvents asserts that an unpublished event
// locked by an in-flight writer does not hold up the rest of the batch and
// takes a position of its own once that writer is done.
func TestPublishObjectEventsSkipsLockedEvents(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	locked := store.pinTestObject(t, acc, hk)

	// hold the row lock on the committed, still unpublished event
	lockTx, err := store.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lockTx.Rollback(t.Context()) }()
	if _, err := lockTx.Exec(t.Context(), `SELECT object_key FROM object_events WHERE object_key = $1 FOR UPDATE`, sqlHash256(locked.ID())); err != nil {
		t.Fatal(err)
	}

	other := store.pinTestObject(t, acc, hk)

	// nothing has been published yet, so this batch needs no boundary wait
	published := make(chan error, 1)
	go func() { published <- store.PublishObjectEvents() }()
	select {
	case err := <-published:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("expected publishing to skip the locked event")
	}

	events, err := store.ListObjects(acc, slabs.Cursor{}, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(events) != 1 {
		t.Fatalf("expected only the unlocked event, got %d events", len(events))
	} else if events[0].Key != other.ID() {
		t.Fatal("mismatch", events[0].Key)
	}
	cursor := slabs.Cursor{After: events[0].UpdatedAt, Key: events[0].Key}

	if err := lockTx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}

	events = store.listEvents(t, acc, cursor)
	if len(events) != 1 {
		t.Fatalf("expected the skipped event to be delivered, got %d events", len(events))
	} else if events[0].Key != locked.ID() {
		t.Fatal("mismatch", events[0].Key)
	}
}

// TestPublishObjectEventsClockAhead asserts that events are withheld rather
// than given a position that is already behind a cursor when the last published
// second is ahead of the database clock.
func TestPublishObjectEventsClockAhead(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	obj := store.pinTestObject(t, acc, hk)

	if _, err := store.pool.Exec(t.Context(), `
		UPDATE global_settings
		SET object_events_last_published = date_trunc('second', NOW()) + INTERVAL '1 hour'`); err != nil {
		t.Fatal(err)
	}

	if err := store.PublishObjectEvents(); err != nil {
		t.Fatal(err)
	} else if position := store.eventPosition(t, obj.ID()); position != nil {
		t.Fatal("expected the event to stay unpublished, got", *position)
	}

	events, err := store.ListObjects(acc, slabs.Cursor{}, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(events) != 0 {
		t.Fatalf("expected no events, got %d", len(events))
	}
}

// TestObjectEventTimestampPrecision asserts that a published event's position
// is truncated to second precision, so a cursor that carries less precision
// than that, e.g. milliseconds, can still advance past it instead of being
// handed the same event over and over again.
func TestObjectEventTimestampPrecision(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(acc))

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	slab := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	if _, err := store.PinSlabs(acc, time.Time{}, slab); err != nil {
		t.Fatal(err)
	}

	// read updated_at straight from the db to make sure nothing rounds it on
	// the way out
	assertPublished := func(context string) time.Time {
		t.Helper()
		store.publishEvents(t)

		var updatedAt time.Time
		if err := store.pool.QueryRow(t.Context(), `SELECT updated_at FROM object_events`).Scan(&updatedAt); err != nil {
			t.Fatal(err)
		} else if updatedAt.Nanosecond() != 0 {
			t.Fatalf("expected %s to truncate updated_at to second precision, got %v", context, updatedAt.Format(time.RFC3339Nano))
		}

		// a cursor built from a listed event, with the precision a client is
		// able to express, must not return that same event again
		events, err := store.ListObjects(acc, slabs.Cursor{}, 10)
		if err != nil {
			t.Fatal(err)
		} else if len(events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(events))
		}
		cursor := slabs.Cursor{
			After: events[0].UpdatedAt.Truncate(time.Millisecond),
			Key:   events[0].Key,
		}
		if events, err := store.ListObjects(acc, cursor, 10); err != nil {
			t.Fatal(err)
		} else if len(events) != 0 {
			t.Fatalf("expected cursor to advance past the %s event, got %d events", context, len(events))
		}
		return updatedAt
	}

	// pin the object, inserting the event
	obj := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		EncryptedMetadata:    frand.Bytes(50),
		Slabs:                []slabs.SlabSlice{slab.Slice(0, 100)},
		DataSignature:        types.Signature(frand.Bytes(64)),
		MetadataSignature:    types.Signature(frand.Bytes(64)),
	}
	if err := store.PinObject(acc, obj.PinRequest()); err != nil {
		t.Fatal(err)
	}
	inserted := assertPublished("insert")

	// pin it again, updating the event
	obj.EncryptedMetadata = frand.Bytes(50)
	if err := store.PinObject(acc, obj.PinRequest()); err != nil {
		t.Fatal(err)
	}
	updated := assertPublished("update")
	if !updated.After(inserted) {
		t.Fatalf("expected updated_at to advance, got %v after %v", updated, inserted)
	}

	// delete the object, updating the event once more
	if err := store.DeleteObject(acc, obj.ID()); err != nil {
		t.Fatal(err)
	}
	deleted := assertPublished("delete")
	if !deleted.After(updated) {
		t.Fatalf("expected updated_at to advance, got %v after %v", deleted, updated)
	}
}

func TestSaveObject(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// create account
	acc := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(acc))

	// add host and contract
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// pin a slab
	slab := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	if _, err := store.PinSlabs(acc, time.Time{}, slab); err != nil {
		t.Fatal(err)
	}

	// assert saving an object with metadata
	objWithMeta := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		EncryptedMetadata:    frand.Bytes(100),
		Slabs:                []slabs.SlabSlice{slab.Slice(0, 100)},
		DataSignature:        types.Signature(frand.Bytes(64)),
		MetadataSignature:    types.Signature(frand.Bytes(64)),
	}

	if err := store.PinObject(acc, objWithMeta.PinRequest()); err != nil {
		t.Fatalf("failed to save object with metadata: %v", err)
	}

	// assert we can retrieve it correctly
	got, err := store.Object(acc, objWithMeta.ID())
	if err != nil {
		t.Fatalf("failed to get object: %v", err)
	} else if len(got.EncryptedMetadataKey) != 72 {
		t.Fatalf("unexpected key length, got %d bytes", len(got.EncryptedMetadataKey))
	} else if !bytes.Equal(got.EncryptedMetadataKey, objWithMeta.EncryptedMetadataKey) {
		t.Fatal("unexpected key")
	} else if !bytes.Equal(got.EncryptedMetadata, objWithMeta.EncryptedMetadata) {
		t.Fatal("unexpected metadata")
	}

	// assert saving an object without metadata
	objNoMeta := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: nil,
		EncryptedMetadata:    nil,
		Slabs:                []slabs.SlabSlice{slab.Slice(100, 100)},
		DataSignature:        types.Signature(frand.Bytes(64)),
		MetadataSignature:    types.Signature(frand.Bytes(64)),
	}

	if err := store.PinObject(acc, objNoMeta.PinRequest()); err != nil {
		t.Fatalf("failed to save object without metadata: %v", err)
	}

	got, err = store.Object(acc, objNoMeta.ID())
	if err != nil {
		t.Fatalf("failed to get object: %v", err)
	} else if len(got.EncryptedMetadataKey) != 0 {
		t.Fatalf("unexpected key length, got %d bytes", len(got.EncryptedMetadataKey))
	} else if len(got.EncryptedMetadata) != 0 {
		t.Fatalf("unexpected metadata length, got %d bytes", len(got.EncryptedMetadata))
	}

	// assert saving an object with empty metadata slice
	objEmptyMeta := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: []byte{},
		EncryptedMetadata:    []byte{},
		Slabs:                []slabs.SlabSlice{slab.Slice(200, 100)},
		DataSignature:        types.Signature(frand.Bytes(64)),
		MetadataSignature:    types.Signature(frand.Bytes(64)),
	}

	if err := store.PinObject(acc, objEmptyMeta.PinRequest()); err != nil {
		t.Fatalf("failed to save object with empty metadata slice: %v", err)
	}

	got, err = store.Object(acc, objEmptyMeta.ID())
	if err != nil {
		t.Fatalf("failed to get object: %v", err)
	} else if len(got.EncryptedMetadataKey) != 0 {
		t.Fatalf("unexpected key length, got %d bytes", len(got.EncryptedMetadataKey))
	} else if len(got.EncryptedMetadata) != 0 {
		t.Fatalf("unexpected metadata length, got %d bytes", len(got.EncryptedMetadata))
	}
}

func TestSharedObjects(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// create 2 accounts
	acc1, acc2 := proto.Account{1}, proto.Account{2}
	for _, acc := range []proto.Account{acc1, acc2} {
		store.addTestAccount(t, types.PublicKey(acc))
	}

	hostKeys := make([]types.PublicKey, 30)
	for i := range hostKeys {
		hostKeys[i] = store.addTestHost(t)
		store.addTestContract(t, hostKeys[i])
	}

	pinRandomSlab := func(t *testing.T) slabs.SlabSlice {
		t.Helper()

		s := slabs.SlabPinParams{
			EncryptionKey: frand.Entropy256(),
			Sectors:       make([]slabs.PinnedSector, 30),
		}
		for i := range s.Sectors {
			s.Sectors[i].HostKey = hostKeys[i%len(hostKeys)]
			s.Sectors[i].Root = frand.Entropy256()
		}
		s.MinShards = uint(len(s.Sectors))

		slabIDs, err := store.PinSlabs(acc1, time.Time{}, s)
		if err != nil {
			t.Fatal(err)
		} else if id := s.Digest(); id != slabIDs[0] {
			t.Fatalf("expected slab ID %v, got %v", id, slabIDs[0])
		}

		return s.Slice(uint32(frand.Uint64n(math.MaxInt32)), uint32(frand.Uint64n(math.MaxInt32)))
	}

	// add an object with multiple slabs
	expectedSharedObj := slabs.SharedObject{
		Slabs: []slabs.SlabSlice{pinRandomSlab(t), pinRandomSlab(t), pinRandomSlab(t)},
	}
	obj := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		Slabs:                make([]slabs.SlabSlice, len(expectedSharedObj.Slabs)),
		EncryptedMetadata:    []byte("hello world"),
	}
	obj.Slabs = slices.Clone(expectedSharedObj.Slabs)
	if err := store.PinObject(acc1, obj.PinRequest()); err != nil {
		t.Fatal(err)
	}

	sharedObj, err := store.SharedObject(obj.ID())
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(expectedSharedObj, sharedObj) {
		t.Fatalf("shared objects not equal: expected %+v, got %+v", expectedSharedObj, sharedObj)
	}

	// pin the slabs to the second account
	for _, slab := range expectedSharedObj.Slabs {
		_, err := store.PinSlabs(acc2, time.Time{}, slabs.SlabPinParams{
			MinShards:     slab.MinShards,
			Sectors:       slab.Sectors,
			EncryptionKey: slab.EncryptionKey,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestObjectsForSlab(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// create 2 accounts
	acc1, acc2 := proto.Account{1}, proto.Account{2}
	for _, acc := range []proto.Account{acc1, acc2} {
		store.addTestAccount(t, types.PublicKey(acc))
	}

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// create a shared slab pinned to both accounts
	sharedSlab := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	for _, acc := range []proto.Account{acc1, acc2} {
		if _, err := store.PinSlabs(acc, time.Time{}, sharedSlab); err != nil {
			t.Fatal(err)
		}
	}

	// create a second slab only pinned to acc1
	slab2 := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	if _, err := store.PinSlabs(acc1, time.Time{}, slab2); err != nil {
		t.Fatal(err)
	}

	// create an object referencing the shared slab on each account
	obj1 := store.pinRandomObject(t, acc1, []slabs.SlabSlice{sharedSlab.Slice(0, 100)})
	obj2 := store.pinRandomObject(t, acc2, []slabs.SlabSlice{sharedSlab.Slice(0, 100)})

	// create a second object on acc1 referencing only slab2
	obj3 := store.pinRandomObject(t, acc1, []slabs.SlabSlice{slab2.Slice(0, 100)})

	// ObjectsForSlab on the shared slab should return both objects
	objects, err := store.ObjectsForSlab(sharedSlab.Digest())
	if err != nil {
		t.Fatal(err)
	} else if len(objects) != 2 {
		t.Fatalf("expected 2 objects, got %d", len(objects))
	}

	// sort by account for deterministic comparison
	sort.Slice(objects, func(i, j int) bool {
		return bytes.Compare(objects[i].Account[:], objects[j].Account[:]) < 0
	})
	if objects[0].Account != acc1 || objects[0].ObjectID != obj1.ID() {
		t.Fatalf("unexpected object: account %v, id %v", objects[0].Account, objects[0].ObjectID)
	}
	if objects[1].Account != acc2 || objects[1].ObjectID != obj2.ID() {
		t.Fatalf("unexpected object: account %v, id %v", objects[1].Account, objects[1].ObjectID)
	}

	// assert ObjectsForSlab for slab2 returns the acc1 obj
	objects, err = store.ObjectsForSlab(slab2.Digest())
	if err != nil {
		t.Fatal(err)
	} else if len(objects) != 1 {
		t.Fatalf("expected 1 object, got %d", len(objects))
	} else if objects[0].Account != acc1 || objects[0].ObjectID != obj3.ID() {
		t.Fatalf("unexpected object: account %v, id %v", objects[0].Account, objects[0].ObjectID)
	}

	// assert ObjectsForSlab for a non-existent slab returns no objects
	objects, err = store.ObjectsForSlab(slabs.SlabID(frand.Entropy256()))
	if err != nil {
		t.Fatal(err)
	} else if len(objects) != 0 {
		t.Fatalf("expected 0 objects, got %d", len(objects))
	}
}

// TestObjectAccounts asserts that ObjectAccounts returns every account that
// pinned an object with the given key, along with its connect key, and that
// blocking the object does not hide them.
func TestObjectAccounts(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// create 3 accounts, acc1 and acc3 share a connect key
	ck1, _ := store.addTestAppConnectKey(t)
	ck2, _ := store.addTestAppConnectKey(t)
	acc1, acc2, acc3 := proto.Account{1}, proto.Account{2}, proto.Account{3}
	connectKeys := map[proto.Account]string{
		acc1: ck1,
		acc2: ck2,
		acc3: ck1,
	}
	for _, acc := range []proto.Account{acc1, acc2, acc3} {
		store.addTestAccountForKey(t, connectKeys[acc], types.PublicKey(acc))
	}

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// create a shared slab pinned to acc1 and acc2
	sharedSlab := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	for _, acc := range []proto.Account{acc1, acc2} {
		if _, err := store.PinSlabs(acc, time.Time{}, sharedSlab); err != nil {
			t.Fatal(err)
		}
	}

	// create a second slab only pinned to acc3
	slab2 := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	if _, err := store.PinSlabs(acc3, time.Time{}, slab2); err != nil {
		t.Fatal(err)
	}

	// the object key is derived from its slabs, so pinning an object with
	// the same slabs on acc1 and acc2 gives both the same key
	obj1 := store.pinRandomObject(t, acc1, []slabs.SlabSlice{sharedSlab.Slice(0, 100)})
	store.pinRandomObject(t, acc2, []slabs.SlabSlice{sharedSlab.Slice(0, 100)})

	// create an object on acc3 referencing only slab2
	obj2 := store.pinRandomObject(t, acc3, []slabs.SlabSlice{slab2.Slice(0, 100)})

	assertObjectAccounts := func(objectKey types.Hash256, offset, limit int, expected []proto.Account) {
		t.Helper()
		objectAccounts, err := store.ObjectAccounts(objectKey, offset, limit)
		if err != nil {
			t.Fatal(err)
		} else if len(objectAccounts) != len(expected) {
			t.Fatalf("expected %d accounts, got %d", len(expected), len(objectAccounts))
		}
		for i, oa := range objectAccounts {
			if oa.AccountKey != expected[i] {
				t.Fatalf("expected account %v, got %v", expected[i], oa.AccountKey)
			} else if oa.ConnectKey != connectKeys[oa.AccountKey] {
				t.Fatalf("expected connect key %q, got %q", connectKeys[oa.AccountKey], oa.ConnectKey)
			}
		}
	}

	assertObjectAccounts(obj1.ID(), 0, 10, []proto.Account{acc1, acc2})
	assertObjectAccounts(obj1.ID(), 0, 1, []proto.Account{acc1})
	assertObjectAccounts(obj1.ID(), 1, 1, []proto.Account{acc2})
	assertObjectAccounts(obj1.ID(), 2, 1, nil)
	assertObjectAccounts(obj2.ID(), 0, 10, []proto.Account{acc3})

	if _, err := store.ObjectAccounts(frand.Entropy256(), 0, 10); !errors.Is(err, slabs.ErrObjectNotFound) {
		t.Fatalf("expected %v, got %v", slabs.ErrObjectNotFound, err)
	}

	// blocked objects stay pinned, so their accounts are still returned
	if err := store.BlockObject(obj1.ID(), "tos violation", nil); err != nil {
		t.Fatal(err)
	}
	assertObjectAccounts(obj1.ID(), 0, 10, []proto.Account{acc1, acc2})
}

func TestPinnedObjectSlabs(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(acc))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	obj := store.pinTestObject(t, acc, hk)
	key := obj.ID()
	want, err := store.ObjectSlabs(acc, key, 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if got, err := store.PinnedObjectSlabs(key); err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(got, want) {
		t.Fatalf("expected slabs %+v, got %+v", want, got)
	}

	// blocked objects are still served
	if err := store.BlockObject(key, "dmca", nil); err != nil {
		t.Fatal(err)
	} else if got, err := store.PinnedObjectSlabs(key); err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(got, want) {
		t.Fatalf("expected slabs %+v, got %+v", want, got)
	}

	// unpinned keys are not found
	if _, err := store.PinnedObjectSlabs(frand.Entropy256()); !errors.Is(err, slabs.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound, got %v", err)
	}

	// space pins are found too
	spaceKey := store.addTestSpace(t, acc).PublicKey()
	spaceObj := store.pinTestObject(t, acc, hk)
	if err := store.PinSpaceObject(acc, spaceKey, spaceObj.PinRequest()); err != nil {
		t.Fatal(err)
	}
	spaceWant, err := store.SpaceObject(acc, spaceKey, spaceObj.ID())
	if err != nil {
		t.Fatal(err)
	} else if err := store.DeleteObject(acc, spaceObj.ID()); err != nil {
		t.Fatal(err)
	} else if got, err := store.PinnedObjectSlabs(spaceObj.ID()); err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(got, spaceWant.Slabs) {
		t.Fatalf("expected slabs %+v, got %+v", spaceWant.Slabs, got)
	}
}

func TestSpaceObjectLookups(t *testing.T) {
	store := initPostgres(t, zap.NewNop())
	owner, writer := proto.Account{1}, proto.Account{2}
	ownerConnectKey, _ := store.addTestAppConnectKey(t)
	writerConnectKey, _ := store.addTestAppConnectKey(t)
	store.addTestAccountForKey(t, ownerConnectKey, types.PublicKey(owner))
	store.addTestAccountForKey(t, writerConnectKey, types.PublicKey(writer))
	spaceKeys := []types.PublicKey{
		store.addTestSpace(t, owner).PublicKey(),
		store.addTestSpace(t, owner).PublicKey(),
	}
	for _, key := range spaceKeys {
		if err := store.InviteSpaceMember(testSpaceInvitation(owner, writer, key, spaces.Write)); err != nil {
			t.Fatal(err)
		} else if err := store.AcceptSpaceInvitation(writer, key, frand.Bytes(72)); err != nil {
			t.Fatal(err)
		}
	}
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)
	params := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: frand.Entropy256(), HostKey: hk}},
	}
	if _, err := store.PinSlabs(writer, time.Time{}, params); err != nil {
		t.Fatal(err)
	}
	obj := store.pinRandomObject(t, writer, []slabs.SlabSlice{params.Slice(0, 100), params.Slice(100, 100)})
	for _, key := range spaceKeys {
		if err := store.PinSpaceObject(writer, key, obj.PinRequest()); err != nil {
			t.Fatal(err)
		}
	}

	assertLookups := func(expected []slabs.ObjectAccount) {
		t.Helper()
		if got, err := store.ObjectAccounts(obj.ID(), 0, 10); err != nil {
			t.Fatal(err)
		} else if !slices.Equal(got, expected) {
			t.Fatalf("object accounts: got %+v, want %+v", got, expected)
		}
		objects, err := store.ObjectsForSlab(params.Digest())
		if err != nil {
			t.Fatal(err)
		} else if len(objects) != len(expected) {
			t.Fatalf("expected %d slab objects, got %+v", len(expected), objects)
		}
		want := make(map[slabs.SlabObject]bool)
		for _, account := range expected {
			want[slabs.SlabObject{Account: account.AccountKey, ObjectID: obj.ID(), SpaceKey: account.SpaceKey}] = true
		}
		for _, object := range objects {
			if !want[object] {
				t.Fatalf("unexpected or duplicate slab object: %+v", object)
			}
			delete(want, object)
		}
	}
	expected := []slabs.ObjectAccount{
		{AccountKey: writer, ConnectKey: writerConnectKey},
		{AccountKey: owner, ConnectKey: ownerConnectKey, SpaceKey: spaceKeys[0]},
		{AccountKey: owner, ConnectKey: ownerConnectKey, SpaceKey: spaceKeys[1]},
	}
	assertLookups(expected)
	for _, page := range []struct{ offset, limit int }{{0, 1}, {0, 2}, {1, 2}, {3, 1}} {
		got, err := store.ObjectAccounts(obj.ID(), page.offset, page.limit)
		if err != nil {
			t.Fatal(err)
		} else if want := expected[page.offset:min(page.offset+page.limit, len(expected))]; !slices.Equal(got, want) {
			t.Fatalf("object accounts at offset %d, limit %d: got %+v, want %+v", page.offset, page.limit, got, want)
		}
	}
	if err := store.BlockObject(obj.ID(), "tos violation", nil); err != nil {
		t.Fatal(err)
	}
	assertLookups(expected)
	if err := store.DeleteObject(writer, obj.ID()); err != nil {
		t.Fatal(err)
	}
	assertLookups(expected[1:])
	if err := store.DeleteSpaceObject(owner, spaceKeys[0], obj.ID()); err != nil {
		t.Fatal(err)
	}
	assertLookups(expected[2:])
	if err := store.DeleteSpaceObject(owner, spaceKeys[1], obj.ID()); err != nil {
		t.Fatal(err)
	} else if _, err := store.ObjectAccounts(obj.ID(), 0, 10); !errors.Is(err, slabs.ErrObjectNotFound) {
		t.Fatalf("expected %v, got %v", slabs.ErrObjectNotFound, err)
	} else if objects, err := store.ObjectsForSlab(params.Digest()); err != nil || len(objects) != 0 {
		t.Fatalf("expected no slab objects, got %+v, %v", objects, err)
	}
}

// TestDeleteObjectUnpinsSlabs asserts that deleting an object unpins the slabs
// that are no longer referenced by any of the account's objects and queues
// them for deletion, while slabs referenced by other objects or pinned by
// other accounts stay alive.
func TestDeleteObjectUnpinsSlabs(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc1, acc2 := proto.Account{1}, proto.Account{2}
	for _, acc := range []proto.Account{acc1, acc2} {
		store.addTestAccount(t, types.PublicKey(acc))
	}

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// slabShared is referenced by both of acc1's objects, slabSole only by
	// acc1's first object and slabForeign by acc1's first object as well as
	// acc2's object
	slabShared := newTestSlab(hk)
	slabSole := newTestSlab(hk)
	slabForeign := newTestSlab(hk)
	store.pinTestSlabs(t, acc1, slabShared, slabSole, slabForeign)
	store.pinTestSlabs(t, acc2, slabForeign)

	// obj1 references slabSole twice to make sure duplicate references are
	// handled
	obj1 := store.pinRandomObject(t, acc1, []slabs.SlabSlice{
		slabShared.Slice(0, 100),
		slabSole.Slice(0, 100),
		slabSole.Slice(100, 200),
		slabForeign.Slice(0, 100),
	})
	obj2 := store.pinRandomObject(t, acc1, []slabs.SlabSlice{slabShared.Slice(0, 100)})
	obj3 := store.pinRandomObject(t, acc2, []slabs.SlabSlice{slabForeign.Slice(0, 100)})

	assertSlabExists := func(id slabs.SlabID, exists bool) {
		t.Helper()

		_, err := store.Slab(id)
		if exists && err != nil {
			t.Fatalf("expected slab %v to exist, got %v", id, err)
		} else if !exists && !errors.Is(err, slabs.ErrSlabNotFound) {
			t.Fatalf("expected slab %v to be gone, got %v", id, err)
		}
	}

	store.assertPinnedSlabs(t, acc1, slabShared.Digest(), slabSole.Digest(), slabForeign.Digest())
	store.assertPinnedSlabs(t, acc2, slabForeign.Digest())

	// delete obj1; slabSole and slabForeign are no longer referenced by any of
	// acc1's objects and are unpinned, slabShared is still referenced by obj2
	if err := store.DeleteObject(acc1, obj1.ID()); err != nil {
		t.Fatal(err)
	}
	store.assertPinnedSlabs(t, acc1, slabShared.Digest())
	store.assertPinnedSlabs(t, acc2, slabForeign.Digest())

	// process the deletion queue; slabSole is deleted, slabForeign survives
	// since acc2 still pins it
	store.pruneAllDeletedSlabs(t)
	assertSlabExists(slabShared.Digest(), true)
	assertSlabExists(slabSole.Digest(), false)
	assertSlabExists(slabForeign.Digest(), true)

	// delete the remaining objects; all pins are removed
	if err := store.DeleteObject(acc1, obj2.ID()); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteObject(acc2, obj3.ID()); err != nil {
		t.Fatal(err)
	}
	store.assertPinnedSlabs(t, acc1)
	store.assertPinnedSlabs(t, acc2)

	store.pruneAllDeletedSlabs(t)
	assertSlabExists(slabShared.Digest(), false)
	assertSlabExists(slabForeign.Digest(), false)
	store.assertStoreCleanedUp(t)
}

// TestPinObjectAfterScheduledDeletion asserts that an object can be pinned
// while its slabs are queued for deletion and that processing the queue
// afterwards keeps the referenced slabs alive.
func TestPinObjectAfterScheduledDeletion(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc1, acc2 := proto.Account{1}, proto.Account{2}
	for _, acc := range []proto.Account{acc1, acc2} {
		store.addTestAccount(t, types.PublicKey(acc))
	}

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// both accounts pin the slab, only acc1 references it with an object
	slab := newTestSlab(hk)
	store.pinTestSlabs(t, acc1, slab)
	store.pinTestSlabs(t, acc2, slab)
	obj1 := store.pinRandomObject(t, acc1, []slabs.SlabSlice{slab.Slice(0, 100)})

	// delete the object; the slab is unpinned for acc1 and queued for deletion
	if err := store.DeleteObject(acc1, obj1.ID()); err != nil {
		t.Fatal(err)
	}

	// acc1 unpinned the slab, so it can't pin the object again without
	// re-pinning the slab first
	obj2 := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		Slabs:                []slabs.SlabSlice{slab.Slice(0, 100)},
		DataSignature:        (types.Signature)(frand.Bytes(64)),
		MetadataSignature:    (types.Signature)(frand.Bytes(64)),
	}
	if err := store.PinObject(acc1, obj2.PinRequest()); !errors.Is(err, slabs.ErrObjectUnpinnedSlab) {
		t.Fatalf("expected ErrObjectUnpinnedSlab, got %v", err)
	}

	// acc2 still pins the slab and pins the object while the slab is queued
	// for deletion
	obj2 = store.pinRandomObject(t, acc2, []slabs.SlabSlice{slab.Slice(0, 100)})

	// processing the queue must not delete the slab
	store.pruneAllDeletedSlabs(t)
	if _, err := store.Slab(slab.Digest()); err != nil {
		t.Fatalf("expected slab to survive the prune, got %v", err)
	}

	// simulate the transient state where an object references the slab while
	// no account pins it; the prune must keep the slab alive as well
	_, err := store.pool.Exec(t.Context(), `DELETE FROM account_slabs`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.pool.Exec(t.Context(), `INSERT INTO slab_deletion_queue (slab_id) SELECT id FROM slabs`)
	if err != nil {
		t.Fatal(err)
	}
	store.pruneAllDeletedSlabs(t)
	if _, err := store.Slab(slab.Digest()); err != nil {
		t.Fatalf("expected referenced slab to survive the prune, got %v", err)
	}

	// the object must still be fully intact
	obj, err := store.Object(acc2, obj2.ID())
	if err != nil {
		t.Fatal(err)
	} else if len(obj.Slabs) != 1 {
		t.Fatalf("expected 1 slab, got %d", len(obj.Slabs))
	} else if len(obj.Slabs[0].Sectors) != len(slab.Sectors) {
		t.Fatalf("expected %d sectors, got %d", len(slab.Sectors), len(obj.Slabs[0].Sectors))
	}
}

// TestUnpinSlabInUse asserts that a slab can not be unpinned while an object
// of the same account references it, that objects of other accounts don't
// block the unpin, and that deleting the object cleans the slab up through the
// regular unpin path.
func TestUnpinSlabInUse(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	accA, accB := proto.Account{1}, proto.Account{2}
	for _, acc := range []proto.Account{accA, accB} {
		store.addTestAccount(t, types.PublicKey(acc))
	}

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// both accounts pin the slab, only accB references it with an object
	slab := newTestSlab(hk)
	store.pinTestSlabs(t, accA, slab)
	store.pinTestSlabs(t, accB, slab)
	obj := store.pinRandomObject(t, accB, []slabs.SlabSlice{slab.Slice(0, 100)})

	// explicitly unpinning the slab while the account's own object references
	// it must fail
	if err := store.UnpinSlab(accB, slab.Digest()); !errors.Is(err, slabs.ErrSlabInUse) {
		t.Fatalf("expected ErrSlabInUse, got %v", err)
	}

	// accB's object doesn't prevent accA from unpinning the slab
	if err := store.UnpinSlab(accA, slab.Digest()); err != nil {
		t.Fatal(err)
	}

	// the queued deletion must not remove the slab since accB still pins it
	store.pruneAllDeletedSlabs(t)
	if _, err := store.Slab(slab.Digest()); err != nil {
		t.Fatalf("expected slab to survive the prune, got %v", err)
	}

	// deleting the object unpins the slab and queues it for deletion
	if err := store.DeleteObject(accB, obj.ID()); err != nil {
		t.Fatal(err)
	}
	if err := store.UnpinSlab(accB, slab.Digest()); !errors.Is(err, slabs.ErrSlabNotFound) {
		t.Fatalf("expected ErrSlabNotFound, got %v", err)
	}
	store.pruneAllDeletedSlabs(t)
	if _, err := store.Slab(slab.Digest()); !errors.Is(err, slabs.ErrSlabNotFound) {
		t.Fatalf("expected slab to be deleted, got %v", err)
	}

	store.assertStoreCleanedUp(t)
}

// TestDeleteObjectKeepsObjectlessPin asserts that deleting the only object
// referencing a slab unpins it for the deleting account only; another account
// pinning the slab without any object keeps its pin and the slab survives the
// deletion queue.
func TestDeleteObjectKeepsObjectlessPin(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	accA, accB := proto.Account{1}, proto.Account{2}
	for _, acc := range []proto.Account{accA, accB} {
		store.addTestAccount(t, types.PublicKey(acc))
	}

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// account A pins the slab without attaching it to an object, account B
	// pins it and references it with an object
	slab := newTestSlab(hk)
	store.pinTestSlabs(t, accA, slab)
	store.pinTestSlabs(t, accB, slab)
	obj := store.pinRandomObject(t, accB, []slabs.SlabSlice{slab.Slice(0, 100)})

	// delete the object; B's pin is removed, A's pin stays
	if err := store.DeleteObject(accB, obj.ID()); err != nil {
		t.Fatal(err)
	}

	store.assertPinnedSlabs(t, accA, slab.Digest())
	store.assertPinnedSlabs(t, accB)

	// processing the queue must not delete the slab since A still pins it
	store.pruneAllDeletedSlabs(t)
	store.assertPinnedSlabs(t, accA, slab.Digest())
	store.assertPinnedSlabs(t, accB)
	if _, err := store.PinnedSlab(accA, slab.Digest()); err != nil {
		t.Fatalf("expected slab to still be pinned by account A, got %v", err)
	}
	if _, err := store.PinnedSlab(accB, slab.Digest()); !errors.Is(err, slabs.ErrSlabNotFound) {
		t.Fatalf("expected slab to no longer be pinned by account B, got %v", err)
	}
}

// TestParallelObjectDeletion races deletions of objects sharing a slab as well
// as explicit unpins against object deletions. The shared slab must be cleaned
// up exactly once and the account's pinned totals must return to zero.
func TestParallelObjectDeletion(t *testing.T) {
	const rounds = 30

	store := initPostgres(t, zap.NewNop())

	acc := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(acc))

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// two objects sharing a slab are deleted in parallel; exactly one of the
	// deletions must unpin the shared slab
	for range rounds {
		shared := newTestSlab(hk)
		store.pinTestSlabs(t, acc, shared)
		obj1 := store.pinRandomObject(t, acc, []slabs.SlabSlice{shared.Slice(0, 100)})
		obj2 := store.pinRandomObject(t, acc, []slabs.SlabSlice{shared.Slice(0, 100), shared.Slice(100, 200)})

		errs := make(chan error, 2)
		for _, key := range []types.Hash256{obj1.ID(), obj2.ID()} {
			go func() {
				errs <- store.DeleteObject(acc, key)
			}()
		}
		for range 2 {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}

		store.pruneAllDeletedSlabs(t)
		if _, err := store.Slab(shared.Digest()); !errors.Is(err, slabs.ErrSlabNotFound) {
			t.Fatalf("expected slab to be deleted, got %v", err)
		}
		store.assertStoreCleanedUp(t)
	}

	// pinning a new object referencing the slab races the deletion of the
	// last object referencing it; the pin must either succeed with the slab
	// still pinned or fail with ErrObjectUnpinnedSlab — it must never
	// succeed while the deletion removes the pin
	for range rounds {
		slab := newTestSlab(hk)
		store.pinTestSlabs(t, acc, slab)
		obj1 := store.pinRandomObject(t, acc, []slabs.SlabSlice{slab.Slice(0, 100)})
		obj2 := slabs.SealedObject{
			EncryptedDataKey:     frand.Bytes(72),
			EncryptedMetadataKey: frand.Bytes(72),
			Slabs:                []slabs.SlabSlice{slab.Slice(0, 100), slab.Slice(100, 200)},
			DataSignature:        (types.Signature)(frand.Bytes(64)),
			MetadataSignature:    (types.Signature)(frand.Bytes(64)),
		}

		delErrCh := make(chan error, 1)
		pinErrCh := make(chan error, 1)
		go func() {
			delErrCh <- store.DeleteObject(acc, obj1.ID())
		}()
		go func() {
			pinErrCh <- store.PinObject(acc, obj2.PinRequest())
		}()
		if err := <-delErrCh; err != nil {
			t.Fatal(err)
		}
		pinErr := <-pinErrCh
		if pinErr != nil && !errors.Is(pinErr, slabs.ErrObjectUnpinnedSlab) {
			t.Fatal(pinErr)
		}

		if pinErr == nil {
			// the object was pinned, so the account must still pin the slab
			ids, err := store.SlabIDs(acc, 0, math.MaxInt64)
			if err != nil {
				t.Fatal(err)
			} else if !slices.Contains(ids, slab.Digest()) {
				t.Fatal("pinned object references a slab the account no longer pins")
			}
			if err := store.DeleteObject(acc, obj2.ID()); err != nil {
				t.Fatal(err)
			}
		}

		store.pruneAllDeletedSlabs(t)
		if _, err := store.Slab(slab.Digest()); !errors.Is(err, slabs.ErrSlabNotFound) {
			t.Fatalf("expected slab to be deleted, got %v", err)
		}
		store.assertStoreCleanedUp(t)
	}

	// an explicit unpin races the deletion of the last object referencing the
	// slab; the account's totals must only be decremented once
	for range rounds {
		slab := newTestSlab(hk)
		store.pinTestSlabs(t, acc, slab)
		obj := store.pinRandomObject(t, acc, []slabs.SlabSlice{slab.Slice(0, 100)})

		errs := make(chan error, 2)
		go func() {
			errs <- store.DeleteObject(acc, obj.ID())
		}()
		go func() {
			// the slab is in use until the object is deleted and unpinned
			// right after, so the explicit unpin always fails with one of the
			// two errors depending on how the calls interleave
			if err := store.UnpinSlab(acc, slab.Digest()); errors.Is(err, slabs.ErrSlabInUse) || errors.Is(err, slabs.ErrSlabNotFound) {
				errs <- nil
			} else {
				errs <- fmt.Errorf("expected ErrSlabInUse or ErrSlabNotFound, got %w", err)
			}
		}()
		for range 2 {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}

		store.pruneAllDeletedSlabs(t)
		if _, err := store.Slab(slab.Digest()); !errors.Is(err, slabs.ErrSlabNotFound) {
			t.Fatalf("expected slab to be deleted, got %v", err)
		}
		store.assertStoreCleanedUp(t)
	}
}

// BenchmarkPublishObjectEvents reports how long one publish holds the settings
// row at a range of batch sizes.
func BenchmarkPublishObjectEvents(b *testing.B) {
	const backlog = 1_000_000

	for _, limit := range []int{500, 1000, 2500, 5000, 10000, 25000, 50000, 100000} {
		b.Run(fmt.Sprintf("batch_%d", limit), func(b *testing.B) {
			store := initPostgres(b, zap.NewNop())
			exec := func(query string, args ...any) {
				if _, err := store.pool.Exec(b.Context(), query, args...); err != nil {
					b.Fatal(err)
				}
			}

			for range 10 {
				store.addTestAccount(b, types.PublicKey(frand.Entropy256()))
			}
			exec(`
INSERT INTO object_events (account_id, object_key, was_deleted, updated_at)
SELECT ids[1 + i % array_length(ids, 1)], sha256(int8send(i)), false, NULL
FROM generate_series(1, $1::BIGINT) AS i,
	(SELECT array_agg(id ORDER BY id) AS ids FROM accounts) AS a`, backlog)
			exec(`ANALYZE object_events`)

			b.ResetTimer()
			for b.Loop() {
				b.StopTimer()
				// a publisher takes one batch per second, rewinding the cursor
				// lets the next batch run without waiting it out
				exec(`UPDATE global_settings SET object_events_last_published = '-infinity'`)
				b.StartTimer()

				if err := store.publishObjectEvents(limit); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()

			// a drained backlog turns publishes into no-ops and understates the cost
			if stats, err := store.ObjectStats(); err != nil {
				b.Fatal(err)
			} else if stats.UnpublishedEvents == 0 {
				b.Fatal("backlog drained, raise it for this benchtime")
			}

			// the publisher takes one batch per objectEventPublishInterval, or
			// runs back to back once a batch outlasts one, so this is the rate
			// indexd can sustain at this batch size
			publish := b.Elapsed() / time.Duration(b.N)
			b.ReportMetric(float64(limit)/max(publish, time.Second).Seconds(), "events/s")

			// what that rate costs, the share of the tick a publish spends
			// holding the settings row against the chain subscriber
			b.ReportMetric(100*min(publish, time.Second).Seconds(), "tick%")
		})
	}
}

func BenchmarkSaveObject(b *testing.B) {
	store := initPostgres(b, zap.NewNop())

	// create 2 accounts
	acc1, acc2 := proto.Account{1}, proto.Account{2}
	for _, acc := range []proto.Account{acc1, acc2} {
		store.addTestAccount(b, types.PublicKey(acc))
	}

	hostKeys := make([]types.PublicKey, 30)
	for i := range hostKeys {
		hostKeys[i] = store.addTestHost(b)
		store.addTestContract(b, hostKeys[i])
	}

	var objs []slabs.SealedObject
	pinObject := func(b *testing.B) (obj slabs.SealedObject) {
		b.Helper()

		s := slabs.SlabPinParams{
			MinShards:     uint(frand.Intn(10)) + 1,
			EncryptionKey: frand.Entropy256(),
			Sectors:       make([]slabs.PinnedSector, 30),
		}
		for i := range s.Sectors {
			s.Sectors[i].HostKey = hostKeys[i%len(hostKeys)]
			s.Sectors[i].Root = frand.Entropy256()
		}

		slabIDs, err := store.PinSlabs(acc1, time.Time{}, s)
		if err != nil {
			b.Fatal(err)
		}
		slabID := slabIDs[0]

		if id := s.Digest(); id != slabID {
			b.Fatalf("expected slab ID %v, got %v", id, slabID)
		}

		obj.Slabs = append(obj.Slabs, s.Slice(0, 256))
		for i := 0; i < 20 && i < len(objs); i++ {
			slab := objs[i].Slabs[0]
			slab.Offset, slab.Length = 0, 256
			obj.Slabs = append(obj.Slabs, slab)
		}
		obj.EncryptedMetadata = frand.Bytes(1024)
		obj.EncryptedDataKey = frand.Bytes(72)
		obj.DataSignature = types.Signature(frand.Bytes(64))
		obj.EncryptedMetadataKey = frand.Bytes(72)
		obj.MetadataSignature = types.Signature(frand.Bytes(64))

		return
	}

	for range 10000 {
		obj := pinObject(b)
		if err := store.PinObject(acc1, obj.PinRequest()); err != nil {
			b.Fatal(err)
		}
		objs = append(objs, obj)
	}

	obj := pinObject(b)
	pinReq := obj.PinRequest()
	for b.Loop() {
		if err := store.PinObject(acc1, pinReq); err != nil {
			b.Fatal(err)
		}
	}
}
