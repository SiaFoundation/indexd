package postgres

import (
	"bytes"
	"database/sql"
	"errors"
	"maps"
	"math"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/slabs"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"lukechampine.com/frand"
)

type eventCursors struct {
	personal slabs.Cursor
	space    slabs.Cursor
}

func TestSlab(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))
	account := proto.Account{1}

	// add account
	store.addTestAccount(t, types.PublicKey(account))

	// add hosts
	hosts := make([]types.PublicKey, 30)
	for i := range hosts {
		hosts[i] = store.addTestHost(t)
		store.addTestContract(t, hosts[i], frand.Entropy256())
	}

	// pin slab
	params := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     10,
		Sectors:       make([]slabs.PinnedSector, 0, len(hosts)),
	}
	var expectedSectors []slabs.Sector
	for _, host := range hosts {
		root := frand.Entropy256()
		params.Sectors = append(params.Sectors, slabs.PinnedSector{
			Root:    root,
			HostKey: host,
		})
		expectedSectors = append(expectedSectors, slabs.Sector{
			Root:       root,
			HostKey:    &host,
			ContractID: nil, // not pinned to a contract
		})
	}

	// pin slab
	slabIDs, err := store.PinSlabs(account, time.Time{}, params)
	if err != nil {
		t.Fatal(err)
	}

	// fetch slab
	got, err := store.Slab(slabIDs[0])
	if err != nil {
		t.Fatal(err)
	}

	// assert it matches the expected slab
	expected := slabs.Slab{
		ID:            params.Digest(),
		EncryptionKey: params.EncryptionKey,
		MinShards:     params.MinShards,
		Sectors:       expectedSectors,
		PinnedAt:      got.PinnedAt, // ignore pinned at
	}
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("expected slab %v, got %v", expected, got)
	} else if expected.PinnedAt.IsZero() {
		t.Fatal("expected slab to be pinned at a non-zero time")
	}

	// pin the first sector to a contract
	hk := hosts[0]
	fcid := types.FileContractID(hk)
	if err := store.AddFormedContract(hk, fcid, newTestRevision(hk), types.ZeroCurrency, types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
		t.Fatal(err)
	} else if err := store.PinSectors(fcid, []types.Hash256{params.Sectors[0].Root}); err != nil {
		t.Fatal(err)
	}

	// fetch slab again
	got, err = store.Slab(slabIDs[0])
	if err != nil {
		t.Fatal(err)
	}

	// assert it matches the expected slab with the pinned sector
	expected.Sectors[0].ContractID = &fcid
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("expected slab %v, got %v", expected, got)
	}
}

func TestSlabVersionRoundTrip(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	hosts := make([]types.PublicKey, 3)
	for i := range hosts {
		hosts[i] = store.addTestHost(t)
		store.addTestContract(t, hosts[i])
	}

	params := slabs.SlabPinParams{
		Version:       1,
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors:       make([]slabs.PinnedSector, 0, len(hosts)),
	}
	for _, host := range hosts {
		params.Sectors = append(params.Sectors, slabs.PinnedSector{
			Root:    frand.Entropy256(),
			HostKey: host,
		})
	}

	slabIDs, err := store.PinSlabs(account, time.Time{}, params)
	if err != nil {
		t.Fatal(err)
	}

	// the version is folded into the slab ID
	if slabIDs[0] != params.Digest() {
		t.Fatalf("expected slab ID %v, got %v", params.Digest(), slabIDs[0])
	}

	slab, err := store.Slab(slabIDs[0])
	if err != nil {
		t.Fatal(err)
	} else if slab.Version != 1 {
		t.Fatalf("Slab: expected version 1, got %d", slab.Version)
	}

	pinned, err := store.PinnedSlab(account, slabIDs[0])
	if err != nil {
		t.Fatal(err)
	} else if pinned.Version != 1 {
		t.Fatalf("PinnedSlab: expected version 1, got %d", pinned.Version)
	}

	bulk, err := store.Slabs(account, slabIDs)
	if err != nil {
		t.Fatal(err)
	} else if len(bulk) != 1 {
		t.Fatalf("expected 1 slab, got %d", len(bulk))
	} else if bulk[0].Version != 1 {
		t.Fatalf("Slabs: expected version 1, got %d", bulk[0].Version)
	}
}

func TestMarkSlabRepaired(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// add account
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add host
	host := store.addTestHost(t)
	store.addTestContract(t, host)

	// add slab
	slabIDs, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{Root: frand.Entropy256(), HostKey: host},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	assertSlabState := func(expectedRepairs int, expectedNextAttempt time.Time) {
		t.Helper()

		roughlyEqual := func(a, b time.Time, slack time.Duration) bool {
			if diff := a.Sub(b); diff < -slack || diff > slack {
				return false
			}
			return true
		}

		var consecutiveFailedRepairs int
		var nextRepairAttempt time.Time
		if err := store.pool.QueryRow(t.Context(), `
			SELECT consecutive_failed_repairs, next_repair_attempt
			FROM slabs
			WHERE digest = $1`, sqlHash256(slabIDs[0])).Scan(&consecutiveFailedRepairs, &nextRepairAttempt); err != nil {
			t.Fatal(err)
		} else if consecutiveFailedRepairs != expectedRepairs {
			t.Fatalf("expected %d consecutive failed repairs, got %d", expectedRepairs, consecutiveFailedRepairs)
		} else if !roughlyEqual(nextRepairAttempt, expectedNextAttempt, time.Second) {
			t.Fatalf("expected next repair attempt %s, got %s", expectedNextAttempt, nextRepairAttempt)
		}
	}

	simulateFailedRepair := func() {
		t.Helper()
		if err = store.MarkSlabRepaired(slabIDs[0], false); err != nil {
			t.Fatal(err)
		}
	}

	simulateSuccessfulRepair := func() {
		t.Helper()
		if err = store.MarkSlabRepaired(slabIDs[0], true); err != nil {
			t.Fatal(err)
		}
	}

	// assert initial state
	assertSlabState(0, time.Now())

	// assert state after failed repair
	simulateFailedRepair()
	assertSlabState(1, time.Now().Add(minRepairBackoff))

	// assert backoff is capped at maxRepairBackoff (at 6 consec. failures we exceed it)
	for i := range 6 {
		simulateFailedRepair()
		if i < 4 {
			assertSlabState(i+2, time.Now().Add(minRepairBackoff*time.Duration(1<<(i+1))))
		} else {
			assertSlabState(i+2, time.Now().Add(maxRepairBackoff))
		}
	}

	// assert the backoff doesn't overflow and the counter saturates
	for _, n := range []int{21, 22, 62, 63, math.MaxInt16 - 1, math.MaxInt16} {
		if _, err := store.pool.Exec(t.Context(), "UPDATE slabs SET consecutive_failed_repairs = $1", n); err != nil {
			t.Fatal(err)
		}
		simulateFailedRepair()
		assertSlabState(min(n+1, math.MaxInt16), time.Now().Add(maxRepairBackoff))
	}

	// assert state after successful repair
	oneHourAgo := time.Now().Add(-1 * time.Hour)
	_, err = store.pool.Exec(t.Context(), "UPDATE slabs SET next_repair_attempt = $1", oneHourAgo)
	if err != nil {
		t.Fatal(err)
	}
	simulateSuccessfulRepair()
	assertSlabState(0, oneHourAgo)
}

// drainSlabEvents resets the event positions of the slabs marked for
// republishing, standing in for a completed maintenance tick.
func (s *Store) drainSlabEvents(t testing.TB) {
	t.Helper()
	if err := s.RepublishPendingSlabEvents(); err != nil {
		t.Fatal(err)
	}
}

// assertNoObjectEvent asserts no event follows the cursors in any listing.
func (s *Store) assertNoObjectEvent(t testing.TB, account proto.Account, space types.PublicKey, cursors *eventCursors) {
	t.Helper()
	s.assertObjectEvents(t, account, space, cursors, false)
}

// assertObjectEvents asserts keys are the only events after the cursors in
// every listing and moves the cursors past them.
func (s *Store) assertObjectEvents(t testing.TB, account proto.Account, space types.PublicKey, cursors *eventCursors, unrecoverable bool, keys ...types.Hash256) {
	t.Helper()
	s.drainSlabEvents(t)

	objectEvents := s.listEvents(t, account, cursors.personal)
	spaceEvents, err := s.ListSpaceObjects(account, space, cursors.space, 10)
	if err != nil {
		t.Fatal(err)
	}
	for name, events := range map[string][]slabs.ObjectEvent{"objects": objectEvents, "space objects": spaceEvents} {
		if len(events) != len(keys) {
			t.Fatal(name, "unexpected", len(events))
		}
		for _, e := range events {
			if !slices.Contains(keys, e.Key) || e.Deleted || e.Object == nil || e.Unrecoverable != unrecoverable {
				t.Fatal(name, "unexpected", e.Key, e.Deleted, e.Object == nil, e.Unrecoverable)
			}
		}
	}

	slablessEvents, err := s.ListObjectsWithoutSlabs(account, cursors.personal, 10)
	if err != nil {
		t.Fatal(err)
	}
	slablessSpaceEvents, err := s.ListSpaceObjectsWithoutSlabs(account, space, cursors.space, 10)
	if err != nil {
		t.Fatal(err)
	}
	for name, events := range map[string][]slabs.ObjectEventWithoutSlabs{"objects without slabs": slablessEvents, "space objects without slabs": slablessSpaceEvents} {
		if len(events) != len(keys) {
			t.Fatal(name, "unexpected", len(events))
		}
		for _, e := range events {
			if !slices.Contains(keys, e.Key) || e.Deleted || e.Object == nil || e.Unrecoverable != unrecoverable {
				t.Fatal(name, "unexpected", e.Key, e.Deleted, e.Object == nil, e.Unrecoverable)
			}
		}
	}

	if len(keys) == 0 {
		return
	}
	last := objectEvents[len(objectEvents)-1]
	cursors.personal = slabs.Cursor{After: last.UpdatedAt, Key: last.Key}
	last = spaceEvents[len(spaceEvents)-1]
	cursors.space = slabs.Cursor{After: last.UpdatedAt, Key: last.Key}
}

// latestEventCursors returns cursors past every published event.
func (s *Store) latestEventCursors(t testing.TB, account proto.Account, space types.PublicKey) (cursors eventCursors) {
	t.Helper()
	if events := s.listEvents(t, account, slabs.Cursor{}); len(events) > 0 {
		last := events[len(events)-1]
		cursors.personal = slabs.Cursor{After: last.UpdatedAt, Key: last.Key}
	}

	if events, err := s.ListSpaceObjects(account, space, slabs.Cursor{}, 10); err != nil {
		t.Fatal(err)
	} else if len(events) > 0 {
		last := events[len(events)-1]
		cursors.space = slabs.Cursor{After: last.UpdatedAt, Key: last.Key}
	}
	return
}

func TestMarkSlabUnrecoverable(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// add account, host and contract
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	host := store.addTestHost(t)
	store.addTestContract(t, host)

	// add two slabs and lose all of their sectors so both need repair
	slab1 := newTestSlab(host)
	slabID1 := store.pinTestSlabs(t, account, slab1)[0]
	slab2 := newTestSlab(host)
	slabID2 := store.pinTestSlabs(t, account, slab2)[0]

	// pin objects referencing the slabs, both personally and into a space
	space := store.addTestSpace(t, account).PublicKey()
	objectA := store.pinRandomSpaceObject(t, account, space, []slabs.SlabSlice{slab1.Slice(0, 100)})
	objectB := store.pinRandomSpaceObject(t, account, space, []slabs.SlabSlice{slab2.Slice(0, 100)})

	// a second account pins the same slab and the same object
	other := proto.Account{2}
	store.addTestAccount(t, types.PublicKey(other))
	otherSpace := store.addTestSpace(t, other).PublicKey()
	store.pinTestSlabs(t, other, slab1)
	store.pinRandomSpaceObject(t, other, otherSpace, objectA.Slabs)

	cursors := store.latestEventCursors(t, account, space)
	otherCursors := store.latestEventCursors(t, other, otherSpace)

	loseAllSectors := func() {
		t.Helper()
		if _, err := store.pool.Exec(t.Context(), `UPDATE sectors SET host_id = NULL`); err != nil {
			t.Fatal(err)
		}
	}
	loseAllSectors()

	assertUnhealthySlabs := func(expected ...slabs.SlabID) {
		t.Helper()
		resetNextRepairAttempt(t, store)
		got := collectUnhealthySlabs(t, store)
		byDigest := func(a, b slabs.SlabID) int { return bytes.Compare(a[:], b[:]) }
		slices.SortFunc(got, byDigest)
		slices.SortFunc(expected, byDigest)
		if !slices.Equal(got, expected) {
			t.Fatalf("expected unhealthy slabs %v, got %v", expected, got)
		}
	}

	assertUnrecoverable := func(slabID slabs.SlabID, expected string) {
		t.Helper()
		var neverRepairable bool
		var reason sql.NullString
		if err := store.pool.QueryRow(t.Context(), `
			SELECT unrecoverable_since IS NOT DISTINCT FROM 'epoch', unrecoverable_reason
			FROM slabs
			WHERE digest = $1`, sqlHash256(slabID)).Scan(&neverRepairable, &reason); err != nil {
			t.Fatal(err)
		} else if neverRepairable != (expected != "") {
			t.Fatalf("expected never repairable %v, got %v", expected != "", neverRepairable)
		} else if reason.String != expected {
			t.Fatalf("expected reason %q, got %q", expected, reason.String)
		}
	}

	assertFailedRepairs := func(slabID slabs.SlabID, expected int) {
		t.Helper()
		var failures int
		if err := store.pool.QueryRow(t.Context(), `
			SELECT consecutive_failed_repairs
			FROM slabs
			WHERE digest = $1`, sqlHash256(slabID)).Scan(&failures); err != nil {
			t.Fatal(err)
		} else if failures != expected {
			t.Fatalf("expected %d failed repairs, got %d", expected, failures)
		}
	}

	assertPageFlags := func(expected map[types.Hash256]bool) {
		t.Helper()
		assertFlags := func(listing string, events []slabs.ObjectEventWithoutSlabs, err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
			flags := make(map[types.Hash256]bool, len(events))
			for _, e := range events {
				if !e.Deleted {
					flags[e.Key] = e.Unrecoverable
				}
			}
			if !maps.Equal(flags, expected) {
				t.Fatal(listing+": unexpected", flags)
			}
		}
		events, err := store.ListObjectsWithoutSlabs(account, slabs.Cursor{}, 10)
		assertFlags("objects without slabs", events, err)
		events, err = store.ListSpaceObjectsWithoutSlabs(account, space, slabs.Cursor{}, 10)
		assertFlags("space objects without slabs", events, err)
	}

	// both slabs need repair
	assertUnhealthySlabs(slabID1, slabID2)
	assertUnrecoverable(slabID1, "")
	assertUnrecoverable(slabID2, "")

	// an unrecoverable slab is not handed out again
	if err := store.MarkSlabUnrecoverable(slabID1, "shard root mismatch"); err != nil {
		t.Fatal(err)
	}
	assertUnrecoverable(slabID1, "shard root mismatch")
	assertUnhealthySlabs(slabID2)
	store.assertObjectEvents(t, account, space, &cursors, true, objectA.ID())
	store.assertObjectEvents(t, other, otherSpace, &otherCursors, true, objectA.ID())
	assertPageFlags(map[types.Hash256]bool{objectA.ID(): true, objectB.ID(): false})

	// marking it again keeps the original reason and republishes nothing
	if err := store.MarkSlabUnrecoverable(slabID1, "some other reason"); err != nil {
		t.Fatal(err)
	}
	assertUnrecoverable(slabID1, "shard root mismatch")
	store.assertNoObjectEvent(t, account, space, &cursors)
	store.assertNoObjectEvent(t, other, otherSpace, &otherCursors)

	// an object pinned after the slab was marked is flagged too
	objectC := store.pinRandomSpaceObject(t, account, space, []slabs.SlabSlice{slab1.Slice(0, 50)})
	store.assertObjectEvents(t, account, space, &cursors, true, objectC.ID())
	assertPageFlags(map[types.Hash256]bool{objectA.ID(): true, objectB.ID(): false, objectC.ID(): true})

	// an unknown slab is not found
	if err := store.MarkSlabUnrecoverable(slabs.SlabID(frand.Entropy256()), "shard root mismatch"); !errors.Is(err, slabs.ErrSlabNotFound) {
		t.Fatalf("expected ErrSlabNotFound, got %v", err)
	}

	// a re-pin that rebinds no sector leaves it unrecoverable, whether it
	// carries lost sectors or names a host without a good contract
	lost := slab1
	lost.Sectors = slices.Clone(slab1.Sectors)
	lost.Sectors[0].HostKey = types.PublicKey{}
	badHost := slab1
	badHost.Sectors = slices.Clone(slab1.Sectors)
	for i := range badHost.Sectors {
		badHost.Sectors[i].HostKey = store.addTestHost(t)
	}
	for _, params := range []slabs.SlabPinParams{lost, badHost} {
		store.pinTestSlabs(t, account, params)
		assertUnrecoverable(slabID1, "shard root mismatch")
	}

	// a failed repair keeps the epoch mark
	if err := store.MarkSlabRepaired(slabID1, false); err != nil {
		t.Fatal(err)
	}
	assertFailedRepairs(slabID1, 1)
	store.assertNoObjectEvent(t, account, space, &cursors)

	// re-pinning the exact same slab revives it with a clean repair state
	if id := store.pinTestSlabs(t, account, slab1)[0]; id != slabID1 {
		t.Fatalf("expected re-pin to return slab %v, got %v", slabID1, id)
	}
	assertUnrecoverable(slabID1, "")
	assertFailedRepairs(slabID1, 0)

	// the second pin republishes both of the account's objects on the slab
	store.assertObjectEvents(t, account, space, &cursors, false, objectA.ID(), objectC.ID())
	store.assertObjectEvents(t, other, otherSpace, &otherCursors, false, objectA.ID())

	// the revived slab is handed out for repair again once it needs it
	loseAllSectors()
	assertUnhealthySlabs(slabID1, slabID2)

	// stats no longer count it as unrecoverable
	if stats, err := store.SectorStats(); err != nil {
		t.Fatal(err)
	} else if stats.UnrecoverableSlabs != 0 {
		t.Fatalf("expected 0 unrecoverable slabs, got %d", stats.UnrecoverableSlabs)
	}

	shared := slabs.PinnedSector{Root: frand.Entropy256(), HostKey: host}
	bound := slabs.PinnedSector{Root: frand.Entropy256(), HostKey: host}
	slab3 := newTestSlab(host, shared, bound)
	ids := store.pinTestSlabs(t, account, slab3, newTestSlab(host, shared), newTestSlab(host, bound))
	if err := store.MarkSectorsLost(host, []types.Hash256{shared.Root}); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if err := store.MarkSlabUnrecoverable(id, "shard root mismatch"); err != nil {
			t.Fatal(err)
		}
	}
	store.pinTestSlabs(t, account, slab3)
	assertUnrecoverable(ids[0], "")
	assertUnrecoverable(ids[1], "")
	assertUnrecoverable(ids[2], "shard root mismatch")

	// tombstones are not republished, the other account's live object is
	if err := store.DeleteObject(account, objectC.ID()); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteSpaceObject(account, space, objectC.ID()); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteObject(account, objectA.ID()); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteSpaceObject(account, space, objectA.ID()); err != nil {
		t.Fatal(err)
	}
	cursors = store.latestEventCursors(t, account, space)
	if err := store.MarkSlabUnrecoverable(slabID1, "shard root mismatch"); err != nil {
		t.Fatal(err)
	}
	store.assertNoObjectEvent(t, account, space, &cursors)
	store.assertObjectEvents(t, other, otherSpace, &otherCursors, true, objectA.ID())

	// a pin racing an uncommitted mark publishes the old state, the drain republishes it after the client's cursor
	markTx, err := store.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = markTx.Rollback(t.Context()) }()
	if _, err := markTx.Exec(t.Context(), `UPDATE slabs SET unrecoverable_since = 'epoch', unrecoverable_reason = $2 WHERE digest = $1`, sqlHash256(slabID2), "shard root mismatch"); err != nil {
		t.Fatal(err)
	}

	repinned := make(chan error, 1)
	go func() { repinned <- store.PinObject(account, objectB.PinRequest()) }()
	select {
	case err := <-repinned:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		_ = markTx.Rollback(t.Context())
		<-repinned
		t.Fatal("the pin waited for the uncommitted mark")
	}

	stale := store.listEvents(t, account, cursors.personal)
	if len(stale) != 1 {
		t.Fatal("unexpected", len(stale))
	} else if stale[0].Key != objectB.ID() || stale[0].Unrecoverable {
		t.Fatal("unexpected", stale[0].Key, stale[0].Unrecoverable)
	}
	consumed := slabs.Cursor{After: stale[0].UpdatedAt, Key: stale[0].Key}

	if err := markTx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	store.drainSlabEvents(t)
	if events := store.listEvents(t, account, consumed); len(events) != 1 {
		t.Fatal("unexpected", len(events))
	} else if events[0].Key != objectB.ID() || !events[0].Unrecoverable {
		t.Fatal("unexpected", events[0].Key, events[0].Unrecoverable)
	}

	// reviving the slab republishes its objects in both scopes
	cursors = store.latestEventCursors(t, account, space)
	if _, err := store.PinSlabs(account, time.Time{}, slab2); err != nil {
		t.Fatal(err)
	}
	store.assertObjectEvents(t, account, space, &cursors, false, objectB.ID())

	// revive both slabs while an object pin holds its slab and event locks
	if err := store.MarkSlabUnrecoverable(slabID2, "shard root mismatch"); err != nil {
		t.Fatal(err)
	}
	pinTx, err := store.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pinTx.Rollback(t.Context()) }()
	if _, err := pinTx.Exec(t.Context(), `SELECT digest FROM slabs WHERE digest = $1 FOR KEY SHARE`, sqlHash256(slabID1)); err != nil {
		t.Fatal(err)
	} else if _, err := pinTx.Exec(t.Context(), `SELECT object_key FROM object_events WHERE object_key = $1 FOR UPDATE`, sqlHash256(objectB.ID())); err != nil {
		t.Fatal(err)
	}
	revived := make(chan error, 1)
	go func() {
		_, err := store.PinSlabs(account, time.Time{}, slab2, slab1)
		revived <- err
	}()
	select {
	case err := <-revived:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		_ = pinTx.Rollback(t.Context())
		<-revived
		t.Fatal("the revive waited for the object pin")
	}
}

// TestRepublishPendingSlabEvents asserts the drain does not hold up ordinary
// publishing and republishes a flip once it commits.
func TestRepublishPendingSlabEvents(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// pin the same object on two slabs in both scopes
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	host := store.addTestHost(t)
	store.addTestContract(t, host)
	marked := newTestSlab(host)
	other := newTestSlab(host)
	markedIDs := store.pinTestSlabs(t, account, marked, other)
	space := store.addTestSpace(t, account).PublicKey()
	objectA := store.pinRandomSpaceObject(t, account, space, []slabs.SlabSlice{marked.Slice(0, 100), other.Slice(0, 100)})

	events := store.listEvents(t, account, slabs.Cursor{})
	if len(events) != 1 {
		t.Fatal("unexpected", len(events))
	}
	cursor := slabs.Cursor{After: events[0].UpdatedAt, Key: events[0].Key}

	assertPending := func(expected int) {
		t.Helper()
		var pending int
		if err := store.pool.QueryRow(t.Context(), `SELECT count(*) FROM slab_republish_queue`).Scan(&pending); err != nil {
			t.Fatal(err)
		} else if pending != expected {
			t.Fatal("unexpected", pending)
		}
	}

	for _, id := range markedIDs {
		if err := store.MarkSlabUnrecoverable(id, "shard root mismatch"); err != nil {
			t.Fatal(err)
		}
	}
	assertPending(len(markedIDs))

	// hold the object's event row, the drain has to wait for it
	lockTx, err := store.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lockTx.Rollback(t.Context()) }()
	if _, err := lockTx.Exec(t.Context(), `SELECT object_key FROM object_events WHERE object_key = $1 FOR UPDATE`, sqlHash256(objectA.ID())); err != nil {
		t.Fatal(err)
	}

	drained := make(chan error, 1)
	go func() {
		drained <- store.RepublishPendingSlabEvents()
		close(drained)
	}()
	t.Cleanup(func() { <-drained })

	if !store.waitBlockedBy(t, lockTx) {
		t.Fatal("the drain did not wait for the event row")
	}

	// the waiting drain has not locked the space event yet
	if _, err := lockTx.Exec(t.Context(), `SELECT object_key FROM space_object_events WHERE object_key = $1 FOR UPDATE NOWAIT`, sqlHash256(objectA.ID())); err != nil {
		t.Fatal(err)
	}

	// an object on another slab is published while the drain waits
	healthy := newTestSlab(host)
	store.pinTestSlabs(t, account, healthy)
	objectB := store.pinRandomObject(t, account, []slabs.SlabSlice{healthy.Slice(0, 100)})
	events = store.listEvents(t, account, cursor)
	if len(events) != 1 {
		t.Fatal("unexpected", len(events))
	} else if events[0].Key != objectB.ID() || events[0].Unrecoverable {
		t.Fatal("unexpected", events[0].Key, events[0].Unrecoverable)
	}
	cursor = slabs.Cursor{After: events[0].UpdatedAt, Key: events[0].Key}

	if err := lockTx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	} else if err := <-drained; err != nil {
		t.Fatal(err)
	}
	assertPending(0)

	events = store.listEvents(t, account, cursor)
	if len(events) != 1 {
		t.Fatal("unexpected", len(events))
	} else if events[0].Key != objectA.ID() || !events[0].Unrecoverable {
		t.Fatal("unexpected", events[0].Key, events[0].Unrecoverable)
	}
	cursor = slabs.Cursor{After: events[0].UpdatedAt, Key: events[0].Key}

	// a slab queued by a migration and then revived in a transaction that has
	// not committed republishes the old state, the revive follows once it commits
	if err := store.RecordSlabMigrated(markedIDs[0]); err != nil {
		t.Fatal(err)
	}
	flipTx, err := store.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = flipTx.Rollback(t.Context()) }()
	if _, err := flipTx.Exec(t.Context(), `UPDATE slabs SET unrecoverable_since = NULL, unrecoverable_reason = NULL WHERE digest = ANY($1)`, []sqlHash256{sqlHash256(markedIDs[0]), sqlHash256(markedIDs[1])}); err != nil {
		t.Fatal(err)
	}
	store.drainSlabEvents(t)
	assertPending(0)
	events = store.listEvents(t, account, cursor)
	if len(events) != 1 || events[0].Key != objectA.ID() || !events[0].Unrecoverable {
		t.Fatal("unexpected", events)
	}
	cursor = slabs.Cursor{After: events[0].UpdatedAt, Key: events[0].Key}

	if err := flipTx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertPending(2)
	store.drainSlabEvents(t)
	assertPending(0)
	if events := store.listEvents(t, account, cursor); len(events) != 1 || events[0].Key != objectA.ID() || events[0].Unrecoverable {
		t.Fatal("unexpected", events)
	}
}

// TestPinObjectDuringMark asserts a pin waiting to write its event row still
// delivers a mark that commits and drains while it waits.
func TestPinObjectDuringMark(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// add account, host, contract and a slab two objects reference
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	host := store.addTestHost(t)
	store.addTestContract(t, host)
	slab := newTestSlab(host)
	slabID := store.pinTestSlabs(t, account, slab)[0]
	target := store.pinRandomObject(t, account, []slabs.SlabSlice{slab.Slice(0, 100)})
	keeper := store.pinRandomObject(t, account, []slabs.SlabSlice{slab.Slice(100, 100)})

	// the keeper keeps the slab pinned while the target is deleted
	if err := store.DeleteObject(account, target.ID()); err != nil {
		t.Fatal(err)
	}
	events := store.listEvents(t, account, slabs.Cursor{})
	if len(events) != 2 {
		t.Fatal("unexpected", len(events))
	}
	last := events[len(events)-1]
	cursor := slabs.Cursor{After: last.UpdatedAt, Key: last.Key}

	// hold the tombstone, the pin has to wait for it
	lockTx, err := store.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lockTx.Rollback(t.Context()) }()
	if _, err := lockTx.Exec(t.Context(), `SELECT object_key FROM object_events WHERE object_key = $1 FOR UPDATE`, sqlHash256(target.ID())); err != nil {
		t.Fatal(err)
	}

	pinned := make(chan error, 1)
	go func() {
		pinned <- store.PinObject(account, target.PinRequest())
		close(pinned)
	}()
	t.Cleanup(func() { <-pinned })

	if !store.waitBlockedBy(t, lockTx) {
		t.Fatal("the pin did not wait for the event row")
	}

	// the pin's slab references are invisible to the drain, only its own event
	// can carry the mark
	if err := store.MarkSlabUnrecoverable(slabID, "shard root mismatch"); err != nil {
		t.Fatal(err)
	}
	store.drainSlabEvents(t)

	if err := lockTx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	} else if err := <-pinned; err != nil {
		t.Fatal(err)
	}

	events = store.listEvents(t, account, cursor)
	if len(events) != 2 {
		t.Fatal("unexpected", len(events))
	}
	for _, e := range events {
		if e.Key != target.ID() && e.Key != keeper.ID() {
			t.Fatal("unexpected", e.Key)
		} else if e.Deleted || e.Object == nil || !e.Unrecoverable {
			t.Fatal("unexpected", e.Key, e.Deleted, e.Object == nil, e.Unrecoverable)
		}
	}
}

// TestRepinningDuringRepublish asserts repinning a slab does not wait for a drain
// that claimed the slab and is stuck on an event row.
func TestRepinningDuringRepublish(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// pin an object on a slab and publish its event
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	host := store.addTestHost(t)
	store.addTestContract(t, host)
	slab := newTestSlab(host)
	slabID := store.pinTestSlabs(t, account, slab)[0]
	obj := store.pinRandomObject(t, account, []slabs.SlabSlice{slab.Slice(0, 100)})
	store.publishEvents(t)

	// marking the slab queues it for the drain
	if err := store.MarkSlabUnrecoverable(slabID, "shard root mismatch"); err != nil {
		t.Fatal(err)
	}

	// hold the object's event row, like an in-flight pin or delete would
	lockTx, err := store.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lockTx.Rollback(t.Context()) }()
	if _, err := lockTx.Exec(t.Context(), `SELECT object_key FROM object_events WHERE object_key = $1 FOR UPDATE`, sqlHash256(obj.ID())); err != nil {
		t.Fatal(err)
	}

	// the drain claims the slab's queue row and waits for the event row
	drained := make(chan error, 1)
	go func() { drained <- store.RepublishPendingSlabEvents() }()
	t.Cleanup(func() { <-drained })
	if !store.waitBlockedBy(t, lockTx) {
		t.Fatal("the drain did not wait for the event row")
	}

	// repinning the slab queues it again while the drain still holds its row
	repinned := make(chan error, 1)
	go func() {
		_, err := store.PinSlabs(account, time.Time{}, slab)
		repinned <- err
	}()
	select {
	case err := <-repinned:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		_ = lockTx.Rollback(t.Context())
		<-repinned
		t.Fatal("repinning waited for the drain")
	}
}

// backdateRecoveryWindow starts the slab's recovery window age ago.
func (s *Store) backdateRecoveryWindow(t testing.TB, slabID slabs.SlabID, age time.Duration) {
	t.Helper()
	if _, err := s.pool.Exec(t.Context(), `UPDATE slabs SET unrecoverable_since = $2 WHERE digest = $1`, sqlHash256(slabID), time.Now().Add(-age)); err != nil {
		t.Fatal(err)
	}
}

// TestRecordFailedSlabRecovery tests the slab's recovery window.
func TestRecordFailedSlabRecovery(t *testing.T) {
	const reason = "shard recovery failed"
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account, host, contract and slab
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)
	params := newTestSlab(hk)
	slabID := store.pinTestSlabs(t, account, params)[0]

	// pin an object referencing the slab, both personally and into a space
	space := store.addTestSpace(t, account).PublicKey()
	object := store.pinRandomSpaceObject(t, account, space, []slabs.SlabSlice{params.Slice(0, 100)})
	cursors := store.latestEventCursors(t, account, space)

	assertUnhealthySlabs := func(expected ...slabs.SlabID) {
		t.Helper()
		resetNextRepairAttempt(t, store)
		if got := collectUnhealthySlabs(t, store); !slices.Equal(got, expected) {
			t.Fatalf("expected unhealthy slabs %v, got %v", expected, got)
		}
	}
	recordFailure := func(expected bool) {
		t.Helper()
		if unrecoverable, err := store.RecordFailedSlabRecovery(slabID, reason); err != nil {
			t.Fatal(err)
		} else if unrecoverable != expected {
			t.Fatalf("expected failure to mark slab unrecoverable %v, got %v", expected, unrecoverable)
		}
	}
	// recoveryState returns the start of the slab's recovery window and the
	// reason it was marked unrecoverable
	recoveryState := func() (since sql.NullTime, reason sql.NullString) {
		t.Helper()
		if err := store.pool.QueryRow(t.Context(), `SELECT unrecoverable_since, unrecoverable_reason FROM slabs WHERE digest = $1`, sqlHash256(slabID)).Scan(&since, &reason); err != nil {
			t.Fatal(err)
		}
		return
	}
	loseAllSectors := func() {
		t.Helper()
		if _, err := store.pool.Exec(t.Context(), `UPDATE sectors SET host_id = NULL`); err != nil {
			t.Fatal(err)
		}
	}
	restoreAllSectors := func() {
		t.Helper()
		if _, err := store.pool.Exec(t.Context(), `UPDATE sectors SET host_id = (SELECT id FROM hosts)`); err != nil {
			t.Fatal(err)
		}
	}

	// a failed recovery while the slab's sectors are still stored on a host,
	// e.g. because the host was unreachable, doesn't start the recovery window
	recordFailure(false)
	if since, _ := recoveryState(); since.Valid {
		t.Fatalf("expected no recovery window, got %v", since.Time)
	}

	// a failed recovery once its sectors are lost starts the recovery window
	// without marking the slab unrecoverable
	loseAllSectors()
	recordFailure(false)
	if since, reason := recoveryState(); !since.Valid || time.Since(since.Time) > time.Minute {
		t.Fatalf("expected recovery window to start now, got %v", since)
	} else if reason.Valid {
		t.Fatalf("expected no reason, got %q", reason.String)
	}
	assertUnhealthySlabs(slabID)
	store.assertNoObjectEvent(t, account, space, &cursors)

	// failures within the recovery window continue it
	store.backdateRecoveryWindow(t, slabID, slabs.RecoveryWindow-time.Hour)
	recordFailure(false)
	if since, reason := recoveryState(); time.Since(since.Time) < slabs.RecoveryWindow-time.Hour {
		t.Fatalf("expected recovery window to continue, got %v", since)
	} else if reason.Valid {
		t.Fatalf("expected no reason, got %q", reason.String)
	}
	assertUnhealthySlabs(slabID)
	store.assertNoObjectEvent(t, account, space, &cursors)

	// a failed recovery once its sectors are stored on a host again resets the
	// recovery window
	restoreAllSectors()
	recordFailure(false)
	if since, _ := recoveryState(); since.Valid {
		t.Fatalf("expected recovery window to be reset, got %v", since.Time)
	}
	loseAllSectors()
	recordFailure(false)
	if since, _ := recoveryState(); time.Since(since.Time) > time.Minute {
		t.Fatalf("expected recovery window to start now, got %v", since)
	}

	// the first failure after the recovery window has passed marks the slab
	// unrecoverable
	store.backdateRecoveryWindow(t, slabID, slabs.RecoveryWindow)
	assertUnhealthySlabs(slabID)
	recordFailure(true)
	if since, got := recoveryState(); time.Since(since.Time) < slabs.RecoveryWindow {
		t.Fatalf("expected recovery window to be kept, got %v", since)
	} else if got.String != reason {
		t.Fatalf("expected reason %q, got %q", reason, got.String)
	}
	assertUnhealthySlabs()
	store.assertObjectEvents(t, account, space, &cursors, true, object.ID())

	// later failures don't report the slab as newly unrecoverable, and it
	// stays unrecoverable even once its sectors are stored on a host again
	recordFailure(false)
	restoreAllSectors()
	recordFailure(false)
	if since, got := recoveryState(); !since.Valid || got.String != reason {
		t.Fatalf("expected reason %q, got %q", reason, got.String)
	}
	store.assertNoObjectEvent(t, account, space, &cursors)
	loseAllSectors()
	assertUnhealthySlabs()

	// a successful repair clears a window mark
	if err := store.MarkSlabRepaired(slabID, true); err != nil {
		t.Fatal(err)
	} else if since, got := recoveryState(); since.Valid || got.Valid {
		t.Fatal("unexpected", since, got)
	}
	store.assertObjectEvents(t, account, space, &cursors, false, object.ID())
	assertUnhealthySlabs(slabID)

	// a failed recovery keeps the reason of a slab that can never be fully
	// repaired
	if err := store.MarkSlabUnrecoverable(slabID, "shard root mismatch"); err != nil {
		t.Fatal(err)
	}
	store.assertObjectEvents(t, account, space, &cursors, true, object.ID())
	recordFailure(false)
	if _, got := recoveryState(); got.String != "shard root mismatch" {
		t.Fatalf("expected reason %q, got %q", "shard root mismatch", got.String)
	}
	store.assertNoObjectEvent(t, account, space, &cursors)
	assertUnhealthySlabs()

	// a successful repair keeps an epoch mark
	if err := store.MarkSlabRepaired(slabID, true); err != nil {
		t.Fatal(err)
	} else if _, got := recoveryState(); got.String != "shard root mismatch" {
		t.Fatalf("expected reason %q, got %q", "shard root mismatch", got.String)
	}
	store.assertNoObjectEvent(t, account, space, &cursors)

	// an unknown slab is not found
	if _, err := store.RecordFailedSlabRecovery(slabs.SlabID(frand.Entropy256()), reason); !errors.Is(err, slabs.ErrSlabNotFound) {
		t.Fatalf("expected ErrSlabNotFound, got %v", err)
	}
}

func TestPinnedSlab(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))
	account := proto.Account{1}

	// add account
	store.addTestAccount(t, types.PublicKey(account))

	// add hosts
	hosts := make([]types.PublicKey, 30)
	for i := range hosts {
		hosts[i] = store.addTestHost(t)
		store.addTestContract(t, hosts[i])
	}

	pinned := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     10,
		Sectors:       make([]slabs.PinnedSector, 0, len(hosts)),
	}
	for _, host := range hosts {
		pinned.Sectors = append(pinned.Sectors, slabs.PinnedSector{
			Root:    frand.Entropy256(),
			HostKey: host,
		})
	}
	expected := slabs.PinnedSlab{
		ID:            pinned.Digest(),
		EncryptionKey: pinned.EncryptionKey,
		MinShards:     pinned.MinShards,
		Sectors:       make([]slabs.PinnedSector, len(pinned.Sectors)),
	}
	for i, sector := range pinned.Sectors {
		expected.Sectors[i] = slabs.PinnedSector(sector)
	}

	slabIDs, err := store.PinSlabs(account, time.Time{}, pinned)
	if err != nil {
		t.Fatal(err)
	}
	slabID := slabIDs[0]

	slab, err := store.PinnedSlab(account, slabID)
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(slab, expected) {
		t.Fatalf("expected slab %v, got %v", expected, slab)
	}

	// mark some of the sectors as lost
	for i := range slab.Sectors[:10] {
		if err := store.MarkSectorsLost(slab.Sectors[i].HostKey, []types.Hash256{slab.Sectors[i].Root}); err != nil {
			t.Fatal(err)
		}
	}

	// assert the lost sectors are returned with a zero host key
	slab, err = store.PinnedSlab(account, slabID)
	if err != nil {
		t.Fatal(err)
	}
	for i := range expected.Sectors[:10] {
		expected.Sectors[i].HostKey = types.PublicKey{}
	}
	if !reflect.DeepEqual(slab, expected) {
		t.Fatalf("expected slab %v, got %v", expected, slab)
	}

	// so another account can pin it as is
	acc2 := proto.Account{2}
	store.addTestAccount(t, types.PublicKey(acc2))
	rePin := slabs.SlabPinParams{Version: slab.Version, EncryptionKey: slab.EncryptionKey, MinShards: slab.MinShards, Sectors: slab.Sectors}
	if ids, err := store.PinSlabs(acc2, time.Time{}, rePin); err != nil {
		t.Fatal(err)
	} else if ids[0] != slabID {
		t.Fatalf("expected slab %v, got %v", slabID, ids[0])
	}

	// mark the remaining sectors as lost
	for _, sector := range slab.Sectors[10:] {
		if err := store.MarkSectorsLost(sector.HostKey, []types.Hash256{sector.Root}); err != nil {
			t.Fatal(err)
		}
	}

	// a slab with every sector lost is still returned
	for i := range expected.Sectors {
		expected.Sectors[i].HostKey = types.PublicKey{}
	}
	if slab, err := store.PinnedSlab(account, slabID); err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(slab, expected) {
		t.Fatalf("expected slab %v, got %v", expected, slab)
	}
}

func TestPinnedSlabUnpinned(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	acc1, acc2 := proto.Account{1}, proto.Account{2}
	store.addTestAccount(t, types.PublicKey(acc1))
	store.addTestAccount(t, types.PublicKey(acc2))

	host := store.addTestHost(t)
	store.addTestContract(t, host)

	// both accounts pin the same slab
	params := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: frand.Entropy256(), HostKey: host}},
	}
	slabID := store.pinTestSlabs(t, acc1, params)[0]
	store.pinTestSlabs(t, acc2, params)

	// both accounts can fetch it
	if _, err := store.PinnedSlab(acc1, slabID); err != nil {
		t.Fatal(err)
	} else if _, err := store.PinnedSlab(acc2, slabID); err != nil {
		t.Fatal(err)
	}

	// acc1 unpins the slab; the row is only queued for deletion, not removed yet
	if err := store.UnpinSlab(acc1, slabID); err != nil {
		t.Fatal(err)
	}

	// acc1 no longer pins the slab, so it must not be returned
	if _, err := store.PinnedSlab(acc1, slabID); !errors.Is(err, slabs.ErrSlabNotFound) {
		t.Fatalf("expected ErrSlabNotFound for unpinned slab, got %v", err)
	}
	// acc2 still pins it, so it remains fetchable
	if _, err := store.PinnedSlab(acc2, slabID); err != nil {
		t.Fatalf("expected acc2 to still fetch the slab, got %v", err)
	}

	// a slab the account never pinned is also not found
	if _, err := store.PinnedSlab(proto.Account{3}, slabID); !errors.Is(err, slabs.ErrSlabNotFound) {
		t.Fatalf("expected ErrSlabNotFound for unknown account, got %v", err)
	}
}

func TestSlabPruning(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	// create 2 accounts
	acc1, acc2 := proto.Account{1}, proto.Account{2}
	for _, acc := range []proto.Account{acc1, acc2} {
		store.addTestAccount(t, types.PublicKey(acc))
	}

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// pin slab for both accounts
	slab1 := slabs.SlabPinParams{
		MinShards: 1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	for _, acc := range []proto.Account{acc1, acc2} {
		if _, err := store.PinSlabs(acc, time.Time{}, slab1); err != nil {
			t.Fatal(err)
		}
	}

	// pin second slab for first account
	slab2 := slabs.SlabPinParams{
		MinShards: 1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	if _, err := store.PinSlabs(acc1, time.Time{}, slab2); err != nil {
		t.Fatal(err)
	}

	// add objects for both accounts
	slab1ID := slab1.Digest()
	obj1 := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		Slabs: []slabs.SlabSlice{
			slab1.Slice(10, 100),
			slab1.Slice(110, 200),
		},
		DataSignature:     types.Signature(frand.Bytes(64)),
		MetadataSignature: types.Signature(frand.Bytes(64)),
	}
	obj1Key := obj1.ID()
	for _, acc := range []proto.Account{acc1, acc2} {
		// note: unique key and signature are required per object. It does not change the object ID
		obj1.EncryptedDataKey = frand.Bytes(72)
		obj1.DataSignature = types.Signature(frand.Bytes(64))
		obj1.EncryptedMetadataKey = frand.Bytes(72)
		obj1.MetadataSignature = types.Signature(frand.Bytes(64))
		if err := store.PinObject(acc, obj1.PinRequest()); err != nil {
			t.Fatal(err)
		}
	}

	// pin this object to first account only
	slab2ID := slab2.Digest()
	obj2 := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		Slabs: []slabs.SlabSlice{
			slab2.Slice(10, 100),
			slab2.Slice(110, 200),
		},
	}

	if err := store.PinObject(acc1, obj2.PinRequest()); err != nil {
		t.Fatal(err)
	}

	// pin a third slab for the first account that is never attached to an
	// object
	slab3 := slabs.SlabPinParams{
		MinShards: 1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	if _, err := store.PinSlabs(acc1, time.Time{}, slab3); err != nil {
		t.Fatal(err)
	}
	slab3ID := slab3.Digest()

	assertSlabs := func(acc proto.Account, expected ...slabs.SlabID) {
		t.Helper()

		got, err := store.SlabIDs(acc, 0, math.MaxInt64)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(expected, got) {
			t.Fatal("mismatched slab IDs")
		}
	}

	assertSlabs(acc1, slab3ID, slab2ID, slab1ID)
	assertSlabs(acc2, slab1ID)

	// delete object for acc1; slab1 is no longer referenced by any of acc1's
	// objects and is unpinned right away
	if err := store.DeleteObject(acc1, obj1Key); err != nil {
		t.Fatal(err)
	}

	assertSlabs(acc1, slab3ID, slab2ID)
	assertSlabs(acc2, slab1ID)

	// prune slabs for acc1; this removes slab3 which was pinned but never
	// attached to an object
	if err := store.PruneSlabs(acc1, time.Now()); err != nil {
		t.Fatal(err)
	}

	assertSlabs(acc1, slab2ID)
	assertSlabs(acc2, slab1ID)

	// delete object for acc2; slab1 is unpinned right away
	if err := store.DeleteObject(acc2, obj1Key); err != nil {
		t.Fatal(err)
	}

	assertSlabs(acc1, slab2ID)
	assertSlabs(acc2)

	// prune slabs for acc2 is a no-op
	if err := store.PruneSlabs(acc2, time.Now()); err != nil {
		t.Fatal(err)
	}

	assertSlabs(acc1, slab2ID)
	assertSlabs(acc2)
}

// pinTestSlabs pins params for account, failing the test on error.
func (s *Store) pinTestSlabs(t testing.TB, account proto.Account, params ...slabs.SlabPinParams) []slabs.SlabID {
	t.Helper()
	ids, err := s.PinSlabs(account, time.Time{}, params...)
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

// newTestSlab builds a slab on host hk with the given sectors, padded to two
// sectors with fresh unique roots.
func newTestSlab(hk types.PublicKey, sectors ...slabs.PinnedSector) slabs.SlabPinParams {
	for len(sectors) < 2 {
		sectors = append(sectors, slabs.PinnedSector{Root: frand.Entropy256(), HostKey: hk})
	}
	return slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors:       sectors,
	}
}

// newTestPinParams builds n slabs, each with two unique sectors, on host hk.
func newTestPinParams(n int, hk types.PublicKey) []slabs.SlabPinParams {
	params := make([]slabs.SlabPinParams, n)
	for i := range params {
		params[i] = newTestSlab(hk)
	}
	return params
}

// TestSlabPruningConcurrent runs two pruners in parallel that together remove
// the last reference to every slab and sector; nothing must be left behind.
func TestSlabPruningConcurrent(t *testing.T) {
	const (
		rounds = 5
		nSlabs = 50
	)
	cutoff := time.Now().Add(time.Hour) // all slabs eligible for pruning

	store := initPostgres(t, zap.NewNop())
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	acc1, acc2 := proto.Account{1}, proto.Account{2}
	store.addTestAccount(t, types.PublicKey(acc1))
	store.addTestAccount(t, types.PublicKey(acc2))

	// assertSlabsPruned asserts no slabs or sectors remain, the deletion queue is
	// empty and the stat counters have returned to zero.
	assertSlabsPruned := func(t testing.TB) {
		t.Helper()

		var slabCount, sectorCount, queued int64
		err := store.pool.QueryRow(t.Context(), `SELECT
			(SELECT COUNT(*) FROM slabs),
			(SELECT COUNT(*) FROM sectors),
			(SELECT COUNT(*) FROM slab_deletion_queue)`).Scan(&slabCount, &sectorCount, &queued)
		if err != nil {
			t.Fatal(err)
		}
		if slabCount != 0 || sectorCount != 0 || queued != 0 {
			t.Fatalf("after pruning: %d slabs, %d sectors, %d queued for deletion", slabCount, sectorCount, queued)
		}

		stats, err := store.SectorStats()
		if err != nil {
			t.Fatal(err)
		}
		if stats.Slabs != 0 || stats.Pinned != 0 || stats.Unpinned != 0 || stats.Unpinnable != 0 {
			t.Fatalf("stats not zeroed after pruning: slabs=%d pinned=%d unpinned=%d unpinnable=%d", stats.Slabs, stats.Pinned, stats.Unpinned, stats.Unpinnable)
		}
	}

	pruneSlabs := func(account proto.Account) func() error {
		return func() error { return store.PruneSlabs(account, cutoff) }
	}

	// each case pins a round's worth of slabs and returns the prune funcs to run
	// concurrently
	tests := []struct {
		name    string
		prepare func(t testing.TB) []func() error
	}{
		{
			// both accounts pin the same slabs, so the last reference to each slab
			// is removed concurrently
			name: "shared slabs",
			prepare: func(t testing.TB) []func() error {
				params := newTestPinParams(nSlabs, hk)
				store.pinTestSlabs(t, acc1, params...)
				store.pinTestSlabs(t, acc2, params...)
				return []func() error{pruneSlabs(acc1), pruneSlabs(acc2)}
			},
		},
		{
			// each account pins its own slabs that share a sector, so the last slab
			// referencing each sector is removed concurrently
			name: "shared sectors",
			prepare: func(t testing.TB) []func() error {
				p1 := make([]slabs.SlabPinParams, nSlabs)
				p2 := make([]slabs.SlabPinParams, nSlabs)
				for i := range p1 {
					shared := slabs.PinnedSector{Root: frand.Entropy256(), HostKey: hk}
					p1[i] = newTestSlab(hk, shared)
					p2[i] = newTestSlab(hk, shared)
				}
				store.pinTestSlabs(t, acc1, p1...)
				store.pinTestSlabs(t, acc2, p2...)
				return []func() error{pruneSlabs(acc1), pruneSlabs(acc2)}
			},
		},
		{
			// a soft-deleted account is pruned (same staging path) while acc2 prunes
			name: "account pruning",
			prepare: func(t testing.TB) []func() error {
				del := proto.Account(types.GeneratePrivateKey().PublicKey())
				store.addTestAccount(t, types.PublicKey(del))
				params := newTestPinParams(nSlabs, hk)
				store.pinTestSlabs(t, del, params...)
				store.pinTestSlabs(t, acc2, params...)
				if err := store.DeleteAccount(del); err != nil {
					t.Fatal(err)
				}
				return []func() error{
					func() error {
						for {
							if err := store.PruneAccounts(2 * nSlabs); errors.Is(err, accounts.ErrNotFound) {
								return nil
							} else if err != nil {
								return err
							}
						}
					},
					pruneSlabs(acc2),
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for range rounds {
				store.runConcurrentPrune(t, 2*nSlabs, tt.prepare(t)...)
				assertSlabsPruned(t)
			}
		})
	}
}

// TestSlabRepinDuringPrune re-pins slabs while acc1 is being pruned. acc2 ends
// up pinning every slab, so the locks in deleteOrphanedSlabs must keep all slabs
// and sectors alive.
func TestSlabRepinDuringPrune(t *testing.T) {
	const (
		rounds         = 30
		numSlabs       = 100
		sectorsPerSlab = 2
		repinBatch     = 5 // small batches widen the interleaving window
	)
	cutoff := time.Now().Add(time.Hour) // all slabs eligible for pruning

	store := initPostgres(t, zap.NewNop())
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	acc1, acc2 := proto.Account{1}, proto.Account{2}
	store.addTestAccount(t, types.PublicKey(acc1))
	store.addTestAccount(t, types.PublicKey(acc2))

	// assertSlabsIntact asserts exactly wantSlabs slabs remain, each with
	// sectorsPerSlab sectors and no orphaned sectors.
	assertSlabsIntact := func(t testing.TB, wantSlabs, sectorsPerSlab int) {
		t.Helper()

		var slabCount, shortSlabs, orphanedSectors int64
		err := store.pool.QueryRow(t.Context(), `SELECT
			(SELECT COUNT(*) FROM slabs),
			(SELECT COUNT(*) FROM slabs s WHERE (SELECT COUNT(*) FROM slab_sectors ss WHERE ss.slab_id = s.id) <> $1),
			(SELECT COUNT(*) FROM sectors se WHERE NOT EXISTS (SELECT 1 FROM slab_sectors ss WHERE ss.sector_id = se.id))`,
			sectorsPerSlab).Scan(&slabCount, &shortSlabs, &orphanedSectors)
		if err != nil {
			t.Fatal(err)
		}
		if slabCount != int64(wantSlabs) || shortSlabs != 0 || orphanedSectors != 0 {
			t.Fatalf("want %d intact slabs with %d sectors each; got slabs=%d slabsMissingSectors=%d orphanedSectors=%d",
				wantSlabs, sectorsPerSlab, slabCount, shortSlabs, orphanedSectors)
		}
	}

	// each case returns acc1's slabs and the slabs acc2 re-pins concurrently
	tests := []struct {
		name   string
		params func() (p1, p2 []slabs.SlabPinParams)
	}{
		{
			// acc2 re-pins the exact same slabs; the slabs lock serializes the
			// prune against the re-pin
			name: "same digest",
			params: func() (p1, p2 []slabs.SlabPinParams) {
				p1 = newTestPinParams(numSlabs, hk)
				return p1, p1
			},
		},
		{
			// acc2 pins different-digest slabs that reuse acc1's sector roots; only
			// the sectors lock keeps the shared sectors alive
			name: "shared sector",
			params: func() (p1, p2 []slabs.SlabPinParams) {
				p1 = make([]slabs.SlabPinParams, numSlabs)
				p2 = make([]slabs.SlabPinParams, numSlabs)
				for i := range p1 {
					shared := slabs.PinnedSector{Root: frand.Entropy256(), HostKey: hk}
					p1[i] = newTestSlab(hk, shared)
					p2[i] = newTestSlab(hk, shared)
				}
				return p1, p2
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for range rounds {
				p1, p2 := tt.params()
				store.pinTestSlabs(t, acc1, p1...)

				store.runConcurrentPrune(t, 2*numSlabs,
					func() error { return store.PruneSlabs(acc1, cutoff) },
					func() error {
						// re-pin in small batches so the prune loop interleaves
						// with the inserts
						for i := 0; i < len(p2); i += repinBatch {
							if _, err := store.PinSlabs(acc2, time.Time{}, p2[i:min(i+repinBatch, len(p2))]...); err != nil {
								return err
							}
						}
						return nil
					},
				)

				assertSlabsIntact(t, numSlabs, sectorsPerSlab)

				// clean up for the next round
				if err := store.PruneSlabs(acc2, cutoff); err != nil {
					t.Fatal(err)
				}
				store.pruneAllDeletedSlabs(t)
			}
		})
	}
}

func BenchmarkPruneSlabs(b *testing.B) {
	benchmarkPruneSlabs(b, 1000, 500)
}

func BenchmarkPruneSlabsLargeAccount(b *testing.B) {
	benchmarkPruneSlabs(b, 1, 10_000)
}

func benchmarkPruneSlabs(b *testing.B, numAccounts, objectsPerAccount int) {
	const slabsPerObject = 3

	store := initPostgres(b, zap.NewNop())

	connectKey, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
		Key:         "benchmark-prune-slabs-key",
		Description: "benchmark connect key",
		Quota:       "default",
	})
	if err != nil {
		b.Fatal(err)
	}

	var connectKeyID int64
	if err := store.pool.QueryRow(b.Context(), `SELECT id FROM app_connect_keys WHERE app_key = $1`, connectKey.Key).Scan(&connectKeyID); err != nil {
		b.Fatal(err)
	}

	batch := &pgx.Batch{}
	var accs []proto.Account
	orphaned := make([][]int64, numAccounts)
	var slabID, objectID int64
	pinnedPerAccount := int64(objectsPerAccount*slabsPerObject) * int64(proto.SectorSize)
	for i := range numAccounts {
		pk := types.GeneratePrivateKey().PublicKey()
		accs = append(accs, proto.Account(pk))

		batch.Queue(`INSERT INTO accounts(public_key, connect_key_id, max_pinned_data, pinned_data) VALUES ($1, $2, 1000000, $3);`, sqlPublicKey(pk), connectKeyID, pinnedPerAccount)
		for j := range objectsPerAccount {
			accountID := i + 1

			var encryptionKey [32]byte
			frand.Read(encryptionKey[:])

			objectKey := sqlHash256(frand.Entropy256())
			if j%2 == 0 {
				objectID++
				batch.Queue(`INSERT INTO objects(object_key, account_id, encrypted_data_key, encrypted_meta_key, data_signature, meta_signature, size) VALUES ($1, $2, $3, $4, $5, $6, 0)`, objectKey, accountID, frand.Bytes(72), frand.Bytes(72), frand.Bytes(64), frand.Bytes(64))
			}
			for k := range slabsPerObject {
				slabID++
				slabDigest := sqlHash256(frand.Entropy256())

				batch.Queue(`INSERT INTO slabs(digest, encryption_key, min_shards) VALUES ($1, $2, 1);`, slabDigest, sqlHash256(encryptionKey))
				batch.Queue(`INSERT INTO account_slabs(account_id, slab_id) VALUES ($1, $2)`, accountID, slabID)
				if j%2 == 0 {
					batch.Queue(`INSERT INTO object_slabs(object_id, slab_digest, slab_index, slab_offset, slab_length) VALUES ($1, $2, $3, 0, 0)`, objectID, slabDigest, k)
				} else {
					orphaned[i] = append(orphaned[i], slabID)
				}
			}
		}
	}
	batch.Queue(`UPDATE app_connect_keys ack SET pinned_data = (
		SELECT COALESCE(SUM(a.pinned_data), 0)
		FROM accounts a
		WHERE a.connect_key_id = ack.id
	)`)
	batch.Queue(`UPDATE stats SET stat_value = $1 WHERE stat_name = $2`, slabID, statSlabs)
	if err := store.pool.SendBatch(b.Context(), batch).Close(); err != nil {
		b.Fatal(err)
	}

	for b.Loop() {
		b.ReportMetric(float64(len(orphaned[0])), "slabs/op")
		accountIndex := frand.Intn(len(accs))

		b.StopTimer()
		res, err := store.pool.Exec(b.Context(), `INSERT INTO account_slabs(account_id, slab_id)
SELECT $1, slab_id FROM unnest($2::bigint[]) AS orphaned(slab_id)
ON CONFLICT DO NOTHING`, accountIndex+1, orphaned[accountIndex])
		if err != nil {
			b.Fatal(err)
		}
		if restored := res.RowsAffected(); restored > 0 {
			delta := restored * int64(proto.SectorSize)
			if _, err := store.pool.Exec(b.Context(), `UPDATE accounts SET pinned_data = pinned_data + $1 WHERE id = $2`, delta, accountIndex+1); err != nil {
				b.Fatal(err)
			} else if _, err := store.pool.Exec(b.Context(), `UPDATE app_connect_keys SET pinned_data = pinned_data + $1 WHERE id = $2`, delta, connectKeyID); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()

		if err := store.PruneSlabs(accs[accountIndex], time.Now()); err != nil {
			b.Fatal(err)
		}
	}
}

// pruneAllDeletedSlabs runs PruneDeletedSlabs until none remain, so tests can
// force the queued slabs and their orphaned sectors to actually be removed.
func (s *Store) pruneAllDeletedSlabs(t testing.TB) {
	t.Helper()
	for {
		n, err := s.PruneDeletedSlabs(100)
		if err != nil {
			t.Fatal(err)
		} else if n == 0 {
			break
		}
	}
}

// runConcurrentPrune runs fns concurrently while a background goroutine prunes
// the deletion queue, then stops the pruner and does a final synchronous prune.
func (s *Store) runConcurrentPrune(t testing.TB, pruneBatch int, fns ...func() error) {
	t.Helper()

	errCh := make(chan error, len(fns)+1)
	start := make(chan struct{})
	stopPrune := make(chan struct{})

	var pruneWG sync.WaitGroup
	pruneWG.Go(func() {
		<-start
		for {
			select {
			case <-stopPrune:
				return
			default:
			}
			if _, err := s.PruneDeletedSlabs(pruneBatch); err != nil {
				errCh <- err
				return
			}
		}
	})

	var wg sync.WaitGroup
	for _, fn := range fns {
		wg.Go(func() {
			<-start
			if err := fn(); err != nil {
				errCh <- err
			}
		})
	}
	close(start)

	wg.Wait()
	close(stopPrune)
	pruneWG.Wait()

	// clear anything queued after the pruner last looped
	s.pruneAllDeletedSlabs(t)

	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
}
