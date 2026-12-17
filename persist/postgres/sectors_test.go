package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/contracts"
	"go.sia.tech/indexd/slabs"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"lukechampine.com/frand"
)

func TestMigrateSector(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add two hosts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)

	// add contract for first host
	fcid1 := store.addTestContract(t, hk1)

	// pin a slab to add 2 sectors which are both stored on the first host
	pinTime := time.Now().Round(time.Microsecond)
	root1 := types.Hash256{1}
	root2 := types.Hash256{2}
	slabIDs, err := store.PinSlabs(account, pinTime, slabs.SlabPinParams{
		EncryptionKey: [32]byte{},
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{
				Root:    root1,
				HostKey: hk1,
			},
			{
				Root:    root2,
				HostKey: hk1,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	slabID := slabIDs[0]

	// create an object using the pinned slab
	so := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		Slabs: []slabs.SlabSlice{
			{
				EncryptionKey: [32]byte{},
				MinShards:     1,
				Sectors: []slabs.PinnedSector{
					{
						Root:    root1,
						HostKey: hk1,
					},
					{
						Root:    root2,
						HostKey: hk2,
					},
				},
			},
		},
	}

	// helper to determine that object was updated since 'cursor'
	var cursor slabs.Cursor
	assertUpdated := func(updated bool) {
		t.Helper()

		events := store.listEvents(t, account, cursor)
		if updated && len(events) != 1 {
			t.Fatal("object was updated unexpectedly, got", len(events), "events")
		} else if !updated && len(events) != 0 {
			t.Fatal("object was not updated, but got", len(events), "events")
		} else if updated {
			cursor = slabs.Cursor{After: events[0].UpdatedAt, Key: events[0].Key}
		}
	}

	err = store.PinObject(account, so.PinRequest())
	if err != nil {
		t.Fatal(err)
	}
	assertUpdated(true) // creation

	// pin sectors to contract
	if err := store.PinSectors(fcid1, []types.Hash256{root1, root2}); err != nil {
		t.Fatal(err)
	}

	// mark all sectors as having failed once
	if _, err := store.pool.Exec(t.Context(), `
		UPDATE sectors
		SET consecutive_failed_checks = 1
	`); err != nil {
		t.Fatal(err)
	}

	// helper to assert sector state
	assertSector := func(root types.Hash256, expectedHostKey types.PublicKey, expectedContractID types.FileContractID, expectedFailures, expectedMigrated int) {
		t.Helper()

		var hostKey types.PublicKey
		var contractID types.FileContractID
		var migrated, failures int
		err := store.pool.QueryRow(t.Context(), `
			SELECT hosts.public_key, contract_sectors_map.contract_id, consecutive_failed_checks, num_migrated
			FROM sectors
			INNER JOIN hosts ON sectors.host_id = hosts.id
			LEFT JOIN contract_sectors_map ON sectors.contract_sectors_map_id = contract_sectors_map.id
			WHERE sector_root = $1
		`, sqlHash256(root)).Scan(asNullable((*sqlPublicKey)(&hostKey)), asNullable((*sqlHash256)(&contractID)), &failures, &migrated)
		if err != nil {
			t.Fatal(err)
		} else if hostKey != expectedHostKey {
			t.Fatalf("expected host key %v, got %v", expectedHostKey, hostKey)
		} else if contractID != expectedContractID {
			t.Fatalf("expected contract ID %v, got %v", expectedContractID, contractID)
		} else if failures != expectedFailures {
			t.Fatalf("expected %d consecutive failures, got %d", expectedFailures, failures)
		} else if migrated != expectedMigrated {
			t.Fatalf("expected %d migrations, got %d", expectedMigrated, migrated)
		}
	}

	assertMigratedSectors := func(expected int64) {
		t.Helper()

		var got int64
		err = store.pool.QueryRow(t.Context(), sqlStatSelect(statMigratedSectors)).Scan(&got)
		if err != nil {
			t.Fatal(err)
		} else if got != expected {
			t.Fatalf("expected %d migrated sectors, got %d", expected, got)
		}
	}

	migrate := func(root types.Hash256, hostKey types.PublicKey, expectedMigrated bool) {
		t.Helper()

		beforeUploadedAt := store.sectorUploadedAt(t, root)
		if migrated, err := store.MigrateSector(root, hostKey); err != nil {
			t.Fatal(err)
		} else if migrated != expectedMigrated {
			t.Fatalf("expected migrated %v, got %v", expectedMigrated, migrated)
		} else if migrated {
			// record the slab being migrated, as we do in production
			if err := store.RecordSlabMigrated(slabID); err != nil {
				t.Fatal(err)
			}
			store.drainSlabEvents(t)
		}

		afterUploadedAt := store.sectorUploadedAt(t, root)

		if expectedMigrated && afterUploadedAt.Compare(beforeUploadedAt) != 1 {
			t.Fatal("expected after uploaded at timestamp to be greater than before timestamp")
		} else if !expectedMigrated && !afterUploadedAt.Equal(beforeUploadedAt) {
			t.Fatal("expected after uploaded at timestamp equal before timestamp because no migration happened")
		}
	}

	// assert initial state
	assertSector(root1, hk1, fcid1, 1, 0)
	assertSector(root2, hk1, fcid1, 1, 0)
	assertMigratedSectors(0)
	assertUpdated(false)

	// migrate sector 1 to host 2
	migrate(root1, hk2, true)
	assertSector(root1, hk2, types.FileContractID{}, 0, 1)
	assertSector(root2, hk1, fcid1, 1, 0)
	assertMigratedSectors(1)
	assertUpdated(true)

	// migrate sector 2 to unknown host, this should be a no-op
	migrate(root2, types.PublicKey{10}, false)
	assertSector(root1, hk2, types.FileContractID{}, 0, 1)
	assertSector(root2, hk1, fcid1, 1, 0)
	assertMigratedSectors(1)
	assertUpdated(false)

	// migrate sector 2 to host 2
	migrate(root2, hk2, true)
	assertSector(root1, hk2, types.FileContractID{}, 0, 1)
	assertSector(root2, hk2, types.FileContractID{}, 0, 1)
	assertMigratedSectors(2)
	assertUpdated(true)
}

func TestRecordSlabMigrated(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	fcid := store.addTestContract(t, hk)

	// pin a slab and an object that references it
	root := frand.Entropy256()
	encKey := frand.Entropy256()
	slabIDs, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		EncryptionKey: encKey,
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: root, HostKey: hk}},
	})
	if err != nil {
		t.Fatal(err)
	} else if err := store.PinSectors(fcid, []types.Hash256{root}); err != nil {
		t.Fatal(err)
	}

	so := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		Slabs:                []slabs.SlabSlice{{EncryptionKey: encKey, MinShards: 1, Sectors: []slabs.PinnedSector{{Root: root, HostKey: hk}}}},
	}
	if err := store.PinObject(account, so.PinRequest()); err != nil {
		t.Fatal(err)
	}

	spaceKey, otherSpaceKey := store.addTestSpace(t, account).PublicKey(), store.addTestSpace(t, account).PublicKey()
	for _, key := range []types.PublicKey{spaceKey, otherSpaceKey} {
		if err := store.PinSpaceObject(account, key, so.PinRequest()); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.DeleteSpaceObject(account, otherSpaceKey, so.ID()); err != nil {
		t.Fatal(err)
	}
	unrelatedSlab := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: frand.Entropy256(), HostKey: hk}},
	}
	if _, err := store.PinSlabs(account, time.Time{}, unrelatedSlab); err != nil {
		t.Fatal(err)
	}
	unrelated := so
	unrelated.Slabs = []slabs.SlabSlice{unrelatedSlab.Slice(0, 100)}
	if err := store.PinSpaceObject(account, spaceKey, unrelated.PinRequest()); err != nil {
		t.Fatal(err)
	}

	// assert object events count
	var count int
	err = store.pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM object_events`).Scan(&count)
	if err != nil {
		t.Fatal(err)
	} else if count != 1 {
		t.Fatalf("expected 1 object events, got %d", count)
	}

	// publish the event, then set its position in the past
	store.publishEvents(t)
	events, err := store.ListSpaceObjects(account, spaceKey, slabs.Cursor{}, 10)
	if err != nil || len(events) != 2 {
		t.Fatalf("unexpected space events: %+v, %v", events, err)
	}
	cursor := slabs.Cursor{After: events[1].UpdatedAt, Key: events[1].Key}
	events, err = store.ListSpaceObjects(account, otherSpaceKey, slabs.Cursor{}, 10)
	if err != nil || len(events) != 1 || !events[0].Deleted {
		t.Fatalf("unexpected tombstone: %+v, %v", events, err)
	}
	otherCursor := slabs.Cursor{After: events[0].UpdatedAt, Key: events[0].Key}
	ts := time.Now().Add(-time.Hour).Round(time.Second)
	if _, err := store.pool.Exec(t.Context(), `UPDATE object_events SET updated_at = $1`, ts); err != nil {
		t.Fatal(err)
	}

	// record slab migration
	if err := store.RecordSlabMigrated(slabIDs[0]); err != nil {
		t.Fatal(err)
	}
	store.drainSlabEvents(t)
	store.publishEvents(t)
	if events, err := store.ListSpaceObjects(account, spaceKey, cursor, 10); err != nil || len(events) != 1 || events[0].Key != so.ID() || events[0].Deleted || events[0].Object == nil {
		t.Fatalf("unexpected migrated space events: %+v, %v", events, err)
	}
	if events, err := store.ListSpaceObjects(account, otherSpaceKey, otherCursor, 10); err != nil || len(events) != 0 {
		t.Fatalf("unrelated tombstone republished: %+v, %v", events, err)
	}

	// assert count has not changed
	err = store.pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM object_events`).Scan(&count)
	if err != nil {
		t.Fatal(err)
	} else if count != 1 {
		t.Fatalf("expected 1 object events, got %d", count)
	}

	// assert the event took a new position
	var updatedAt time.Time
	err = store.pool.QueryRow(t.Context(), `SELECT updated_at FROM object_events LIMIT 1`).Scan(&updatedAt)
	if err != nil {
		t.Fatal(err)
	} else if !updatedAt.After(ts) {
		t.Fatalf("expected updated_at to be updated, got %v", updatedAt)
	}

	// an unknown slab is accepted
	if err := store.RecordSlabMigrated(slabs.SlabID(frand.Entropy256())); err != nil {
		t.Fatal(err)
	}
}

func TestRecordIntegrityCheck(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add host
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// pin a slab to add 2 sectors
	pinTime := time.Now().Round(time.Microsecond)
	root1 := types.Hash256{1}
	root2 := types.Hash256{2}
	_, err := store.PinSlabs(account, pinTime, slabs.SlabPinParams{
		EncryptionKey: [32]byte{},
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{
				Root:    root1,
				HostKey: hk,
			},
			{
				Root:    root2,
				HostKey: hk,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// helper to assert sector state
	assertSectors := func(root types.Hash256, expectedNextCheck time.Time, expectedConsecutiveFailures int) {
		t.Helper()
		var nextCheck time.Time
		var consecutiveFailures int
		err := store.pool.QueryRow(t.Context(), "SELECT next_integrity_check, consecutive_failed_checks FROM sectors WHERE sector_root = $1", sqlHash256(root)).Scan(&nextCheck, &consecutiveFailures)
		if err != nil {
			t.Fatal(err)
		} else if !expectedNextCheck.Equal(nextCheck) {
			t.Fatalf("expected next check %v, got %v", expectedNextCheck, nextCheck)
		} else if consecutiveFailures != expectedConsecutiveFailures {
			t.Fatalf("expected %d consecutive failures, got %d", expectedConsecutiveFailures, consecutiveFailures)
		}
	}

	assertFailingSectors := func(expectedRoots []types.Hash256, minChecks int) {
		t.Helper()
		rows, err := store.pool.Query(t.Context(), `
			SELECT sector_root
			FROM sectors
   			WHERE
                host_id = (SELECT id FROM hosts WHERE public_key = $1)
                AND consecutive_failed_checks >= $2
		`, sqlPublicKey(hk), minChecks)
		if err != nil {
			t.Fatal(err)
		}
		var roots []types.Hash256
		for rows.Next() {
			var root types.Hash256
			if err := rows.Scan((*sqlHash256)(&root)); err != nil {
				t.Fatal(err)
			}
			roots = append(roots, root)
		}
		if len(roots) != len(expectedRoots) {
			t.Fatalf("expected %d failing sectors, got %d", len(expectedRoots), len(roots))
		} else if len(roots) > 0 && !reflect.DeepEqual(roots, expectedRoots) {
			t.Fatalf("expected failing sectors %v, got %v", expectedRoots, roots)
		}
	}

	assertLostSectors := func(expected int) {
		t.Helper()
		var lostSectors int
		if err := store.pool.QueryRow(t.Context(), "SELECT lost_sectors FROM hosts WHERE public_key = $1", sqlPublicKey(hk)).
			Scan(&lostSectors); err != nil {
			t.Fatal(err)
		} else if lostSectors != expected {
			t.Fatalf("expected %d lost sectors, got %d", expected, lostSectors)
		}
	}

	assertSectorStats := func(expectedPinned, expectedUnpinned, expectedUnpinnable int64) {
		t.Helper()
		var pinned, unpinned, unpinnable int64
		err := store.pool.QueryRow(t.Context(), sqlStatSelect(statPinnedSectors, statUnpinnedSectors, statUnpinnableSectors)).
			Scan(&pinned, &unpinned, &unpinnable)
		if err != nil {
			t.Fatal(err)
		}
		if pinned != expectedPinned || unpinned != expectedUnpinned || unpinnable != expectedUnpinnable {
			t.Fatalf("unexpected sector stats: pinned=%d (want %d) unpinned=%d (want %d) unpinnable=%d (want %d)", pinned, expectedPinned, unpinned, expectedUnpinned, unpinnable, expectedUnpinnable)
		}
	}

	record := func(success bool, nextCheck time.Time, roots []types.Hash256) {
		t.Helper()
		err := store.RecordIntegrityCheck(success, nextCheck, hk, roots)
		if err != nil {
			t.Fatal(err)
		}
	}

	// check initial state - 0 failures
	assertSectors(root1, pinTime, 0)
	assertSectors(root2, pinTime, 0)
	assertFailingSectors([]types.Hash256{}, 1)

	// record success for both
	now := time.Now().Round(time.Microsecond)
	record(true, now, []types.Hash256{root1, root2})
	assertSectors(root1, now, 0)
	assertSectors(root2, now, 0)
	assertFailingSectors([]types.Hash256{}, 1)

	// record failure for both
	now = now.Add(time.Minute)
	record(false, now, []types.Hash256{root1, root2})
	assertSectors(root1, now, 1)
	assertSectors(root2, now, 1)
	assertFailingSectors([]types.Hash256{root1, root2}, 1)

	// one more failure for root1 and success for root2
	now = now.Add(time.Minute)
	record(false, now, []types.Hash256{root1})
	record(true, now, []types.Hash256{root2})
	assertSectors(root1, now, 2)
	assertSectors(root2, now, 0)
	assertFailingSectors([]types.Hash256{root1}, 1)

	// host should not have any lost sectors
	assertLostSectors(0)

	// mark sectors lost with a threshold of 2 which is too high to mark
	// root1 as lost
	if err := store.MarkFailingSectorsLost(hk, 3); err != nil {
		t.Fatal(err)
	}
	assertSectorStats(0, 2, 0)
	assertFailingSectors([]types.Hash256{root1}, 2)

	// one more time with threshold of 1
	if err := store.MarkFailingSectorsLost(hk, 2); err != nil {
		t.Fatal(err)
	}
	assertSectorStats(0, 1, 1)
	assertFailingSectors([]types.Hash256{}, 2)

	// host should have lost sector
	assertLostSectors(1)

	// record more than one chunk worth of sectors at once
	manyRoots := make([]types.Hash256, integrityCheckChunkSize+1)
	manySectors := make([]slabs.PinnedSector, len(manyRoots))
	for i := range manyRoots {
		manyRoots[i] = frand.Entropy256()
		manySectors[i] = slabs.PinnedSector{Root: manyRoots[i], HostKey: hk}
	}
	if _, err := store.PinSlabs(account, pinTime, slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(), MinShards: 1, Sectors: manySectors,
	}); err != nil {
		t.Fatal(err)
	}
	now = time.Now().Add(time.Hour).Round(time.Microsecond)
	record(true, now, manyRoots)
	var updated int
	if err := store.pool.QueryRow(t.Context(), "SELECT COUNT(*) FROM sectors WHERE next_integrity_check = $1", now).Scan(&updated); err != nil {
		t.Fatal(err)
	} else if updated != len(manyRoots) {
		t.Fatalf("expected %d updated rows, got %d", len(manyRoots), updated)
	}
}

func TestSectorsForIntegrityCheck(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add host
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// pin a slab to add a few sectors to the database
	root1 := frand.Entropy256()
	root2 := frand.Entropy256()
	root3 := frand.Entropy256()
	root4 := frand.Entropy256()
	_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		EncryptionKey: [32]byte{},
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{
				Root:    root1,
				HostKey: hk,
			},
			{
				Root:    root2,
				HostKey: hk,
			},
			{
				Root:    root3,
				HostKey: hk,
			},
			{
				Root:    root4,
				HostKey: hk,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// update next integrity check time for roots and assert the ordering works
	updateNextCheck := func(root types.Hash256, nextCheck time.Time) {
		t.Helper()
		_, err := store.pool.Exec(t.Context(), `UPDATE sectors SET next_integrity_check = $1 WHERE sector_root = $2`, nextCheck, sqlHash256(root))
		if err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().Round(time.Microsecond)
	updateNextCheck(root2, now.Add(-2*time.Hour))      // requires check
	updateNextCheck(root4, now.Add(-1*time.Hour))      // requires check
	updateNextCheck(root3, now.Add(-time.Millisecond)) // requires check
	updateNextCheck(root1, now.Add(1*time.Hour))       // doesn't require check

	assertSet := func(got []types.Hash256, want ...types.Hash256) {
		t.Helper()
		gotSet := make(map[types.Hash256]struct{}, len(got))
		for _, r := range got {
			gotSet[r] = struct{}{}
		}
		if len(gotSet) != len(got) {
			t.Fatalf("returned duplicate sectors: %v", got)
		} else if len(got) != len(want) {
			t.Fatalf("expected %d sectors, got %d", len(want), len(got))
		}
		for _, r := range want {
			if _, ok := gotSet[r]; !ok {
				t.Fatalf("expected sector %v in result %v", r, got)
			}
		}
	}

	// the limit selects the most-overdue sectors first: with a limit of 2 the two
	// oldest (root2, root4) are returned, not the barely-due root3.
	got, err := store.SectorsForIntegrityCheck(hk, 2)
	if err != nil {
		t.Fatal(err)
	}
	assertSet(got, root2, root4)

	// fetching claims the sectors (pushes their next_integrity_check into the
	// future), so the next call no longer returns them and hands out the
	// remaining due sector instead.
	got, err = store.SectorsForIntegrityCheck(hk, 10)
	if err != nil {
		t.Fatal(err)
	}
	assertSet(got, root3)

	// all due sectors have now been claimed -> nothing left to check
	got, err = store.SectorsForIntegrityCheck(hk, 10)
	if err != nil {
		t.Fatal(err)
	}
	assertSet(got)

	// the claimed sectors were pushed ~integrityCheckClaimInterval into the
	// future, while root1 (never due, never returned) is untouched.
	var root2Next, root1Next time.Time
	if err := store.pool.QueryRow(t.Context(), `SELECT next_integrity_check FROM sectors WHERE sector_root = $1`, sqlHash256(root2)).Scan(&root2Next); err != nil {
		t.Fatal(err)
	} else if d := time.Until(root2Next); d < integrityCheckClaimInterval/2 {
		t.Fatalf("expected root2 to be claimed ~%s into the future, got %s", integrityCheckClaimInterval, d)
	}
	if err := store.pool.QueryRow(t.Context(), `SELECT next_integrity_check FROM sectors WHERE sector_root = $1`, sqlHash256(root1)).Scan(&root1Next); err != nil {
		t.Fatal(err)
	} else if !root1Next.Equal(now.Add(time.Hour)) {
		t.Fatalf("expected root1 next_integrity_check unchanged at %s, got %s", now.Add(time.Hour), root1Next)
	}

	// no sectors for unknown host
	got, err = store.SectorsForIntegrityCheck(types.PublicKey{2}, 10)
	if err != nil {
		t.Fatal(err)
	}
	assertSet(got)
}

// TestSectorsForIntegrityCheckConcurrent verifies that when multiple integrity
// check workers - e.g. on different nodes checking the same host - fetch sectors
// concurrently, each due sector is handed out exactly once (no duplicate checks,
// full coverage), because fetching atomically claims the sectors.
func TestSectorsForIntegrityCheckConcurrent(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// pin many sectors, all due for an integrity check
	const nSectors = 500
	roots := make([]slabs.PinnedSector, nSectors)
	want := make(map[types.Hash256]struct{}, nSectors)
	for i := range roots {
		root := frand.Entropy256()
		roots[i] = slabs.PinnedSector{Root: root, HostKey: hk}
		want[root] = struct{}{}
	}
	if _, err := store.PinSlabs(account, time.Now().Add(-time.Hour), slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors:       roots,
	}); err != nil {
		t.Fatal(err)
	}

	const (
		workers   = 8
		batchSize = 7
	)
	var mu sync.Mutex
	claimedBy := make(map[types.Hash256]int)

	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for {
				batch, err := store.SectorsForIntegrityCheck(hk, batchSize)
				if err != nil {
					t.Errorf("worker failed: %v", err)
					return
				}
				if len(batch) == 0 {
					return
				}
				mu.Lock()
				for _, r := range batch {
					claimedBy[r]++
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	// every sector must be claimed exactly once.
	var duplicates, missing int
	for r := range want {
		switch claimedBy[r] {
		case 0:
			missing++
		case 1:
		default:
			duplicates++
		}
	}
	if duplicates != 0 || missing != 0 {
		t.Fatalf("expected every sector claimed exactly once: %d duplicated, %d missing (of %d)", duplicates, missing, nSectors)
	}
}

func TestSlabIDs(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add 2 accounts
	a1 := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(a1))
	a2 := proto.Account{2}
	store.addTestAccount(t, types.PublicKey(a2))

	// add two hosts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)
	store.addTestContract(t, hk1)
	store.addTestContract(t, hk2)

	// helper to create slab pin params
	params := func() slabs.SlabPinParams {
		return slabs.SlabPinParams{
			EncryptionKey: frand.Entropy256(),
			MinShards:     1,
			Sectors: []slabs.PinnedSector{
				{
					Root:    frand.Entropy256(),
					HostKey: hk1,
				},
				{
					Root:    frand.Entropy256(),
					HostKey: hk2,
				},
			},
		}
	}

	// pin 2 slabs on account 1
	slabIDs1, err := store.PinSlabs(a1, time.Time{}, params())
	if err != nil {
		t.Fatal(err)
	}
	slabIDs2, err := store.PinSlabs(a1, time.Time{}, params())
	if err != nil {
		t.Fatal(err)
	}
	slabID1 := slabIDs1[0]
	slabID2 := slabIDs2[0]

	// assert account 2 has no slab IDs
	slabIDs, err := store.SlabIDs(a2, 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(slabIDs) != 0 {
		t.Fatalf("expected 0 slab IDs for account 2, got %d", len(slabIDs))
	}

	// assert account 1 has 2 slab IDs
	slabIDs, err = store.SlabIDs(a1, 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(slabIDs) != 2 {
		t.Fatalf("expected 2 slab IDs for account 1, got %d", len(slabIDs))
	} else if !(slabIDs[0] == slabID2 && slabIDs[1] == slabID1) {
		t.Fatalf("unexpected slab IDs %v, expected [%v,%v]", slabIDs, slabID2, slabID1)
	}

	// assert offset and limit are applied
	if slabIDs, err = store.SlabIDs(a1, 0, 1); err != nil {
		t.Fatal(err)
	} else if len(slabIDs) != 1 {
		t.Fatal("unexpected", len(slabIDs))
	} else if slabIDs[0] != slabID2 {
		t.Fatalf("expected slab ID %v, got %v", slabID2, slabIDs[0])
	} else if slabIDs, err = store.SlabIDs(a1, 1, 1); err != nil {
		t.Fatal(err)
	} else if len(slabIDs) != 1 {
		t.Fatal("unexpected", len(slabIDs))
	} else if slabIDs[0] != slabID1 {
		t.Fatalf("expected slab ID %v, got %v", slabID1, slabIDs[0])
	} else if slabIDs, err = store.SlabIDs(a1, 2, 1); err != nil {
		t.Fatal(err)
	} else if len(slabIDs) != 0 {
		t.Fatalf("expected 0 slab IDs, got %d", len(slabIDs))
	}
}

func TestPinSlabs(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))
	account := proto.Account{1}
	account2 := proto.Account{2}

	// pin without an account
	nextCheck := time.Now().Round(time.Microsecond).Add(time.Hour)
	_, err := store.PinSlabs(account, nextCheck, slabs.SlabPinParams{})
	if !errors.Is(err, accounts.ErrNotFound) {
		t.Fatal("expected ErrNotFound, got", err)
	}

	// add accounts - account1 can pin 2 slabs and account2 can pin 3 slabs
	store.addTestAccount(t, types.PublicKey(account), accounts.WithMaxPinnedData(2*proto.SectorSize))
	store.addTestAccount(t, types.PublicKey(account2), accounts.WithMaxPinnedData(3*proto.SectorSize))

	// add two hosts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)
	store.addTestContract(t, hk1)
	store.addTestContract(t, hk2)

	// helper to create slabs
	newSlab := func(i byte) (slabs.SlabID, slabs.SlabPinParams) {
		slab := slabs.SlabPinParams{
			EncryptionKey: [32]byte{i},
			MinShards:     1,
			Sectors: []slabs.PinnedSector{
				{
					Root:    frand.Entropy256(),
					HostKey: hk1,
				},
				{
					Root:    frand.Entropy256(),
					HostKey: hk2,
				},
			},
		}
		return slab.Digest(), slab
	}

	assertUnpinnedSectors := func(expected uint64) {
		t.Helper()
		var got uint64
		err := store.pool.QueryRow(t.Context(), sqlStatSelect(statUnpinnedSectors)).Scan(&got)
		if err != nil {
			t.Fatal(err)
		} else if got != expected {
			t.Fatalf("expected %d unpinned sectors, got %d", expected, got)
		}
	}

	assertPinnedData := func(acc proto.Account, expectedData, expectedSize uint64) {
		t.Helper()
		var pinnedData, pinnedSize uint64
		err := store.pool.QueryRow(t.Context(), "SELECT pinned_data, pinned_size FROM accounts WHERE public_key = $1", sqlPublicKey(acc)).Scan(&pinnedData, &pinnedSize)
		if err != nil {
			t.Fatal(err)
		} else if pinnedData != expectedData {
			t.Fatalf("expected %d pinned data for account %v, got %d", expectedData, acc, pinnedData)
		} else if pinnedSize != expectedSize {
			t.Fatalf("expected %d pinned size for account %v, got %d", expectedSize, acc, pinnedSize)
		}
	}
	slabPinnedSize := uint64(2 * proto.SectorSize) // post-redundancy: len(Sectors) * SectorSize
	assertPinnedData(account, 0, 0)
	assertPinnedData(account2, 0, 0)
	assertUnpinnedSectors(0)

	// pin slabs
	slab1ID, slab1 := newSlab(1)
	slab2ID, slab2 := newSlab(2)
	toPin := []slabs.SlabPinParams{slab1, slab2}
	expectedIDs := []slabs.SlabID{slab1ID, slab2ID}
	for i := range toPin {
		slabIDs, err := store.PinSlabs(proto.Account{1}, nextCheck, toPin[i])
		if err != nil {
			t.Fatal(err)
		} else if slabIDs[0] != expectedIDs[i] {
			t.Fatalf("expected slab ID %v, got %v", expectedIDs[i], slabIDs[0])
		}
	}
	assertPinnedData(account, 2*proto.SectorSize, 2*slabPinnedSize)
	assertPinnedData(account2, 0, 0)
	assertUnpinnedSectors(4)

	// check that pinning with too large MinShards fails
	_, slab3 := newSlab(3)
	slab3.MinShards = 100
	_, err = store.PinSlabs(proto.Account{1}, nextCheck, slab3)
	if err == nil || !errors.Is(err, slabs.ErrMinShards) {
		t.Fatalf("expected error %v, got %v", slabs.ErrMinShards, err)
	}

	assertSlab := func(slabID slabs.SlabID, params slabs.SlabPinParams, slab slabs.Slab) {
		t.Helper()
		if slab.ID != slabID {
			t.Fatalf("expected slab ID %v, got %v", slabID, slab.ID)
		} else if slab.EncryptionKey != params.EncryptionKey {
			t.Fatalf("expected encryption key %x, got %x", params.EncryptionKey, slab.EncryptionKey)
		} else if slab.MinShards != params.MinShards {
			t.Fatalf("expected min shards %d, got %d", params.MinShards, slab.MinShards)
		}
		if len(slab.Sectors) != len(params.Sectors) {
			t.Fatalf("expected %d sectors, got %d", len(params.Sectors), len(slab.Sectors))
		}
		for i, sector := range slab.Sectors {
			if sector.Root != params.Sectors[i].Root {
				t.Fatalf("expected sector root %x, got %x", params.Sectors[i].Root, sector.Root)
			} else if *sector.HostKey != params.Sectors[i].HostKey {
				t.Fatalf("expected host key %x, got %x", params.Sectors[i].HostKey, sector.HostKey)
			} else if sector.ContractID != nil {
				t.Fatalf("expected nil contract ID, got %v", sector.ContractID)
			}
		}
	}

	// fetch inserted slabs
	fetched, err := store.Slabs(account, expectedIDs)
	if err != nil {
		t.Fatal(err)
	} else if len(fetched) != len(toPin) {
		t.Fatalf("expected %d slabs, got %d", len(toPin), len(fetched))
	}
	assertSlab(slab1ID, slab1, fetched[0])
	assertSlab(slab2ID, slab2, fetched[1])

	// again but for wrong account
	_, err = store.Slabs(account2, expectedIDs)
	if !errors.Is(err, slabs.ErrSlabNotFound) {
		t.Fatal(err)
	}

	// pin same slabs for account 2 again which should add links to the join
	// table
	for i := range toPin {
		slabIDs, err := store.PinSlabs(account2, nextCheck, toPin[i])
		if err != nil {
			t.Fatal(err)
		} else if slabIDs[0] != expectedIDs[i] {
			t.Fatalf("expected slab IDs %v, got %v", expectedIDs[i], slabIDs[0])
		}
	}
	assertPinnedData(account, 2*proto.SectorSize, 2*slabPinnedSize)
	assertPinnedData(account2, 2*proto.SectorSize, 2*slabPinnedSize)
	assertUnpinnedSectors(4)

	// fetch slabs for account 2
	fetched, err = store.Slabs(account2, expectedIDs)
	if err != nil {
		t.Fatal(err)
	} else if len(fetched) != len(toPin) {
		t.Fatalf("expected %d slabs, got %d", len(toPin), len(fetched))
	}
	assertSlab(slab1ID, slab1, fetched[0])
	assertSlab(slab2ID, slab2, fetched[1])

	// assert database has the right number of sectors, slabs and accounts to
	// make sure deduplication works
	assertCount := func(table string, rows int64) {
		t.Helper()
		var count int64
		err := store.pool.QueryRow(t.Context(), fmt.Sprintf(`SELECT COUNT(*) FROM %s`, table)).Scan(&count)
		if err != nil {
			t.Fatal(err)
		} else if count != rows {
			t.Fatalf("expected %d rows in %s, got %d", rows, table, count)
		}
	}
	assertCount("accounts", 2)      // 2 accounts
	assertCount("account_slabs", 4) // 2 slabs for each account
	assertCount("slabs", 2)         // 2 slabs
	assertCount("sectors", 4)       // 2 sectors per slab

	// swap roots of slab 2 and re-pin on account 2
	slab2.Sectors[0].Root, slab2.Sectors[1].Root = slab2.Sectors[1].Root, slab2.Sectors[0].Root
	slabIDs, err := store.PinSlabs(account2, nextCheck, slab2)
	if err != nil {
		t.Fatal(err)
	} else if slabIDs[0] == expectedIDs[0] || slabIDs[0] == expectedIDs[1] {
		t.Fatalf("expected new slab ID, got %v (%v)", slabIDs[0], expectedIDs)
	}
	assertPinnedData(account, 2*proto.SectorSize, 2*slabPinnedSize)
	assertPinnedData(account2, 3*proto.SectorSize, 3*slabPinnedSize)
	assertUnpinnedSectors(4)

	// assert we still have 3 slabs now, but still only have 4 sectors
	assertCount("account_slabs", 5) // 2 slabs for each account + the new one
	assertCount("slabs", 3)         // 3 slabs
	assertCount("sectors", 4)       // 2 sectors per slab + 0 new ones

	// fetch first slab, get pinned at time
	ids := []slabs.SlabID{slab1ID}
	slabs, err := store.Slabs(account, ids)
	if err != nil {
		t.Fatal(err)
	} else if len(slabs) != 1 {
		t.Fatalf("expected 1 slab, got %d", len(slabs))
	}
	slab1Full := slabs[0]
	pinnedAt := slab1Full.PinnedAt

	// pin slab 1 again and fetch it again
	_, err = store.PinSlabs(account2, nextCheck, toPin[0])
	if err != nil {
		t.Fatal(err)
	} else if slabs, err := store.Slabs(account, ids); err != nil {
		t.Fatal(err)
	} else if len(slabs) != 1 {
		t.Fatalf("expected 1 slab, got %d", len(slabs))
	} else if !slabs[0].PinnedAt.After(pinnedAt) {
		t.Fatal("expected pinnedAt to be updated")
	}
	assertPinnedData(account, 2*proto.SectorSize, 2*slabPinnedSize)
	assertPinnedData(account2, 3*proto.SectorSize, 3*slabPinnedSize)
	assertUnpinnedSectors(4)
}

// TestPinSlabsSameSectorDifferentEncryptionKey tests that pinning a slab with
// sectors that already exist (from another slab) correctly creates the
// slab_sectors entries.
func TestPinSlabsSameSectorDifferentEncryptionKey(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add two hosts with contracts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)
	store.addTestContract(t, hk1)
	store.addTestContract(t, hk2)

	// create two sector roots that will be shared between slabs
	sectorRoot1 := frand.Entropy256()
	sectorRoot2 := frand.Entropy256()

	// pin first slab with these sectors
	slab1 := slabs.SlabPinParams{
		EncryptionKey: slabs.EncryptionKey{1}, // unique encryption key
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{Root: sectorRoot1, HostKey: hk1},
			{Root: sectorRoot2, HostKey: hk2},
		},
	}

	nextCheck := time.Now().Add(time.Hour)
	slab1IDs, err := store.PinSlabs(account, nextCheck, slab1)
	if err != nil {
		t.Fatal("failed to pin slab1:", err)
	}

	// verify slab1 can be fetched with all sectors
	fetched1, err := store.Slabs(account, slab1IDs)
	if err != nil {
		t.Fatal("failed to fetch slab1:", err)
	} else if len(fetched1) != 1 {
		t.Fatalf("expected 1 slab, got %d", len(fetched1))
	} else if len(fetched1[0].Sectors) != 2 {
		t.Fatalf("expected 2 sectors in slab1, got %d", len(fetched1[0].Sectors))
	}

	// pin second slab with the SAME sector roots but different encryption key
	// this creates a different slab (different digest) but reuses existing sectors
	slab2 := slabs.SlabPinParams{
		EncryptionKey: slabs.EncryptionKey{2}, // different encryption key = different slab
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{Root: sectorRoot1, HostKey: hk1},
			{Root: sectorRoot2, HostKey: hk2},
		},
	}

	slab2IDs, err := store.PinSlabs(account, nextCheck, slab2)
	if err != nil {
		t.Fatal("failed to pin slab2:", err)
	}

	// verify slab2 is a different slab than slab1
	if slab2IDs[0] == slab1IDs[0] {
		t.Fatal("expected slab2 to have different ID than slab1")
	}

	// verify slab2 can be fetched with all sectors
	// this is the regression test - if slab_sectors entries weren't created,
	// this will fail with 0 sectors
	fetched2, err := store.Slabs(account, slab2IDs)
	if err != nil {
		t.Fatal("failed to fetch slab2:", err)
	} else if len(fetched2) != 1 {
		t.Fatalf("expected 1 slab, got %d", len(fetched2))
	} else if len(fetched2[0].Sectors) != 2 {
		t.Fatalf("expected 2 sectors in slab2, got %d", len(fetched2[0].Sectors))
	}

	// verify the sectors have correct roots
	if fetched2[0].Sectors[0].Root != sectorRoot1 {
		t.Fatalf("expected sector root %x, got %x", sectorRoot1, fetched2[0].Sectors[0].Root)
	}
	if fetched2[0].Sectors[1].Root != sectorRoot2 {
		t.Fatalf("expected sector root %x, got %x", sectorRoot2, fetched2[0].Sectors[1].Root)
	}
}

func TestPinSlabsStorageLimit(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add two hosts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)
	store.addTestContract(t, hk1)
	store.addTestContract(t, hk2)

	// create a test quota with specific limits (pre-redundancy: MinShards(1) * SectorSize per slab)
	store.addTestQuota(t, "storage-limit-test", 1*proto.SectorSize, 2)

	const connectKey = "foobar"
	key, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
		Key:         connectKey,
		Description: "test key",
		Quota:       "storage-limit-test",
	})
	if err != nil {
		t.Fatal("failed to add app connect key:", err)
	}

	assertPinnedData := func(acc proto.Account, expectedData, expectedSize uint64) {
		t.Helper()
		var pinnedData, pinnedSize uint64
		err := store.pool.QueryRow(context.Background(), "SELECT pinned_data, pinned_size FROM accounts WHERE public_key = $1", sqlPublicKey(acc)).Scan(&pinnedData, &pinnedSize)
		if err != nil {
			t.Fatal(err)
		} else if pinnedData != expectedData {
			t.Fatalf("expected %d pinned data for account %v, got %d", expectedData, acc, pinnedData)
		} else if pinnedSize != expectedSize {
			t.Fatalf("expected %d pinned size for account %v, got %d", expectedSize, acc, pinnedSize)
		}
	}

	assertKeyPinnedData := func(expectedData, expectedSize uint64) {
		t.Helper()
		key, err := store.AppConnectKey(key.Key)
		if err != nil {
			t.Fatal(err)
		} else if key.PinnedData != expectedData {
			t.Fatalf("expected %d pinned data for connect key, got %d", expectedData, key.PinnedData)
		} else if key.PinnedSize != expectedSize {
			t.Fatalf("expected %d pinned size for connect key, got %d", expectedSize, key.PinnedSize)
		}
	}

	slabPinnedSize := uint64(2 * proto.SectorSize) // post-redundancy: len(Sectors) * SectorSize

	// helper to create slabs
	newSlab := func(i byte) (slabs.SlabID, slabs.SlabPinParams) {
		slab := slabs.SlabPinParams{
			EncryptionKey: [32]byte{i},
			MinShards:     1,
			Sectors: []slabs.PinnedSector{
				{
					Root:    frand.Entropy256(),
					HostKey: hk1,
				},
				{
					Root:    frand.Entropy256(),
					HostKey: hk2,
				},
			},
		}
		return slab.Digest(), slab
	}

	// register accounts then set per-account limit to 1 slab's worth of pre-redundancy data
	acc1 := proto.Account(types.GeneratePrivateKey().PublicKey())
	if err := store.RegisterAppKey(connectKey, types.PublicKey(acc1), accounts.AppMeta{}); err != nil {
		t.Fatal("failed to use app connect key:", err)
	}
	oneSlab := uint64(1 * proto.SectorSize) // pre-redundancy: MinShards(1) * SectorSize
	if err := store.UpdateAccount(types.PublicKey(acc1), accounts.UpdateAccountRequest{
		MaxPinnedData: &oneSlab,
	}); err != nil {
		t.Fatal("failed to update max pinned data:", err)
	}
	acc2 := proto.Account(types.GeneratePrivateKey().PublicKey())
	if err := store.RegisterAppKey(connectKey, types.PublicKey(acc2), accounts.AppMeta{}); err != nil {
		t.Fatal("failed to use app connect key:", err)
	}
	if err := store.UpdateAccount(types.PublicKey(acc2), accounts.UpdateAccountRequest{
		MaxPinnedData: &oneSlab,
	}); err != nil {
		t.Fatal("failed to update max pinned data:", err)
	}
	nextCheck := time.Now().Round(time.Microsecond).Add(time.Hour)

	// nothing pinned yet
	assertPinnedData(acc1, 0, 0)
	assertPinnedData(acc2, 0, 0)
	assertKeyPinnedData(0, 0)

	// pin 2 sectors to account 1
	slab1ID, slab1 := newSlab(1)
	_, err = store.PinSlabs(acc1, nextCheck, slab1)
	if err != nil {
		t.Fatal(err)
	}
	assertPinnedData(acc1, 1*proto.SectorSize, slabPinnedSize)
	assertPinnedData(acc2, 0, 0)
	assertKeyPinnedData(1*proto.SectorSize, slabPinnedSize)

	// pinning two more sectors to account 1 should cause account storage limit
	// error
	_, slab2 := newSlab(2)
	_, err = store.PinSlabs(acc1, nextCheck, slab2)
	if !errors.Is(err, accounts.ErrAccountStorageLimitExceeded) {
		t.Fatalf("expected error %v, got %v", accounts.ErrAccountStorageLimitExceeded, err)
	}
	assertPinnedData(acc1, 1*proto.SectorSize, slabPinnedSize)
	assertPinnedData(acc2, 0, 0)
	assertKeyPinnedData(1*proto.SectorSize, slabPinnedSize)

	// pinning two sectors to account 2 should cause connect key storage limit
	// error because this account has not reached the per account limit but
	// these two sectors will cause us to exceed the limit per connect key
	_, slab3 := newSlab(3)
	_, err = store.PinSlabs(acc2, nextCheck, slab3)
	if !errors.Is(err, accounts.ErrAppKeyStorageLimitExceeded) {
		t.Fatalf("expected error %v, got %v", accounts.ErrAppKeyStorageLimitExceeded, err)
	}
	assertPinnedData(acc1, 1*proto.SectorSize, slabPinnedSize)
	assertPinnedData(acc2, 0, 0)
	assertKeyPinnedData(1*proto.SectorSize, slabPinnedSize)

	// unpin the only successfully pinned sectors
	if err := store.UnpinSlab(acc1, slab1ID); err != nil {
		t.Fatal(err)
	}
	assertPinnedData(acc1, 0, 0)
	assertPinnedData(acc2, 0, 0)
	assertKeyPinnedData(0, 0)

	// pin to account 2 - after unpinning we should not hit connect key storage
	// limit
	_, err = store.PinSlabs(acc2, nextCheck, slab3)
	if err != nil {
		t.Fatal(err)
	}
	assertPinnedData(acc1, 0, 0)
	assertPinnedData(acc2, 1*proto.SectorSize, slabPinnedSize)
	assertKeyPinnedData(1*proto.SectorSize, slabPinnedSize)
}

func TestPinSlabsBadHost(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))
	account := proto.Account{1}

	// add account
	store.addTestAccount(t, types.PublicKey(account))

	// this host is good because it has an active good contract on it
	hk1 := store.addTestHost(t)
	store.addTestContract(t, hk1)
	// this host is considered bad by PinSlabs because there are no
	// contracts formed on it
	hk2 := store.addTestHost(t)

	// helper to create slabs
	newSlab := func(i byte, hks ...types.PublicKey) (slabs.SlabID, slabs.SlabPinParams) {
		slab := slabs.SlabPinParams{
			EncryptionKey: [32]byte{i},
			MinShards:     1,
		}
		for _, hk := range hks {
			slab.Sectors = append(slab.Sectors, slabs.PinnedSector{
				Root:    frand.Entropy256(),
				HostKey: hk,
			})
		}
		return slab.Digest(), slab
	}
	nextCheck := time.Now().Round(time.Microsecond).Add(time.Hour)

	// pin slabs
	slab1ID, slab1 := newSlab(1, hk1)
	if slabIDs, err := store.PinSlabs(proto.Account{1}, nextCheck, slab1); err != nil {
		t.Fatal(err)
	} else if slabIDs[0] != slab1ID {
		t.Fatalf("expected slab ID %v, got %v", slab1ID, slabIDs[0])
	}

	_, slab2 := newSlab(1, hk2)
	if _, err := store.PinSlabs(proto.Account{1}, nextCheck, slab2); err == nil || !errors.Is(err, slabs.ErrBadHosts) {
		t.Fatalf("expected error %v, got %v", slabs.ErrBadHosts, err)
	}
}

// TestPinSlabsExistingSlabBadHosts asserts that a slab that already exists can
// be re-pinned by any account after its sectors end up on bad hosts, and that
// the bad host check still applies to a slab whose digest is new.
func TestPinSlabsExistingSlabBadHosts(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))
	account := proto.Account{1}
	account2 := proto.Account{2}

	// add accounts
	store.addTestAccount(t, types.PublicKey(account))
	store.addTestAccount(t, types.PublicKey(account2))

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	nextCheck := time.Now().Round(time.Microsecond).Add(time.Hour)
	root := frand.Entropy256()

	slab := slabs.SlabPinParams{
		EncryptionKey: slabs.EncryptionKey{1},
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: root, HostKey: hk}},
	}
	slabID := slab.Digest()
	if _, err := store.PinSlabs(account, nextCheck, slab); err != nil {
		t.Fatal(err)
	}

	assertPinnedSlab := func(acc proto.Account) {
		t.Helper()
		pinned, err := store.PinnedSlab(acc, slabID)
		if err != nil {
			t.Fatal(err)
		} else if len(pinned.Sectors) != 1 {
			t.Fatalf("expected 1 sector, got %d", len(pinned.Sectors))
		} else if pinned.Sectors[0].Root != root {
			t.Fatalf("expected sector root %v, got %v", root, pinned.Sectors[0].Root)
		}
	}

	// the host is bad from here on because its only contract is no longer good
	if _, err := store.pool.Exec(t.Context(), `UPDATE contracts SET good = FALSE WHERE host_id = (SELECT id FROM hosts WHERE public_key = $1)`, sqlPublicKey(hk)); err != nil {
		t.Fatal(err)
	}

	for _, acc := range []proto.Account{account, account2} {
		if slabIDs, err := store.PinSlabs(acc, nextCheck, slab); err != nil {
			t.Fatal(err)
		} else if len(slabIDs) != 1 || slabIDs[0] != slabID {
			t.Fatalf("expected slab ID %v, got %v", slabID, slabIDs)
		}
		assertPinnedSlab(acc)
	}

	// a different encryption key results in a different digest, so the bad
	// host check still applies even though the sector already exists
	newKeySlab := slabs.SlabPinParams{
		EncryptionKey: slabs.EncryptionKey{2},
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: root, HostKey: hk}},
	}
	if _, err := store.PinSlabs(account2, nextCheck, newKeySlab); !errors.Is(err, slabs.ErrBadHosts) {
		t.Fatalf("expected error %v, got %v", slabs.ErrBadHosts, err)
	}
}

func TestPinSlabsConflict(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))
	account := proto.Account{1}
	nextCheck := time.Now().Round(time.Microsecond).Add(time.Hour)

	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// helper to create slabs
	newSlab := func() (slabs.SlabID, slabs.SlabPinParams) {
		slab := slabs.SlabPinParams{
			EncryptionKey: [32]byte{9},
			MinShards:     1,
			Sectors: []slabs.PinnedSector{{
				Root:    frand.Entropy256(),
				HostKey: hk,
			}},
		}
		return slab.Digest(), slab
	}

	slabID, slab := newSlab()

	// first pin
	_, err := store.PinSlabs(account, nextCheck, slab)
	if err != nil {
		t.Fatal(err)
	}

	// fetch pinned_at
	slabs1, err := store.Slabs(account, []slabs.SlabID{slabID})
	if err != nil {
		t.Fatal(err)
	}
	pinnedAt1 := slabs1[0].PinnedAt

	time.Sleep(time.Millisecond) // ensure timestamp difference

	// second pin (same slab, should hit conflict update)
	_, err = store.PinSlabs(account, nextCheck, slab)
	if err != nil {
		t.Fatal(err)
	}

	// fetch again
	slabs2, err := store.Slabs(account, []slabs.SlabID{slabID})
	if err != nil {
		t.Fatal(err)
	}
	pinnedAt2 := slabs2[0].PinnedAt

	if !pinnedAt2.After(pinnedAt1) {
		t.Fatalf("expected pinned_at to update on conflict")
	}
}

func TestPinSlabsDuplicate(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))
	acc1 := proto.Account{1}
	acc2 := proto.Account{2}
	nextCheck := time.Now().Round(time.Microsecond).Add(time.Hour)

	store.addTestAccount(t, types.PublicKey(acc1))
	store.addTestAccount(t, types.PublicKey(acc2))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	assertNumSlabs := func(expected int64) {
		t.Helper()
		stats, err := store.SectorStats()
		if err != nil {
			t.Fatal(err)
		} else if stats.Slabs != expected {
			t.Fatalf("expected %d slabs, got %d", expected, stats.Slabs)
		}
	}

	slab := slabs.SlabPinParams{
		MinShards: 1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}

	// pin a slab
	_, err := store.PinSlabs(acc1, nextCheck, slab)
	if err != nil {
		t.Fatal(err)
	}
	assertNumSlabs(1)

	// re-pin the same slab on the same account, num_slabs should not change
	_, err = store.PinSlabs(acc1, nextCheck, slab)
	if err != nil {
		t.Fatal(err)
	}
	assertNumSlabs(1)

	// pin the same slab on a different account, num_slabs should not change
	_, err = store.PinSlabs(acc2, nextCheck, slab)
	if err != nil {
		t.Fatal(err)
	}
	assertNumSlabs(1)
}

func TestPinSlabsRebindLostSector(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	hk2 := store.addTestHost(t)
	store.addTestContract(t, hk)
	store.addTestContract(t, hk2)

	assertStats := func(unpinned, unpinnable, lost int64) {
		t.Helper()
		stats, err := store.SectorStats()
		if err != nil {
			t.Fatal(err)
		}
		if stats.Unpinned != unpinned {
			t.Fatalf("expected %d unpinned sectors, got %d", unpinned, stats.Unpinned)
		} else if stats.Unpinnable != unpinnable {
			t.Fatalf("expected %d unpinnable sectors, got %d", unpinnable, stats.Unpinnable)
		} else if stats.Lost != lost {
			t.Fatalf("expected %d lost sectors, got %d", lost, stats.Lost)
		}
	}

	nextCheck := time.Now().Round(time.Microsecond).Add(time.Hour)
	root := frand.Entropy256()

	slab1 := slabs.SlabPinParams{
		EncryptionKey: slabs.EncryptionKey{1},
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: root, HostKey: hk}},
	}
	if _, err := store.PinSlabs(account, nextCheck, slab1); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 0, 0)

	if err := store.MarkSectorsLost(hk, []types.Hash256{root}); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 1, 1)

	// give the detached sector a failure history
	if _, err := store.pool.Exec(t.Context(), `UPDATE sectors SET consecutive_failed_checks = 5 WHERE sector_root = $1`, sqlHash256(root)); err != nil {
		t.Fatal(err)
	}

	slab2 := slabs.SlabPinParams{
		EncryptionKey: slabs.EncryptionKey{2},
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: root, HostKey: hk}},
	}
	slab2IDs, err := store.PinSlabs(account, nextCheck, slab2)
	if err != nil {
		t.Fatal(err)
	}
	assertStats(1, 0, 1)

	var consecutiveFailedChecks int
	if err := store.pool.QueryRow(t.Context(), `SELECT consecutive_failed_checks FROM sectors WHERE sector_root = $1`, sqlHash256(root)).Scan(&consecutiveFailedChecks); err != nil {
		t.Fatal(err)
	} else if consecutiveFailedChecks != 0 {
		t.Fatalf("expected 0 consecutive failed checks, got %d", consecutiveFailedChecks)
	}

	fetched, err := store.Slabs(account, slab2IDs)
	if err != nil {
		t.Fatal(err)
	} else if len(fetched) != 1 || len(fetched[0].Sectors) != 1 {
		t.Fatalf("expected 1 slab with 1 sector, got %d slabs", len(fetched))
	} else if fetched[0].Sectors[0].HostKey == nil {
		t.Fatal("expected sector to be rebound to a host, got nil host key")
	} else if *fetched[0].Sectors[0].HostKey != hk {
		t.Fatalf("expected sector host %x, got %x", hk, *fetched[0].Sectors[0].HostKey)
	}

	if err := store.MarkSectorsLost(hk, []types.Hash256{root}); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 1, 2)
	if _, err := store.PinSlabs(account, nextCheck, slab2); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 0, 2)

	fetched, err = store.Slabs(account, slab2IDs)
	if err != nil {
		t.Fatal(err)
	} else if fetched[0].Sectors[0].HostKey == nil || *fetched[0].Sectors[0].HostKey != hk {
		t.Fatalf("expected sector rebound to host %x, got %v", hk, fetched[0].Sectors[0].HostKey)
	}

	slabGood := slabs.SlabPinParams{
		EncryptionKey: slabs.EncryptionKey{2},
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: root, HostKey: hk2}},
	}
	if _, err := store.PinSlabs(account, nextCheck, slabGood); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 0, 2)
	fetched, err = store.Slabs(account, slab2IDs)
	if err != nil {
		t.Fatal(err)
	} else if fetched[0].Sectors[0].HostKey == nil || *fetched[0].Sectors[0].HostKey != hk {
		t.Fatalf("expected healthy sector host %x to be preserved, got %v", hk, fetched[0].Sectors[0].HostKey)
	}

	if _, err := store.pool.Exec(t.Context(), "UPDATE contracts SET good = FALSE WHERE host_id = (SELECT id FROM hosts WHERE public_key = $1)", sqlPublicKey(hk)); err != nil {
		t.Fatal(err)
	} else if _, err := store.PinSlabs(account, nextCheck, slab2); err != nil {
		t.Fatalf("expected re-pinning an existing slab on a bad host to succeed, got %v", err)
	}
	assertStats(1, 0, 2)

	// a lost sector is not rebound to a bad host, but the pin still succeeds
	if err := store.MarkSectorsLost(hk, []types.Hash256{root}); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 1, 3)
	if _, err := store.PinSlabs(account, nextCheck, slab2); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 1, 3)

	fetched, err = store.Slabs(account, slab2IDs)
	if err != nil {
		t.Fatal(err)
	} else if fetched[0].Sectors[0].HostKey != nil {
		t.Fatalf("expected sector to stay lost, got host %v", fetched[0].Sectors[0].HostKey)
	}

	// once hk is good again the pin rebinds it
	if _, err := store.pool.Exec(t.Context(), "UPDATE contracts SET good = TRUE WHERE host_id = (SELECT id FROM hosts WHERE public_key = $1)", sqlPublicKey(hk)); err != nil {
		t.Fatal(err)
	} else if _, err := store.PinSlabs(account, nextCheck, slab2); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 0, 3)

	fetched, err = store.Slabs(account, slab2IDs)
	if err != nil {
		t.Fatal(err)
	} else if fetched[0].Sectors[0].HostKey == nil || *fetched[0].Sectors[0].HostKey != hk {
		t.Fatalf("expected sector rebound to host %x, got %v", hk, fetched[0].Sectors[0].HostKey)
	}
}

// TestPinSlabsLostSectorWithoutHost asserts that an existing slab can be
// pinned with a lost sector that has no host key, while a new slab can't.
func TestPinSlabsLostSectorWithoutHost(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	acc1 := proto.Account{1}
	acc2 := proto.Account{2}
	store.addTestAccount(t, types.PublicKey(acc1))
	store.addTestAccount(t, types.PublicKey(acc2))
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)
	store.addTestContract(t, hk1)
	store.addTestContract(t, hk2)

	slab := slabs.SlabPinParams{
		EncryptionKey: slabs.EncryptionKey{1},
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{Root: frand.Entropy256(), HostKey: hk1},
			{Root: frand.Entropy256(), HostKey: hk2},
		},
	}
	if _, err := store.PinSlabs(acc1, time.Time{}, slab); err != nil {
		t.Fatal(err)
	} else if err := store.MarkSectorsLost(hk1, []types.Hash256{slab.Sectors[0].Root}); err != nil {
		t.Fatal(err)
	}
	before, err := store.SectorStats()
	if err != nil {
		t.Fatal(err)
	}

	// acc2 pins the slab the way a shared object returns it
	shared := slab
	shared.Sectors = slices.Clone(slab.Sectors)
	shared.Sectors[0].HostKey = types.PublicKey{}
	ids, err := store.PinSlabs(acc2, time.Time{}, shared)
	if err != nil {
		t.Fatal(err)
	} else if len(ids) != 1 || ids[0] != slab.Digest() {
		t.Fatalf("expected slab %v, got %v", slab.Digest(), ids)
	}

	// acc2 is charged for the slab
	var pinnedData, pinnedSize uint64
	if err := store.pool.QueryRow(t.Context(), "SELECT pinned_data, pinned_size FROM accounts WHERE public_key = $1", sqlPublicKey(acc2)).Scan(&pinnedData, &pinnedSize); err != nil {
		t.Fatal(err)
	} else if pinnedData != slab.DataSize() || pinnedSize != slab.Size() {
		t.Fatalf("expected pinned data %d and size %d, got %d and %d", slab.DataSize(), slab.Size(), pinnedData, pinnedSize)
	}

	// the slab is pinned to acc2 and the sector is still lost
	fetched, err := store.Slabs(acc2, ids)
	if err != nil {
		t.Fatal(err)
	} else if len(fetched) != 1 || len(fetched[0].Sectors) != 2 {
		t.Fatalf("unexpected slabs %+v", fetched)
	} else if fetched[0].Sectors[0].HostKey != nil {
		t.Fatalf("expected sector to stay lost, got host %v", fetched[0].Sectors[0].HostKey)
	} else if fetched[0].Sectors[1].HostKey == nil || *fetched[0].Sectors[1].HostKey != hk2 {
		t.Fatalf("expected sector on host %v, got %v", hk2, fetched[0].Sectors[1].HostKey)
	}
	if after, err := store.SectorStats(); err != nil {
		t.Fatal(err)
	} else if after != before {
		t.Fatalf("expected sector stats %+v, got %+v", before, after)
	}

	// a stale copy doesn't rebind a sector lost since it was read
	if err := store.MarkSectorsLost(hk2, []types.Hash256{slab.Sectors[1].Root}); err != nil {
		t.Fatal(err)
	} else if _, err := store.PinSlabs(acc2, time.Time{}, shared); err != nil {
		t.Fatal(err)
	} else if fetched, err := store.Slabs(acc2, ids); err != nil {
		t.Fatal(err)
	} else if fetched[0].Sectors[1].HostKey != nil {
		t.Fatalf("expected sector to stay lost, got host %v", fetched[0].Sectors[1].HostKey)
	}

	// a new slab can't have a sector without a host key
	newSlab := shared
	newSlab.EncryptionKey = slabs.EncryptionKey{2}
	if _, err := store.PinSlabs(acc2, time.Time{}, newSlab); !errors.Is(err, slabs.ErrInvalidPinParams) {
		t.Fatalf("expected %v, got %v", slabs.ErrInvalidPinParams, err)
	} else if _, err := store.Slabs(acc2, []slabs.SlabID{newSlab.Digest()}); !errors.Is(err, slabs.ErrSlabNotFound) {
		t.Fatalf("expected %v, got %v", slabs.ErrSlabNotFound, err)
	}
}

// TestPinSlabsUploadedAt asserts that a sector's reported upload time becomes
// its uploaded_at and that a re-pin can't move it backwards.
func TestPinSlabsUploadedAt(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	setUploadedAt := func(params slabs.SlabPinParams, ts *time.Time) slabs.SlabPinParams {
		params.Sectors = slices.Clone(params.Sectors)
		for i := range params.Sectors {
			params.Sectors[i].UploadedAt = ts
		}
		return params
	}

	assertUploadedAt := func(sectors []slabs.PinnedSector, expected time.Time) {
		t.Helper()

		for _, sector := range sectors {
			if ts := store.sectorUploadedAt(t, sector.Root); !ts.Equal(expected) {
				t.Fatalf("expected uploaded_at %v, got %v", expected, ts)
			}
		}
	}

	// a sector without an upload time falls back to now
	before := time.Now().Add(-time.Second)
	fresh := newTestSlab(hk)
	store.pinTestSlabs(t, account, fresh)
	if ts := store.sectorUploadedAt(t, fresh.Sectors[0].Root); ts.Before(before) {
		t.Fatalf("expected uploaded_at at or after %v, got %v", before, ts)
	}

	// an upload time is persisted
	uploadedAt := time.Now().Add(-40 * time.Hour).Round(time.Microsecond)
	stale := setUploadedAt(newTestSlab(hk), &uploadedAt)
	store.pinTestSlabs(t, account, stale)
	assertUploadedAt(stale.Sectors, uploadedAt)

	// sectors of one slab keep their own upload times
	mixed := newTestSlab(hk)
	earlier := uploadedAt.Add(-time.Hour)
	mixed.Sectors[0].UploadedAt = &earlier
	mixed.Sectors[1].UploadedAt = &uploadedAt
	store.pinTestSlabs(t, account, mixed)
	assertUploadedAt(mixed.Sectors[:1], earlier)
	assertUploadedAt(mixed.Sectors[1:], uploadedAt)

	// an upload time in the future is capped at now
	future := time.Now().Add(time.Hour)
	ahead := setUploadedAt(newTestSlab(hk), &future)
	store.pinTestSlabs(t, account, ahead)
	if ts := store.sectorUploadedAt(t, ahead.Sectors[0].Root); !ts.Before(future) {
		t.Fatalf("expected uploaded_at before %v, got %v", future, ts)
	}

	// re-pinning existing sectors keeps their upload time
	repin := setUploadedAt(newTestSlab(hk, stale.Sectors...), &uploadedAt)
	store.pinTestSlabs(t, account, repin)
	assertUploadedAt(stale.Sectors, uploadedAt)

	// and can not move it backwards
	older := uploadedAt.Add(-7 * time.Hour)
	store.pinTestSlabs(t, account, setUploadedAt(repin, &older))
	assertUploadedAt(stale.Sectors, uploadedAt)

	// re-uploading them does move it forward
	refreshed := time.Now().Add(-time.Minute).Round(time.Microsecond)
	store.pinTestSlabs(t, account, setUploadedAt(repin, &refreshed))
	assertUploadedAt(stale.Sectors, refreshed)

	// a re-pin without an upload time still falls back to now
	store.pinTestSlabs(t, account, setUploadedAt(repin, nil))
	for _, sector := range stale.Sectors {
		if ts := store.sectorUploadedAt(t, sector.Root); !ts.After(refreshed) {
			t.Fatalf("expected uploaded_at after %v, got %v", refreshed, ts)
		}
	}
}

func TestUnpinSlab(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	assertAccountSlabs := func(acc proto.Account, expected int64) {
		t.Helper()
		var got int64
		query := `SELECT COUNT(*) FROM account_slabs INNER JOIN accounts ON account_slabs.account_id = accounts.id WHERE accounts.public_key = $1`
		err := store.pool.QueryRow(t.Context(), query, sqlHash256(acc)).Scan(&got)
		if err != nil {
			t.Fatal(err)
		} else if got != expected {
			t.Fatalf("expected %d slabs for account %v, got %d", expected, acc, got)
		}
	}

	assertCount := func(name string, expected int64) {
		t.Helper()
		var got int64
		if err := store.pool.QueryRow(t.Context(), fmt.Sprintf("SELECT COUNT(*) FROM %s", name)).Scan(&got); err != nil {
			t.Fatal(err)
		} else if got != expected {
			t.Fatalf("expected %d rows in %s, got %d", expected, name, got)
		}
	}

	assertPinnedData := func(acc proto.Account, expectedData, expectedSize uint64) {
		t.Helper()
		var pinnedData, pinnedSize uint64
		err := store.pool.QueryRow(t.Context(), "SELECT pinned_data, pinned_size FROM accounts WHERE public_key = $1", sqlPublicKey(acc)).Scan(&pinnedData, &pinnedSize)
		if err != nil {
			t.Fatal(err)
		} else if pinnedData != expectedData {
			t.Fatalf("expected %d pinned data for account %v, got %d", expectedData, acc, pinnedData)
		} else if pinnedSize != expectedSize {
			t.Fatalf("expected %d pinned size for account %v, got %d", expectedSize, acc, pinnedSize)
		}
	}

	assertSectorStats := func(pinned, unpinned, unpinnable int64) {
		t.Helper()
		stats, err := store.SectorStats()
		if err != nil {
			t.Fatal(err)
		}
		if stats.Pinned != pinned || stats.Unpinned != unpinned || stats.Unpinnable != unpinnable {
			t.Fatalf("unexpected sector stats: pinned=%d unpinned=%d unpinnable=%d", stats.Pinned, stats.Unpinned, stats.Unpinnable)
		}
	}

	assertHostUnpinned := func(hk types.PublicKey, expected int64) {
		t.Helper()
		var got int64
		err := store.pool.QueryRow(t.Context(), `SELECT unpinned_sectors FROM hosts WHERE public_key = $1`, sqlPublicKey(hk)).Scan(&got)
		if err != nil {
			t.Fatal(err)
		} else if got != expected {
			t.Fatalf("expected %d unpinned sectors for host %v, got %d", expected, hk, got)
		}
	}

	// add host
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// precreate 3 slabs, 2 sectors each
	var params []slabs.SlabPinParams
	slabSize := uint64(2 * proto.SectorSize) // 2 sectors per slab
	for range 3 {
		params = append(params, slabs.SlabPinParams{
			EncryptionKey: [32]byte{},
			MinShards:     2,
			Sectors: []slabs.PinnedSector{
				{Root: frand.Entropy256(), HostKey: hk},
				{Root: frand.Entropy256(), HostKey: hk},
			},
		})
	}
	slab1 := params[0].Digest()
	slab2 := params[1].Digest()
	slab3 := params[2].Digest()

	// add an account with 2 slabs, 2 sectors each
	acc1 := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(acc1))
	if _, err := store.PinSlabs(acc1, time.Time{}, params[0]); err != nil {
		t.Fatal(err)
	} else if _, err := store.PinSlabs(acc1, time.Time{}, params[1]); err != nil {
		t.Fatal(err)
	}

	// add another account with 2 slabs, the first one is shared with acc1
	acc2 := proto.Account{2}
	store.addTestAccount(t, types.PublicKey(acc2))
	if _, err := store.PinSlabs(acc2, time.Time{}, params[1]); err != nil {
		t.Fatal(err)
	} else if _, err := store.PinSlabs(acc2, time.Time{}, params[2]); err != nil {
		t.Fatal(err)
	}

	// assert counts
	assertAccountSlabs(acc1, 2)
	assertAccountSlabs(acc2, 2)
	assertCount("slabs", 3)
	assertCount("sectors", 6)
	assertCount("account_slabs", 4)
	assertPinnedData(acc1, 2*slabSize, 2*slabSize)
	assertPinnedData(acc2, 2*slabSize, 2*slabSize)
	assertSectorStats(0, 6, 0)
	assertHostUnpinned(hk, 6)

	// unpinning a slab that's not pinned to an account should return [slabs.ErrNotFound]
	err := store.UnpinSlab(acc2, slab1)
	if !errors.Is(err, slabs.ErrSlabNotFound) {
		t.Fatal("unexpected error:", err)
	}

	// unpin first slab
	err = store.UnpinSlab(acc1, slab1)
	if err != nil {
		t.Fatal(err)
	}
	store.pruneAllDeletedSlabs(t)

	// assert counts
	assertAccountSlabs(acc1, 1)
	assertAccountSlabs(acc2, 2)
	assertCount("slabs", 2)
	assertCount("sectors", 4)
	assertCount("account_slabs", 3)
	assertPinnedData(acc1, slabSize, slabSize)
	assertPinnedData(acc2, 2*slabSize, 2*slabSize)
	assertSectorStats(0, 4, 0)
	assertHostUnpinned(hk, 4)

	// unpin second slab
	err = store.UnpinSlab(acc1, slab2)
	if err != nil {
		t.Fatal(err)
	}
	store.pruneAllDeletedSlabs(t)

	// assert counts
	assertAccountSlabs(acc1, 0)
	assertAccountSlabs(acc2, 2)
	assertCount("slabs", 2)
	assertCount("sectors", 4)
	assertCount("account_slabs", 2)
	assertPinnedData(acc1, 0, 0)
	assertPinnedData(acc2, 2*slabSize, 2*slabSize)
	assertSectorStats(0, 4, 0)
	assertHostUnpinned(hk, 4)

	// unpin second slab on second account
	err = store.UnpinSlab(acc2, slab2)
	if err != nil {
		t.Fatal(err)
	}
	store.pruneAllDeletedSlabs(t)

	// assert counts
	assertAccountSlabs(acc1, 0)
	assertAccountSlabs(acc2, 1)
	assertCount("slabs", 1)
	assertCount("sectors", 2)
	assertCount("account_slabs", 1)
	assertPinnedData(acc1, 0, 0)
	assertPinnedData(acc2, slabSize, slabSize)
	assertSectorStats(0, 2, 0)
	assertHostUnpinned(hk, 2)

	// unpin third slab on second account
	err = store.UnpinSlab(acc2, slab3)
	if err != nil {
		t.Fatal(err)
	}
	store.pruneAllDeletedSlabs(t)

	// assert counts
	assertAccountSlabs(acc1, 0)
	assertAccountSlabs(acc2, 0)
	assertCount("slabs", 0)
	assertCount("sectors", 0)
	assertCount("account_slabs", 0)
	assertPinnedData(acc1, 0, 0)
	assertPinnedData(acc2, 0, 0)
	assertSectorStats(0, 0, 0)
	assertHostUnpinned(hk, 0)
}

func TestPinSectors(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// create host and account
	hk := store.addTestHost(t)
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// create 2 contracts
	contractID1 := store.addTestContract(t, hk, types.FileContractID{1})
	contractID2 := store.addTestContract(t, hk, types.FileContractID{2})

	// create 4 sectors
	_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{
				HostKey: hk,
				Root:    types.Hash256{1},
			},
			{
				HostKey: hk,
				Root:    types.Hash256{2},
			},
			{
				HostKey: hk,
				Root:    types.Hash256{3},
			},
			{
				HostKey: hk,
				Root:    types.Hash256{4},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// set the sectors' host IDs to NULL to make sure PinSectors also sets
	// those, and update the stats to reflect the state change
	res, err := store.pool.Exec(t.Context(), "UPDATE sectors SET host_id = NULL")
	if err != nil {
		t.Fatal(err)
	} else if res.RowsAffected() != 4 {
		t.Fatalf("expected 4 rows affected, got %d", res.RowsAffected())
	}
	if _, err := store.pool.Exec(t.Context(), `UPDATE stats SET stat_value = 0 WHERE stat_name = $1`, statUnpinnedSectors); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(t.Context(), `UPDATE stats SET stat_value = 4 WHERE stat_name = $1`, statUnpinnableSectors); err != nil {
		t.Fatal(err)
	}

	// helper to assert sector is pinned
	assertPinned := func(sid int64, contractID *int64) {
		t.Helper()
		var selectedContractID, selectedHostID sql.NullInt64
		err := store.pool.QueryRow(t.Context(), "SELECT contract_sectors_map_id, host_id FROM sectors WHERE id = $1", sid).
			Scan(&selectedContractID, &selectedHostID)
		if err != nil {
			t.Fatal(err)
		} else if contractID != nil && !selectedContractID.Valid {
			t.Fatalf("expected contract ID %v, got nil", contractID)
		} else if contractID == nil && selectedContractID.Valid {
			t.Fatalf("expected nil contract ID, got %v", selectedContractID)
		} else if contractID != nil && selectedContractID.Int64 != *contractID {
			t.Fatalf("expected contract ID %v, got %v", *contractID, selectedContractID.Int64)
		} else if contractID != nil && (!selectedHostID.Valid || selectedHostID.Int64 != 1) {
			t.Fatal("expected host ID to be set to 1 if sector is pinned", selectedHostID.Int64)
		}
	}

	// none are pinned
	assertPinned(1, nil)
	assertPinned(2, nil)
	assertPinned(3, nil)
	assertPinned(4, nil)

	// pin sectors 1 and 3 to contract 1
	err = store.PinSectors(contractID1, []types.Hash256{{1}, {3}})
	if err != nil {
		t.Fatal(err)
	}
	one := int64(1)
	assertPinned(1, &one)
	assertPinned(2, nil)
	assertPinned(3, &one)
	assertPinned(4, nil)

	// pin sectors 2 and 4 to contract 2
	err = store.PinSectors(contractID2, []types.Hash256{{2}, {4}})
	if err != nil {
		t.Fatal(err)
	}
	two := int64(2)
	assertPinned(1, &one)
	assertPinned(2, &two)
	assertPinned(3, &one)
	assertPinned(4, &two)

	// pin to contract that doesn't exist
	err = store.PinSectors(types.FileContractID{9}, []types.Hash256{{2}})
	if !errors.Is(err, contracts.ErrNotFound) {
		t.Fatal("expected ErrNotFound, got", err)
	}

	// add a second host and migrate sector 1 to it
	hk2 := store.addTestHost(t)
	migrated, err := store.MigrateSector(types.Hash256{1}, hk2)
	if err != nil {
		t.Fatal(err)
	} else if !migrated {
		t.Fatal("expected migration")
	}

	// PinSectors with contract 1 should skip the migrated sector since it is
	// no longer on the contract's host
	if err := store.PinSectors(contractID1, []types.Hash256{{1}}); err != nil {
		t.Fatal(err)
	}

	// verify the sector is still on host 2
	var sectorHostID int64
	err = store.pool.QueryRow(t.Context(),
		`SELECT h.id FROM sectors s INNER JOIN hosts h ON s.host_id = h.id WHERE s.sector_root = $1`,
		sqlHash256(types.Hash256{1})).Scan(&sectorHostID)
	if err != nil {
		t.Fatal(err)
	}
	var hk2ID int64
	if err := store.pool.QueryRow(t.Context(), `SELECT id FROM hosts WHERE public_key = $1`, sqlPublicKey(hk2)).Scan(&hk2ID); err != nil {
		t.Fatal(err)
	} else if sectorHostID != hk2ID {
		t.Fatal("PinSectors should not overwrite a migrated sector's host")
	}

	// trash and pin a root that no longer exists and a copy of a pinned root
	// like pinning does, only the missing root stays trashed
	missing := types.Hash256{5}
	appended := []types.Hash256{missing, missing, {3}}
	if err := store.AddSectorTrash(contractID1, appended); err != nil {
		t.Fatal(err)
	} else if err := store.PinSectors(contractID1, appended); err != nil {
		t.Fatal(err)
	} else if trash := store.contractTrash(t, contractID1); len(trash) != 2 {
		t.Fatalf("expected the migrated and missing roots in the trash, got %v", trash)
	} else if _, ok := trash[types.Hash256{1}]; !ok {
		t.Fatalf("expected the migrated and missing roots in the trash, got %v", trash)
	} else if _, ok := trash[missing]; !ok {
		t.Fatalf("expected the migrated and missing roots in the trash, got %v", trash)
	}
}

// collectUnhealthySlabs walks the cursor to the end and returns every unhealthy
// slab found. It fails if a slab shows up twice. The small batch size makes the
// cursor page across many iterations.
func collectUnhealthySlabs(t testing.TB, store *Store) []slabs.SlabID {
	t.Helper()

	const batchSize = 10
	var all []slabs.SlabID
	seen := make(map[slabs.SlabID]bool)
	var cursor int64
	for {
		batch, next, err := store.UnhealthySlabs(cursor, batchSize)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range batch {
			if seen[id] {
				t.Fatal("slab returned twice")
			}
			seen[id] = true
			all = append(all, id)
		}
		if next == 0 {
			break
		}
		cursor = next
	}
	return all
}

// TestUnhealthySlabsUnrecoverable covers the liveness property that an
// unrecoverable slab filling an entire page does not end the walk: the cursor
// is derived from the sectors examined, not from the slabs returned, so later
// unhealthy slabs are still reached.
func TestUnhealthySlabsUnrecoverable(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// three slabs of two sectors each; the first pinned slab holds the lowest
	// sector ids and so is walked first
	unrecoverable := store.pinTestSlab(t, account, 1, []types.PublicKey{hk, hk})
	slabID2 := store.pinTestSlab(t, account, 1, []types.PublicKey{hk, hk})
	slabID3 := store.pinTestSlab(t, account, 1, []types.PublicKey{hk, hk})

	// lose every sector so all three slabs need repair
	if _, err := store.pool.Exec(t.Context(), `UPDATE sectors SET host_id = NULL`); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkSlabUnrecoverable(unrecoverable, "shard root mismatch"); err != nil {
		t.Fatal(err)
	}

	// a page covering exactly the unrecoverable slab's sectors yields no slabs
	// but must still advance the cursor
	batch, nextCursor, err := store.UnhealthySlabs(0, 2)
	if err != nil {
		t.Fatal(err)
	} else if len(batch) != 0 {
		t.Fatalf("expected no slabs, got %d", len(batch))
	} else if nextCursor == 0 {
		t.Fatal("cursor ended the walk while unhealthy slabs remain")
	}

	// the remaining slabs are still reached, the unrecoverable one is not
	resetNextRepairAttempt(t, store)
	got := collectUnhealthySlabs(t, store)
	byDigest := func(a, b slabs.SlabID) int { return bytes.Compare(a[:], b[:]) }
	expected := []slabs.SlabID{slabID2, slabID3}
	slices.SortFunc(got, byDigest)
	slices.SortFunc(expected, byDigest)
	if !slices.Equal(got, expected) {
		t.Fatalf("expected slabs %v, got %v", expected, got)
	}
}

// resetNextRepairAttempt marks every slab as due for repair again, undoing the
// backoff UnhealthySlabs claims them with.
func resetNextRepairAttempt(t testing.TB, store *Store) {
	t.Helper()
	if _, err := store.pool.Exec(t.Context(), `UPDATE slabs SET next_repair_attempt = NOW() - INTERVAL '1 hour'`); err != nil {
		t.Fatal(err)
	}
}

// TestPinSlabsRepairLease verifies that re-pinning a slab does not release the
// lease UnhealthySlabs takes out when it hands the slab to a worker, but that
// re-pinning an unrecoverable slab does put it back into the rotation.
func TestPinSlabsRepairLease(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	host := store.addTestHost(t)
	store.addTestContract(t, host)

	slab := newTestSlab(host)
	slabID := store.pinTestSlabs(t, account, slab)[0]
	// re-pinning re-attaches the sectors, so the slab has to be broken again
	// after every re-pin to stay a repair candidate
	loseAllSectors := func() {
		t.Helper()
		if _, err := store.pool.Exec(t.Context(), `UPDATE sectors SET host_id = NULL`); err != nil {
			t.Fatal(err)
		}
	}
	loseAllSectors()

	// claimed reports whether our slab was handed out; the test helpers pin
	// slabs of their own, so the batch holds more than just ours
	claimed := func() bool {
		t.Helper()
		batch, _, err := store.UnhealthySlabs(0, 10)
		if err != nil {
			t.Fatal(err)
		}
		return slices.Contains(batch, slabID)
	}

	// a worker claims the slab, which holds it back from the next caller
	if !claimed() {
		t.Fatalf("expected slab %v to be claimed", slabID)
	} else if claimed() {
		t.Fatal("expected the claim to hold")
	}

	// a re-pin landing mid-migration must not release the claim, even once the
	// slab needs repair again
	store.pinTestSlabs(t, account, slab)
	loseAllSectors()
	if claimed() {
		t.Fatal("re-pin released the repair claim, slab handed to a second worker")
	}

	// re-pinning an unrecoverable slab does revive it
	if err := store.MarkSlabUnrecoverable(slabID, "shard root mismatch"); err != nil {
		t.Fatal(err)
	}
	store.pinTestSlabs(t, account, slab)
	loseAllSectors()
	if !claimed() {
		t.Fatalf("expected revived slab %v to be claimed", slabID)
	}
}

func TestUnhealthySlabs(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	const (
		bulkSlabs         = 250
		orphanLostSectors = 1000
	)

	// assertUnhealthySlabs collects all unhealthy slabs and checks the count
	assertUnhealthySlabs := func(expected int) []slabs.SlabID {
		t.Helper()

		unhealthy := collectUnhealthySlabs(t, store)
		if len(unhealthy) != expected {
			t.Fatalf("expected %d unhealthy slabs, got %d", expected, len(unhealthy))
		}
		return unhealthy
	}

	// add an account
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add a host and a contract
	hk := store.addTestHost(t)
	contractID := store.addTestContract(t, hk)

	// add two slabs
	slabID1 := store.pinTestSlab(t, account, 1, []types.PublicKey{hk, hk})
	slabID2 := store.pinTestSlab(t, account, 1, []types.PublicKey{hk, hk})
	resetNextRepairAttempt(t, store)

	// pin all sectors to the contract
	_, err := store.pool.Exec(t.Context(), "UPDATE sectors SET contract_sectors_map_id = 1")
	if err != nil {
		t.Fatal(err)
	}

	// assert we have no unhealthy slabs
	assertUnhealthySlabs(0)

	// renew the contract
	renewal := newTestRevision(hk)
	renewal.ExpirationHeight = 0 // expired, will be pruned the next time PruneContractSectorsMap is called
	err = store.AddRenewedContract(contractID, types.FileContractID{1}, renewal, types.ZeroCurrency, types.ZeroCurrency, proto.Usage{})
	if err != nil {
		t.Fatal(err)
	}

	// assert we still have no unhealthy slabs
	assertUnhealthySlabs(0)

	// update the contract to be bad
	_, err = store.pool.Exec(t.Context(), "UPDATE contracts SET good = FALSE")
	if err != nil {
		t.Fatal(err)
	}

	// assert both slabs are unhealthy
	assertUnhealthySlabs(2)

	// assert consecutive calls to unhealthy slabs return no new slabs
	assertUnhealthySlabs(0)

	// reset and assert both slabs come back
	resetNextRepairAttempt(t, store)
	unhealthy := assertUnhealthySlabs(2)
	got := make(map[slabs.SlabID]bool)
	for _, id := range unhealthy {
		got[id] = true
	}
	if !got[slabID1] || !got[slabID2] {
		t.Fatal("expected both slab1 and slab2", unhealthy)
	}
	resetNextRepairAttempt(t, store)

	// make the contract good again and assert no unhealthy slabs
	_, err = store.pool.Exec(t.Context(), "UPDATE contracts SET good = TRUE")
	if err != nil {
		t.Fatal(err)
	}
	assertUnhealthySlabs(0)

	// update the contract to be no longer active or pending and assert both slabs are unhealthy
	_, err = store.pool.Exec(t.Context(), "UPDATE contracts SET state = $1", sqlContractState(contracts.ContractStateExpired))
	if err != nil {
		t.Fatal(err)
	}
	assertUnhealthySlabs(2)
	resetNextRepairAttempt(t, store)

	// resolved state is also unhealthy
	_, err = store.pool.Exec(t.Context(), "UPDATE contracts SET state = $1", sqlContractState(contracts.ContractStateResolved))
	if err != nil {
		t.Fatal(err)
	}
	assertUnhealthySlabs(2)
	resetNextRepairAttempt(t, store)

	// rejected state is also unhealthy
	_, err = store.pool.Exec(t.Context(), "UPDATE contracts SET state = $1", sqlContractState(contracts.ContractStateRejected))
	if err != nil {
		t.Fatal(err)
	}
	assertUnhealthySlabs(2)
	resetNextRepairAttempt(t, store)

	// set the state back to active
	_, err = store.pool.Exec(t.Context(), "UPDATE contracts SET state = $1", sqlContractState(contracts.ContractStateActive))
	if err != nil {
		t.Fatal(err)
	}

	// remove a sector from its host - the unhealthy slab should be back
	_, err = store.pool.Exec(t.Context(), "UPDATE sectors SET host_id = NULL, contract_sectors_map_id = NULL WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}

	// assert slab1 is unhealthy
	unhealthy = assertUnhealthySlabs(1)
	if unhealthy[0] != slabID1 {
		t.Fatalf("expected slab ID %v, got %v", slabID1, unhealthy[0])
	}
	resetNextRepairAttempt(t, store)

	// add the sector back - the unhealthy slab should be gone
	_, err = store.pool.Exec(t.Context(), "UPDATE sectors SET host_id = 1, contract_sectors_map_id = NULL WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	assertUnhealthySlabs(0)

	// recalculate sector stats
	_, err = store.pool.Exec(t.Context(), `
		UPDATE stats SET stat_value = (
			SELECT COUNT(id)
			FROM sectors
			WHERE host_id IS NOT NULL AND contract_sectors_map_id IS NOT NULL
		) WHERE stat_name = $1`, statPinnedSectors)
	if err != nil {
		t.Fatal(err)
	}

	// prune expired contract
	err = store.PruneContractSectorsMap(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	var count int
	if err := store.pool.QueryRow(t.Context(), "SELECT COUNT(*) FROM contract_sectors_map").Scan(&count); err != nil {
		t.Fatal(err)
	} else if count != 0 {
		t.Fatalf("expected 0 contract sectors map rows, got %d", count)
	}

	// pruning detaches the pruned sectors from their host, so both slabs are
	// now reported as needing repair
	assertUnhealthySlabs(2)
	resetNextRepairAttempt(t, store)

	// re-attach the sectors to a host without pinning them to a contract. They
	// are then considered uploaded to a host but not yet pinned, which is
	// healthy.
	_, err = store.pool.Exec(t.Context(), "UPDATE sectors SET host_id = 1 WHERE host_id IS NULL")
	if err != nil {
		t.Fatal(err)
	}
	assertUnhealthySlabs(0)

	// add ten hosts, each with their own contract
	hks := make([]types.PublicKey, 10)
	fcids := make([]types.FileContractID, 10)
	for i := range hks {
		hks[i] = store.addTestHost(t)
		fcids[i] = store.addTestContract(t, hks[i])
	}

	// pin a third slab whose ten sectors span all ten contracts
	slabID3 := store.pinTestSlab(t, account, 1, hks)

	// pin its sectors so they have a contract mapping
	_, err = store.pool.Exec(t.Context(), `
		UPDATE sectors
		SET contract_sectors_map_id = csm.id
		FROM contract_sectors_map csm
		JOIN contracts c ON c.contract_id = csm.contract_id
		WHERE sectors.host_id = c.host_id`)
	if err != nil {
		t.Fatal(err)
	}
	resetNextRepairAttempt(t, store)

	// assert no unhealthy slabs
	assertUnhealthySlabs(0)

	// mark exactly one of the ten contracts bad
	_, err = store.pool.Exec(t.Context(), "UPDATE contracts SET good = FALSE WHERE contract_id = $1", sqlHash256(fcids[3]))
	if err != nil {
		t.Fatal(err)
	}

	// the slab should be flagged unhealthy even though nine of ten sectors are healthy
	unhealthy = assertUnhealthySlabs(1)
	if unhealthy[0] != slabID3 {
		t.Fatalf("expected slab ID %v, got %v", slabID3, unhealthy[0])
	}

	// make all contracts good again
	_, err = store.pool.Exec(t.Context(), "UPDATE contracts SET good = TRUE")
	if err != nil {
		t.Fatal(err)
	}

	// pick a host and contract sectors map pair belonging to the same contract
	var hostID, csmID int64
	err = store.pool.QueryRow(t.Context(), `
		SELECT c.host_id, csm.id
		FROM contract_sectors_map csm
		JOIN contracts c ON c.contract_id = csm.contract_id
		LIMIT 1`).Scan(&hostID, &csmID)
	if err != nil {
		t.Fatal(err)
	}

	// addPinnedSlabs bulk inserts one slab with one pinned sector per number
	// in the range
	addPinnedSlabs := func(from, to int) {
		t.Helper()

		_, err := store.pool.Exec(t.Context(), `
			WITH new_slabs AS (
				INSERT INTO slabs (digest, encryption_key, min_shards, next_repair_attempt)
				SELECT decode(lpad(to_hex(1000000 + g), 64, '0'), 'hex'), '\x01', 1, NOW() - INTERVAL '1 hour'
				FROM generate_series($1::int, $2::int) g
				RETURNING id
			), new_sectors AS (
				INSERT INTO sectors (sector_root, host_id, contract_sectors_map_id, next_integrity_check)
				SELECT decode(lpad(to_hex(2000000 + g), 64, '0'), 'hex'), $3, $4, NOW()
				FROM generate_series($1::int, $2::int) g
				RETURNING id
			), linked AS (
				INSERT INTO slab_sectors (slab_id, sector_id, slab_index)
				SELECT sl.id, sec.id, 0
				FROM (SELECT id, row_number() OVER (ORDER BY id) rn FROM new_slabs) sl
				JOIN (SELECT id, row_number() OVER (ORDER BY id) rn FROM new_sectors) sec ON sl.rn = sec.rn
			)
			INSERT INTO account_slabs (account_id, slab_id)
			SELECT (SELECT id FROM accounts WHERE public_key = $5), id FROM new_slabs`,
			from, to, hostID, csmID, sqlPublicKey(types.PublicKey(account)))
		if err != nil {
			t.Fatal(err)
		}
	}

	// bulk insert one pinned sector per slab on the picked contract, which
	// already holds one of the third slab's sectors
	addPinnedSlabs(1, bulkSlabs)

	// all sectors healthy
	assertUnhealthySlabs(0)

	// mark the picked contract bad, every bulk slab plus the third slab is now
	// unhealthy and the cursor must page through all of them
	_, err = store.pool.Exec(t.Context(), "UPDATE contracts SET good = FALSE WHERE host_id = $1", hostID)
	if err != nil {
		t.Fatal(err)
	}
	resetNextRepairAttempt(t, store)
	assertUnhealthySlabs(bulkSlabs + 1)

	// mark every contract bad. collecting again returns nothing since the first
	// bumped them
	_, err = store.pool.Exec(t.Context(), `UPDATE contracts SET good = FALSE`)
	if err != nil {
		t.Fatal(err)
	}
	resetNextRepairAttempt(t, store)
	unhealthy = collectUnhealthySlabs(t, store)
	if len(unhealthy) < bulkSlabs+1 {
		t.Fatalf("expected at least %d unhealthy slabs, got %d", bulkSlabs+1, len(unhealthy))
	} else if again := collectUnhealthySlabs(t, store); len(again) != 0 {
		t.Fatalf("expected 0 unhealthy slabs the second time, got %d", len(again))
	}

	// add lost sectors with no slab, the join to slab_sectors drops them
	_, err = store.pool.Exec(t.Context(), "UPDATE contracts SET good = TRUE")
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.pool.Exec(t.Context(), `
		INSERT INTO sectors (sector_root, host_id, contract_sectors_map_id, next_integrity_check)
		SELECT decode(lpad(to_hex(3000000 + g), 64, '0'), 'hex'), NULL, NULL, NOW()
		FROM generate_series(1, $1) g`, orphanLostSectors)
	if err != nil {
		t.Fatal(err)
	}
	resetNextRepairAttempt(t, store)
	assertUnhealthySlabs(0)

	// a lost sector that does belong to a slab is still found
	_, err = store.pool.Exec(t.Context(), `
		UPDATE sectors SET host_id = NULL, contract_sectors_map_id = NULL
		WHERE id = (SELECT sector_id FROM slab_sectors LIMIT 1)`)
	if err != nil {
		t.Fatal(err)
	}
	var want slabs.SlabID
	err = store.pool.QueryRow(t.Context(), `
		SELECT s.digest
		FROM slabs s
		JOIN slab_sectors ss ON ss.slab_id = s.id
		JOIN sectors sec ON sec.id = ss.sector_id
		WHERE sec.host_id IS NULL`).Scan((*sqlHash256)(&want))
	if err != nil {
		t.Fatal(err)
	}
	unhealthy = assertUnhealthySlabs(1)
	if unhealthy[0] != want {
		t.Fatalf("expected slab ID %v, got %v", want, unhealthy[0])
	}
}

// TestUnhealthySlabsConcurrent verifies that multiple processes walking
// UnhealthySlabs against the same database claim disjoint sets of slabs.
func TestUnhealthySlabsConcurrent(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	const numSlabs = 2000
	want := make(map[slabs.SlabID]struct{}, numSlabs)
	for i := range numSlabs {
		// mix 1-of-2 and 2-of-2 slabs
		want[store.pinTestSlab(t, account, uint(1+i%2), []types.PublicKey{hk, hk})] = struct{}{}
	}
	// pin every sector to the contract, mark it bad, and make all slabs
	// immediately eligible so the whole set is unhealthy at once.
	if _, err := store.pool.Exec(t.Context(), "UPDATE sectors SET contract_sectors_map_id = 1"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(t.Context(), "UPDATE contracts SET good = FALSE"); err != nil {
		t.Fatal(err)
	}
	resetNextRepairAttempt(t, store)

	// run several concurrent walkers, each advancing its own cursor.
	const workers = 8
	var mu sync.Mutex
	claimed := make(map[slabs.SlabID]int)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			var cursor int64
			for {
				batch, next, err := store.UnhealthySlabs(cursor, 10)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				for _, id := range batch {
					claimed[id]++
				}
				mu.Unlock()
				if next == 0 {
					return
				}
				cursor = next
			}
		})
	}
	wg.Wait()

	// every unhealthy slab claimed exactly once, by exactly one walker
	for id, n := range claimed {
		if n != 1 {
			t.Fatalf("slab %v claimed %d times, want exactly 1", id, n)
		}
		if _, ok := want[id]; !ok {
			t.Fatalf("claimed unexpected slab %v", id)
		}
	}
	if len(claimed) != numSlabs {
		t.Fatalf("claimed %d distinct slabs, want %d", len(claimed), numSlabs)
	}
}

func TestMarkSectorsUnpinnable(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	assertUnpinnableSectors := func(expected uint64) {
		t.Helper()
		var got uint64
		err := store.pool.QueryRow(t.Context(), sqlStatSelect(statUnpinnableSectors)).Scan(&got)
		if err != nil {
			t.Fatal(err)
		} else if got != expected {
			t.Fatalf("expected %d unpinnable sectors, got %d", expected, got)
		}
	}

	// add account
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add host with a contract
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// pin a slab to add a few sectors to the database
	root1 := frand.Entropy256()
	root2 := frand.Entropy256()
	root3 := frand.Entropy256()
	_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		EncryptionKey: [32]byte{},
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{
				Root:    root1,
				HostKey: hk,
			},
			{
				Root:    root2,
				HostKey: hk,
			},
			{
				Root:    root3,
				HostKey: hk,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// assert initial count
	assertUnpinnableSectors(0)

	// make sure some time passes since the default time that is set when the
	// slab is pinned
	time.Sleep(100 * time.Millisecond)

	// after pinning, no slab should be unhealthy since their sectors aren't
	// pinned to contracts yet.
	unhealthyIDs := collectUnhealthySlabs(t, store)
	if len(unhealthyIDs) != 0 {
		t.Fatalf("expected 0 unhealthy slabs, got %d", len(unhealthyIDs))
	}

	// set the uploaded timestamp to past the threshold pruning threshold date
	// of 3 days and set consecutive_failed_checks to a non-zero value
	_, err = store.pool.Exec(t.Context(), "UPDATE sectors SET uploaded_at = NOW() - Interval '4 days', consecutive_failed_checks = 5 WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}

	// we should still have no unhealthy slabs because the host_id has not been
	// set to null yet
	unhealthyIDs = collectUnhealthySlabs(t, store)
	if len(unhealthyIDs) != 0 {
		t.Fatalf("expected 0 unhealthy slabs, got %d", len(unhealthyIDs))
	}

	assertUnpinnableSectors(0)

	if err := store.MarkSectorsUnpinnable(time.Now().Add(-3 * 24 * time.Hour)); err != nil {
		t.Fatal(err)
	}

	// assert consecutive_failed_checks was reset to 0
	var consecutiveFailedChecks int
	err = store.pool.QueryRow(t.Context(), "SELECT consecutive_failed_checks FROM sectors WHERE id = 1").Scan(&consecutiveFailedChecks)
	if err != nil {
		t.Fatal(err)
	} else if consecutiveFailedChecks != 0 {
		t.Fatalf("expected consecutive_failed_checks to be 0, got %d", consecutiveFailedChecks)
	}

	// sector should have had host_id nulled out due to MarkSectorsUnpinnable
	// and should now be unhealthy
	unhealthyIDs = collectUnhealthySlabs(t, store)
	if len(unhealthyIDs) != 1 {
		t.Fatalf("expected 1 unhealthy slabs, got %d", len(unhealthyIDs))
	}

	assertUnpinnableSectors(1)
}

func TestUnpinnedSectors(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// create host with account and contract
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// create 4 sectors
	_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{
				HostKey: hk,
				Root:    types.Hash256{1},
			},
			{
				HostKey: hk,
				Root:    types.Hash256{2},
			},
			{
				HostKey: hk,
				Root:    types.Hash256{3},
			},
			{
				HostKey: hk,
				Root:    types.Hash256{4},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// helper to update sector's pinned state
	updateSector := func(sid int64, hostID, contractID *int64, uploadedAt time.Time) {
		t.Helper()
		res, err := store.pool.Exec(t.Context(), `UPDATE sectors SET contract_sectors_map_id=$1, host_id=$2, uploaded_at=$3 WHERE id=$4`, contractID, hostID, uploadedAt, sid)
		if err != nil {
			t.Fatal(err)
		} else if res.RowsAffected() != 1 {
			t.Fatal("no rows updated")
		}
	}

	// prepare sectors
	one := int64(1)
	now := time.Now().Round(time.Microsecond)
	updateSector(1, &one, &one, now)                // has host and is pinned to contract
	updateSector(2, &one, nil, now)                 // has host but is not pinned to contract
	updateSector(3, nil, nil, now)                  // has neither host nor is it pinned
	updateSector(4, &one, nil, now.Add(-time.Hour)) // also not pinned but older than 2

	// check unpinned sectors
	unpinned, err := store.UnpinnedSectors(hk, 100)
	if err != nil {
		t.Fatal(err)
	} else if len(unpinned) != 2 {
		t.Fatalf("expected 2 unpinned sector, got %d", len(unpinned))
	} else if unpinned[0] != (types.Hash256{4}) {
		t.Fatalf("expected root %v, got %v", types.Hash256{4}, unpinned[0])
	} else if unpinned[1] != (types.Hash256{2}) {
		t.Fatalf("expected root %v, got %v", types.Hash256{2}, unpinned[1])
	}

	// again with lower limit
	unpinned, err = store.UnpinnedSectors(hk, 1)
	if err != nil {
		t.Fatal(err)
	} else if len(unpinned) != 1 {
		t.Fatalf("expected 1 unpinned sector, got %d", len(unpinned))
	} else if unpinned[0] != (types.Hash256{4}) {
		t.Fatalf("expected root %v, got %v", types.Hash256{4}, unpinned[0])
	}
}

// BenchmarkSlabs benchmarks Slabs and PinSlabs in various batch sizes. The
// results are expressed in time per operation as well as equivalent
// upload/download throughput.
func BenchmarkSlabs(b *testing.B) {
	store := initPostgres(b, zap.NewNop())
	account := proto.Account{1}

	store.addTestAccount(b, types.PublicKey(account))

	// 30 hosts to simulate default redundancy
	var hks []types.PublicKey
	for i := byte(0); i < 30; i++ {
		hk := store.addTestHost(b, types.PublicKey{i + 1})
		hks = append(hks, hk)
		store.addTestContract(b, hk)
	}
	// add 500 other hosts to reflect mainnet
	for range 500 {
		store.addTestHost(b)
	}

	// helper to create slabs
	newSlab := func() slabs.SlabPinParams {
		var sectors []slabs.PinnedSector
		for i := range hks {
			sectors = append(sectors, slabs.PinnedSector{
				Root:    frand.Entropy256(),
				HostKey: hks[i],
			})
		}
		slab := slabs.SlabPinParams{
			EncryptionKey: frand.Entropy256(),
			MinShards:     1,
			Sectors:       sectors,
		}
		return slab
	}

	const dbBaseSize = 1 << 40         // 1TiB of sectors
	const slabSize = 40 * int64(1<<20) // 40MiB

	// prepare base db
	var initialSlabIDs []slabs.SlabID
	for range dbBaseSize / slabSize {
		slabIDs, err := store.PinSlabs(account, time.Time{}, newSlab())
		if err != nil {
			b.Fatal(err)
		}
		initialSlabIDs = append(initialSlabIDs, slabIDs[0])
	}

	runSlabsBenchmark := func(b *testing.B, nSlabs int) {
		b.SetBytes(slabSize)
		b.ResetTimer()
		for b.Loop() {
			b.StopTimer()
			frand.Shuffle(len(initialSlabIDs), func(i, j int) {
				initialSlabIDs[i], initialSlabIDs[j] = initialSlabIDs[j], initialSlabIDs[i]
			})
			slabIDs := initialSlabIDs[:nSlabs]
			b.StartTimer()

			_, err := store.Slabs(proto.Account{1}, slabIDs)
			if err != nil {
				b.Fatal(err)
			}
		}
	}

	// insert 40MiB of slab data
	b.Run("PinSlab", func(b *testing.B) {
		b.SetBytes(slabSize)
		b.ResetTimer()
		for b.Loop() {
			_, err := store.PinSlabs(proto.Account{1}, time.Time{}, newSlab())
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	// insert in parallel
	b.Run("PinSlab_parallel", func(b *testing.B) {
		b.SetBytes(slabSize)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, err := store.PinSlabs(proto.Account{1}, time.Time{}, newSlab())
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	b.Run("Slab", func(b *testing.B) {
		ids, err := store.PinSlabs(proto.Account{1}, time.Time{}, newSlab())
		if err != nil {
			b.Fatal(err)
		}

		b.SetBytes(slabSize)
		b.ResetTimer()
		for b.Loop() {
			_, err := store.Slab(ids[0])
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("PinnedSlab", func(b *testing.B) {
		ids, err := store.PinSlabs(proto.Account{1}, time.Time{}, newSlab())
		if err != nil {
			b.Fatal(err)
		}

		b.SetBytes(slabSize)
		b.ResetTimer()
		for b.Loop() {
			_, err := store.PinnedSlab(account, ids[0])
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	// fetch 40MiB of data at a time
	b.Run("Slabs-40MiB", func(b *testing.B) {
		runSlabsBenchmark(b, 1)
	})

	// fetch 400MiB of data at a time
	b.Run("Slabs-400MiB", func(b *testing.B) {
		runSlabsBenchmark(b, 10)
	})

	// fetch 4GiB of data at a time
	b.Run("Slabs-4GiB", func(b *testing.B) {
		runSlabsBenchmark(b, 100)
	})

	// fetch SlabIDs for account at random offsets
	b.Run("SlabIDs", func(b *testing.B) {
		for b.Loop() {
			offset := frand.Intn(len(initialSlabIDs) - 1000)
			ids, err := store.SlabIDs(proto.Account{1}, offset, 1000)
			if err != nil {
				b.Fatal(err)
			} else if len(ids) != 1000 {
				b.Fatalf("expected 1000 slab IDs, got %d", len(ids))
			}
		}
	})
}

// BenchmarkUnpinnedSectors benchmarks UnpinnedSectors in various batch sizes.
func BenchmarkUnpinnedSectors(b *testing.B) {
	store := initPostgres(b, zap.NewNop())

	// create account, host and contract
	account := proto.Account{1}
	store.addTestAccount(b, types.PublicKey(account))
	hk := store.addTestHost(b)
	store.addTestContract(b, hk)

	// prepare base db
	const (
		dbBaseSize = 1 << 40 // 1TiB of sectors
		nSectors   = dbBaseSize / proto.SectorSize
	)

	// insert sectors in batches
	for remainingSectors := nSectors; remainingSectors > 0; {
		batchSize := min(remainingSectors, 10000)
		remainingSectors -= batchSize
		var sectors []slabs.PinnedSector
		for range batchSize {
			sectors = append(sectors, slabs.PinnedSector{
				Root:    frand.Entropy256(),
				HostKey: hk,
			})
		}
		_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
			MinShards:     1,
			EncryptionKey: frand.Entropy256(),
			Sectors:       sectors,
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	// randomize the uploaded_at time for all sectors
	_, err := store.pool.Exec(b.Context(), `UPDATE sectors SET uploaded_at = NOW() - interval '1 week' * random()`)
	if err != nil {
		b.Fatal(err)
	}

	// define a helper to unpin all sectors between runs
	unpinSectors := func() {
		b.Helper()
		_, err := store.pool.Exec(b.Context(), `UPDATE sectors SET contract_sectors_map_id = NULL`)
		if err != nil {
			b.Fatal(err)
		}

		// recalculate sector stats
		_, err = store.pool.Exec(b.Context(), `
			UPDATE stats SET stat_value = (
				SELECT COUNT(id)
				FROM sectors
				WHERE host_id IS NOT NULL AND contract_sectors_map_id IS NULL
			) WHERE stat_name = $1`, statUnpinnedSectors)
		if err != nil {
			b.Fatal(err)
		}

		// recalculate host unpinned sectors
		_, err = store.pool.Exec(b.Context(), `
			UPDATE hosts h
			SET unpinned_sectors = COALESCE((
				SELECT COUNT(*)
				FROM sectors s
				WHERE s.host_id = h.id AND s.contract_sectors_map_id IS NULL
			), 0)`)
		if err != nil {
			b.Fatal(err)
		}
	}

	// run benchmark for various batch sizes
	for _, batchSize := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprint(batchSize), func(b *testing.B) {
			unpinSectors()
			b.SetBytes(int64(batchSize) * proto.SectorSize)
			b.ResetTimer()

			for b.Loop() {
				// fetch unpinned sectors
				unpinned, err := store.UnpinnedSectors(hk, batchSize)
				if err != nil {
					b.Fatal(err)
				}

				// check if unpinned sectors are exhausted
				b.StopTimer()
				if len(unpinned) < batchSize {
					unpinSectors()
				}

				// pin sectors to ensure we fetch different ones next time
				err = store.PinSectors(types.FileContractID(hk), unpinned)
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
}

// BenchmarkSectorsForIntegrityCheck benchmarks SectorsForIntegrityCheck
func BenchmarkSectorsForIntegrityCheck(b *testing.B) {
	store := initPostgres(b, zap.NewNop())
	account := proto.Account{1}

	store.addTestAccount(b, types.PublicKey(account))

	// add a host
	hk := store.addTestHost(b)
	store.addTestContract(b, hk)

	// prepare base db
	const (
		dbBaseSize = 1 << 40 // 1TiB of sectors
		nSectors   = dbBaseSize / proto.SectorSize
	)

	// insert sectors in batches
	for remainingSectors := nSectors; remainingSectors > 0; {
		batchSize := min(remainingSectors, 10000)
		remainingSectors -= batchSize
		var sectors []slabs.PinnedSector
		for range batchSize {
			sectors = append(sectors, slabs.PinnedSector{
				Root:    frand.Entropy256(),
				HostKey: hk,
			})
		}
		if _, err := store.PinSlabs(account, time.Now().Add(time.Hour), slabs.SlabPinParams{
			MinShards:     1,
			EncryptionKey: frand.Entropy256(),
			Sectors:       sectors,
		}); err != nil {
			b.Fatal(err)
		}
	}

	// update next_integrity_check to random value in the past
	_, err := store.pool.Exec(b.Context(), `
		UPDATE sectors SET next_integrity_check = NOW() - interval '1 week' * random()
	`)
	if err != nil {
		b.Fatal(err)
	}

	for _, batchSize := range []int{10, 100, 1000} {
		b.Run(fmt.Sprint(batchSize), func(b *testing.B) {
			b.SetBytes(int64(batchSize) * proto.SectorSize)
			b.ResetTimer()

			for b.Loop() {
				batch, err := store.SectorsForIntegrityCheck(hk, batchSize)
				if err != nil {
					b.Fatal(err)
				} else if len(batch) != batchSize {
					b.Fatalf("no full batch was returned: %d", len(batch))
				}
			}
		})
	}
}

// BenchmarkPinSectors benchmarks PinSectors in various batch sizes.
func BenchmarkPinSectors(b *testing.B) {
	store := initPostgres(b, zap.NewNop())

	// create account, host and contract
	account := proto.Account{1}
	store.addTestAccount(b, types.PublicKey(account))
	hk := store.addTestHost(b)
	store.addTestContract(b, hk)

	// prepare base db
	const (
		dbBaseSize = 1 << 40 // 1TiB of sectors
		nSectors   = dbBaseSize / proto.SectorSize
	)

	// insert sectors in batches
	for remainingSectors := nSectors; remainingSectors > 0; {
		batchSize := min(remainingSectors, 10000)
		remainingSectors -= batchSize
		var sectors []slabs.PinnedSector
		for range batchSize {
			sectors = append(sectors, slabs.PinnedSector{
				Root:    frand.Entropy256(),
				HostKey: hk,
			})
		}
		_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
			MinShards:     1,
			EncryptionKey: frand.Entropy256(),
			Sectors:       sectors,
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	// helper to unpin all sectors
	unpinSectors := func() {
		b.Helper()
		_, err := store.pool.Exec(b.Context(), `
			UPDATE sectors
			SET contract_sectors_map_id = NULL,
			uploaded_at = NOW() - interval '1 week' * random()
			WHERE contract_sectors_map_id IS NOT NULL`)
		if err != nil {
			b.Fatal(err)
		}
	}

	// run benchmark for various batch sizes
	for _, batchSize := range []int{10, 100, 1000} {
		b.Run(fmt.Sprint(batchSize), func(b *testing.B) {
			unpinSectors()
			unpinnedSectors := nSectors
			b.SetBytes(int64(batchSize) * proto.SectorSize)
			b.ResetTimer()

			for b.Loop() {
				b.StopTimer()

				// make sure there are enough unpinned sectors left
				if unpinnedSectors < batchSize {
					// unpin all sectors to avoid running out
					unpinSectors()
					unpinnedSectors = nSectors
				}

				// fetch sectors to pin
				unpinned, err := store.UnpinnedSectors(hk, batchSize)
				if err != nil {
					b.Fatal(err)
				} else if len(unpinned) != batchSize {
					b.Fatalf("expected %d unpinned sector, got %d (%d unpinned)", batchSize, len(unpinned), unpinnedSectors)
				}
				unpinnedSectors -= batchSize

				// pin fetched sectors to fetch different ones next
				b.StartTimer()
				err = store.PinSectors(types.FileContractID(hk), unpinned)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkUnhealthySlabs benchmarks UnhealthySlabs
func BenchmarkUnhealthySlabs(b *testing.B) {
	store := initPostgres(b, zap.NewNop())

	account := proto.Account{1}
	store.addTestAccount(b, types.PublicKey(account))

	// 60 hosts, every slab lives on a random half of them so a bad host
	// hits some slabs but not all
	var hks []types.PublicKey
	for i := range byte(60) {
		hk := store.addTestHost(b, types.PublicKey{i + 1})
		store.addTestContract(b, hk, types.FileContractID(hk))
		hks = append(hks, hk)
	}

	// helper to create slabs
	hostSectors := make([][]types.Hash256, len(hks))
	newSlab := func() slabs.SlabPinParams {
		var sectors []slabs.PinnedSector
		for _, i := range frand.Perm(len(hks))[:30] {
			hostSectors[i] = append(hostSectors[i], frand.Entropy256())
			sectors = append(sectors, slabs.PinnedSector{
				Root:    hostSectors[i][len(hostSectors[i])-1],
				HostKey: hks[i],
			})
		}
		slab := slabs.SlabPinParams{
			EncryptionKey: frand.Entropy256(),
			MinShards:     1,
			Sectors:       sectors,
		}
		return slab
	}

	const (
		batchSize    = 100
		dbBaseSize   = 4 << 40      // 4TiB
		slabSize     = 40 * 1 << 20 // 40MiB
		pinBatchSize = 100
	)

	// prepare base db
	numSlabs := dbBaseSize / slabSize
	for i := 0; i < numSlabs; i += pinBatchSize {
		batch := make([]slabs.SlabPinParams, 0, pinBatchSize)
		for range min(pinBatchSize, numSlabs-i) {
			batch = append(batch, newSlab())
		}
		_, err := store.PinSlabs(account, time.Time{}, batch...)
		if err != nil {
			b.Fatal(err)
		}
	}

	// pin sectors
	for i, hk := range hks {
		err := store.PinSectors(types.FileContractID(hk), hostSectors[i])
		if err != nil {
			b.Fatal(err)
		}
	}

	// insert a bunch of contracts that marked bad and not referenced by any sectors,
	// we never delete old contracts in the database, so this mimics a realistic scenario
	// where we have many bad contracts that are not cleaned up yet
	if _, err := store.pool.Exec(b.Context(), `
		INSERT INTO contracts (host_id, contract_id, proof_height, expiration_height, state,
			contract_price, initial_allowance, miner_fee, total_collateral,
			used_collateral, remaining_allowance, raw_revision)
		SELECT (g % 60) + 1, decode(lpad(to_hex(10000000 + g), 64, '0'), 'hex'),
			1000000, 2000000, 3, 0, 0, 0, 0, 0, 0, '\x'::bytea
		FROM generate_series(1, 5000) g`); err != nil {
		b.Fatal(err)
	}

	// add a couple of lost sectors
	if _, err := store.pool.Exec(b.Context(), `
		UPDATE sectors SET host_id = NULL, contract_sectors_map_id = NULL
		WHERE id IN (SELECT id FROM sectors WHERE contract_sectors_map_id IS NOT NULL LIMIT 30)`); err != nil {
		b.Fatal(err)
	}

	// vacuumAnalyze is a helper to analyze tables and ensure the query planner has up-to-date statistics
	vacuumAnalyze := func() {
		b.Helper()
		for _, table := range []string{"slabs", "sectors", "contracts", "contract_sectors_map"} {
			if _, err := store.pool.Exec(b.Context(), `VACUUM (ANALYZE) `+table); err != nil {
				b.Fatal(err)
			}
		}
	}

	// define benchmarks with different scenarios
	benchmarks := []struct {
		name      string
		unhealthy bool
		setup     func()
	}{
		{
			// nothing to repair
			name: "healthy",
			setup: func() {
				if _, err := store.pool.Exec(b.Context(), `
					UPDATE slabs SET next_repair_attempt = NOW() + INTERVAL '1 hour'
					WHERE id IN (
						SELECT ss.slab_id
						FROM slab_sectors ss
						JOIN sectors sec ON sec.id = ss.sector_id
						WHERE sec.host_id IS NULL
					)`); err != nil {
					b.Fatal(err)
				}
			},
		},
		{
			// 1 bad host, ~2% of sectors and about half of all slabs affected
			name:      "host_blocked",
			unhealthy: true,
			setup: func() {
				if _, err := store.pool.Exec(b.Context(), `UPDATE contracts SET good = FALSE WHERE id = 1`); err != nil {
					b.Fatal(err)
				}
			},
		},
		{
			// 4 bad hosts and some lost sectors, ~7% of sectors and nearly all slabs affected
			name:      "contract_bad",
			unhealthy: true,
			setup: func() {
				if _, err := store.pool.Exec(b.Context(), `UPDATE contracts SET good = FALSE WHERE id IN (2, 3, 4, 5)`); err != nil {
					b.Fatal(err)
				}
				if _, err := store.pool.Exec(b.Context(), `UPDATE sectors SET host_id = NULL, contract_sectors_map_id = NULL WHERE id % 1000 = 0 AND contract_sectors_map_id IS NOT NULL`); err != nil {
					b.Fatal(err)
				}
			},
		},
		{
			// reset good contracts but add lots of sectors with no host
			name:      "sectors_lost",
			unhealthy: true,
			setup: func() {
				if _, err := store.pool.Exec(b.Context(), `UPDATE contracts SET good = TRUE`); err != nil {
					b.Fatal(err)
				}
				if _, err := store.pool.Exec(b.Context(), `UPDATE sectors SET host_id = NULL, contract_sectors_map_id = NULL WHERE id % 200 = 0 AND contract_sectors_map_id IS NOT NULL`); err != nil {
					b.Fatal(err)
				}
			},
		},
	}

	for _, bm := range benchmarks {
		resetNextRepairAttempt(b, store)
		bm.setup()
		vacuumAnalyze()

		b.Run(bm.name, func(b *testing.B) {
			var sanityCheck bool
			for b.Loop() {
				if bm.unhealthy {
					b.StopTimer()
					resetNextRepairAttempt(b, store)
					b.StartTimer()
				}
				slabIDs, _, err := store.UnhealthySlabs(0, batchSize)
				if err != nil {
					b.Fatal(err)
				} else if !bm.unhealthy && len(slabIDs) != 0 {
					b.Fatalf("expected no unhealthy slabs, got %d", len(slabIDs))
				}
				sanityCheck = sanityCheck || len(slabIDs) > 0
			}
			if bm.unhealthy && !sanityCheck {
				b.Fatal("sanity check failed, no unhealthy slabs found")
			}
		})
	}
}

// BenchmarkUnpinSlab precreates slabs and benchmarks the performance of
// UnpinSlab. All slabs are referenced by the same account, every slab is only
// referenced once, that means that unpinning the slab will delete the
// reference, as well as the slab itself.
func BenchmarkUnpinSlab(b *testing.B) {
	store := initPostgres(b, zap.NewNop())

	// add account
	account := proto.Account{1}
	store.addTestAccount(b, types.PublicKey(account))

	// add host with one contract
	hk := store.addTestHost(b)
	store.addTestContract(b, hk)

	// prepare base db
	const (
		dbBaseSize = 1 << 40 // 1TiB of sectors
		nSlabs     = dbBaseSize / (30 * proto.SectorSize)
	)

	// insert slabs
	slabIDs := make([]slabs.SlabID, nSlabs)
	sectors := make([]slabs.PinnedSector, 30)
	for i := range nSlabs {
		for j := range 30 {
			sectors[j] = slabs.PinnedSector{
				Root:    frand.Entropy256(),
				HostKey: hk,
			}
		}
		pinnedIDs, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
			MinShards:     1,
			EncryptionKey: frand.Entropy256(),
			Sectors:       sectors,
		})
		if err != nil {
			b.Fatal(err)
		}
		slabIDs[i] = pinnedIDs[0]
	}

	var iter int
	for b.Loop() {
		rIdx := frand.Intn(len(slabIDs))
		if err := store.UnpinSlab(account, slabIDs[rIdx]); err != nil {
			b.Fatal(err)
		}

		slabIDs = slices.Delete(slabIDs, rIdx, rIdx+1)
		if len(slabIDs) == 0 {
			if iter < 100 {
				b.Fatalf("expected at least 100 iterations, got %d", iter) // sanity check
			}
			b.StopTimer()
			break // exhausted
		}
		iter++
	}
}

// BenchmarkRecordIntegrityChecks benchmarks RecordIntegrityCheck
func BenchmarkRecordIntegrityChecks(b *testing.B) {
	store := initPostgres(b, zap.NewNop())
	account := proto.Account{1}

	store.addTestAccount(b, types.PublicKey(account))

	// add a host
	hk := store.addTestHost(b)
	store.addTestContract(b, hk)

	// prepare base db
	const (
		dbBaseSize = 1 << 40 // 1TiB of sectors
		nSectors   = dbBaseSize / proto.SectorSize
	)

	// insert sectors in batches
	sectorRoots := make([]types.Hash256, 0, nSectors)
	for remainingSectors := nSectors; remainingSectors > 0; {
		batchSize := min(remainingSectors, 10000)
		remainingSectors -= batchSize
		var sectors []slabs.PinnedSector
		for range batchSize {
			root := frand.Entropy256()
			sectors = append(sectors, slabs.PinnedSector{
				Root:    root,
				HostKey: hk,
			})
			sectorRoots = append(sectorRoots, root)
		}
		if _, err := store.PinSlabs(account, time.Now().Add(time.Hour), slabs.SlabPinParams{
			MinShards:     1,
			EncryptionKey: frand.Entropy256(),
			Sectors:       sectors,
		}); err != nil {
			b.Fatal(err)
		}
	}

	for _, batchSize := range []int{10, 100, 1000} {
		b.Run(fmt.Sprint(batchSize), func(b *testing.B) {
			b.SetBytes(int64(batchSize) * proto.SectorSize)
			b.ResetTimer()

			for b.Loop() {
				b.StopTimer()
				frand.Shuffle(len(sectorRoots), func(i, j int) {
					sectorRoots[i], sectorRoots[j] = sectorRoots[j], sectorRoots[i]
				})
				batch := sectorRoots[:batchSize]
				success := frand.Intn(2) == 0
				b.StartTimer()

				err := store.RecordIntegrityCheck(success, time.Now(), hk, batch)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkMarkFailingSectorsLost benchmarks MarkFailingSectorsLost
func BenchmarkMarkFailingSectorsLost(b *testing.B) {
	store := initPostgres(b, zap.NewNop())
	account := proto.Account{1}

	store.addTestAccount(b, types.PublicKey(account))

	// add a host
	hk := store.addTestHost(b)
	store.addTestContract(b, hk)

	// prepare base db
	const (
		dbBaseSize = 1 << 40 // 1TiB of sectors
		nSectors   = dbBaseSize / proto.SectorSize
	)

	// insert sectors in batches
	for remainingSectors := nSectors; remainingSectors > 0; {
		batchSize := min(remainingSectors, 10000)
		remainingSectors -= batchSize
		var sectors []slabs.PinnedSector
		for range batchSize {
			root := frand.Entropy256()
			sectors = append(sectors, slabs.PinnedSector{
				Root:    root,
				HostKey: hk,
			})
		}
		if _, err := store.PinSlabs(account, time.Now().Add(time.Hour), slabs.SlabPinParams{
			MinShards:     1,
			EncryptionKey: frand.Entropy256(),
			Sectors:       sectors,
		}); err != nil {
			b.Fatal(err)
		}
	}

	// 10% of the sectors are bad
	reset := func() {
		b.Helper()
		_, err := store.pool.Exec(b.Context(), `UPDATE sectors SET consecutive_failed_checks = 1 WHERE consecutive_failed_checks = 0 AND id % 10 = 0`)
		if err != nil {
			b.Fatal(err)
		}
	}
	reset()

	for b.Loop() {
		b.SetBytes(proto.SectorSize * nSectors / 10)

		err := store.MarkFailingSectorsLost(hk, 1)
		if err != nil {
			b.Fatal(err)
		}

		// reset db
		b.StopTimer()
		reset()
		b.StartTimer()
	}
}

// BenchmarkMarkSectorsUnpinnable benchmarks MarkSectorsUnpinnable
func BenchmarkMarkSectorsUnpinnable(b *testing.B) {
	store := initPostgres(b, zap.NewNop())
	account := proto.Account{1}

	store.addTestAccount(b, types.PublicKey(account))

	// add a host
	hk := store.addTestHost(b)
	store.addTestContract(b, hk)

	// prepare base db
	const (
		dbBaseSize = 1 << 40 // 1TiB of sectors
		nSectors   = dbBaseSize / proto.SectorSize
	)

	// insert sectors in batches
	for remainingSectors := nSectors; remainingSectors > 0; {
		batchSize := min(remainingSectors, 10000)
		remainingSectors -= batchSize
		var sectors []slabs.PinnedSector
		for range batchSize {
			root := frand.Entropy256()
			sectors = append(sectors, slabs.PinnedSector{
				Root:    root,
				HostKey: hk,
			})
		}
		if _, err := store.PinSlabs(account, time.Now().Add(time.Hour), slabs.SlabPinParams{
			MinShards:     1,
			EncryptionKey: frand.Entropy256(),
			Sectors:       sectors,
		}); err != nil {
			b.Fatal(err)
		}
	}

	now := time.Now()
	const day = 24 * time.Hour
	reset := func(fraction int64) {
		b.Helper()
		_, err := store.pool.Exec(b.Context(), `UPDATE sectors SET host_id = 1, contract_sectors_map_id = NULL, uploaded_at = $1`, now)
		if err != nil {
			b.Fatal(err)
		}
		_, err = store.pool.Exec(b.Context(), `UPDATE sectors SET uploaded_at = $1 WHERE id % $2 = 0`, now.Add(-4*day), fraction)
		if err != nil {
			b.Fatal(err)
		}
		// recalculate sector stats
		if _, err := store.pool.Exec(b.Context(), `
		WITH counts AS (
			SELECT
				COUNT(*) FILTER (WHERE host_id IS NOT NULL AND contract_sectors_map_id IS NOT NULL)::bigint AS pinned,
				COUNT(*) FILTER (WHERE host_id IS NOT NULL AND contract_sectors_map_id IS NULL)::bigint     AS unpinned,
				COUNT(*) FILTER (WHERE host_id IS NULL     AND contract_sectors_map_id IS NULL)::bigint     AS unpinnable
			FROM sectors
		),
		updates(name, val) AS (
			SELECT $1, pinned FROM counts
			UNION ALL SELECT $2, unpinned FROM counts
			UNION ALL SELECT $3, unpinnable FROM counts
		)
		UPDATE stats s
		SET stat_value = u.val
		FROM updates u
		WHERE s.stat_name = u.name`, statPinnedSectors, statUnpinnedSectors, statUnpinnableSectors); err != nil {
			b.Fatal(err)
		}
		// recalculate host unpinned sectors
		if _, err := store.pool.Exec(b.Context(), `
		UPDATE hosts h
		SET unpinned_sectors = COALESCE((
			SELECT COUNT(*)
			FROM sectors s
			WHERE s.host_id = h.id AND s.contract_sectors_map_id IS NULL
		), 0)`); err != nil {
			b.Fatal(err)
		}
	}

	// 1/10 = 10%, 1/100 = 1%, 1/1000 = 0.1%
	for _, fraction := range []int64{10, 100, 1000} {
		reset(fraction)
		b.Run(fmt.Sprintf("%.3f%%", 1.0/float32(fraction)*100), func(b *testing.B) {
			for b.Loop() {
				b.SetBytes(proto.SectorSize * nSectors / fraction)
				err := store.MarkSectorsUnpinnable(now.Add(-3 * day))
				if err != nil {
					b.Fatal(err)
				}

				// reset db
				b.StopTimer()
				reset(fraction)
				b.StartTimer()
			}
		})
	}
}

func TestMarkSectorsLost(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add two hosts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)

	// add a contract for each host
	fcid1 := store.addTestContract(t, hk1)
	_ = store.addTestContract(t, hk2)

	// pin a slab that adds 2 sectors to each host
	root1 := frand.Entropy256()
	root2 := frand.Entropy256()
	root3 := frand.Entropy256()
	root4 := frand.Entropy256()
	_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		EncryptionKey: [32]byte{},
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{
				Root:    root1,
				HostKey: hk1,
			},
			{
				Root:    root2,
				HostKey: hk1,
			},
			{
				Root:    root3,
				HostKey: hk2,
			},
			{
				Root:    root4,
				HostKey: hk2,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	assertSectorStats := func(expectedPinned, expectedUnpinned, expectedUnpinnable int64) {
		t.Helper()
		var pinned, unpinned, unpinnable int64
		err := store.pool.QueryRow(t.Context(), sqlStatSelect(statPinnedSectors, statUnpinnedSectors, statUnpinnableSectors)).
			Scan(&pinned, &unpinned, &unpinnable)
		if err != nil {
			t.Fatal(err)
		}
		if pinned != expectedPinned || unpinned != expectedUnpinned || unpinnable != expectedUnpinnable {
			t.Fatalf("unexpected sector stats: pinned=%d (want %d) unpinned=%d (want %d) unpinnable=%d (want %d)", pinned, expectedPinned, unpinned, expectedUnpinned, unpinnable, expectedUnpinnable)
		}
	}

	assertSectorStats(0, 4, 0)

	if err := store.PinSectors(fcid1, []types.Hash256{root1, root2}); err != nil {
		t.Fatal(err)
	}
	assertSectorStats(2, 2, 0)

	assertSectorLost := func(root types.Hash256, lost bool) {
		t.Helper()
		var isLost bool
		err := store.pool.QueryRow(t.Context(), `SELECT host_id IS NULL FROM sectors WHERE sector_root = $1`, sqlHash256(root)).Scan(&isLost)
		if err != nil {
			t.Fatal(err)
		} else if isLost != lost {
			t.Fatalf("expected sector %x to be lost: %v, got %v", root, lost, isLost)
		}
	}

	assertLostSectors := func(hostKey types.PublicKey, numLost int) {
		t.Helper()
		var count int
		err := store.pool.QueryRow(t.Context(), `SELECT lost_sectors FROM hosts WHERE public_key = $1`, sqlHash256(hostKey)).Scan(&count)
		if err != nil {
			t.Fatal(err)
		} else if count != numLost {
			t.Fatalf("expected %d lost sectors for host %x, got %d", numLost, hostKey, count)
		}
	}

	markSectorLost := func(hk types.PublicKey, roots []types.Hash256) {
		t.Helper()
		if err := store.MarkSectorsLost(hk, roots); err != nil {
			t.Fatal(err)
		}
	}

	// check that no sectors are lost
	assertLostSectors(hk1, 0)
	assertLostSectors(hk2, 0)
	assertSectorLost(root1, false)
	assertSectorLost(root2, false)
	assertSectorLost(root3, false)
	assertSectorLost(root4, false)

	// mark sectors 1 to 3 lost
	markSectorLost(hk1, []types.Hash256{root1, root2})
	assertSectorStats(0, 2, 2)
	markSectorLost(hk2, []types.Hash256{root3})
	assertSectorStats(0, 1, 3)

	assertLostSectors(hk1, 2)
	assertLostSectors(hk2, 1)
	assertSectorLost(root1, true)
	assertSectorLost(root2, true)
	assertSectorLost(root3, true)
	assertSectorLost(root4, false)

	// mark last sector lost as well
	markSectorLost(hk2, []types.Hash256{root4})
	assertSectorStats(0, 0, 4)

	assertLostSectors(hk1, 2)
	assertLostSectors(hk2, 2)
	assertSectorLost(root1, true)
	assertSectorLost(root2, true)
	assertSectorLost(root3, true)
	assertSectorLost(root4, true)
}

func TestMarkSectorsLostProofHeightCutoff(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add a host with a contract, the test revision has a proof height of 600
	hk := store.addTestHost(t)
	fcid := store.addTestContract(t, hk)

	// pin a slab that adds 3 sectors to the host
	rootPinned1 := frand.Entropy256()
	rootPinned2 := frand.Entropy256()
	rootUnpinned := frand.Entropy256()
	_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		EncryptionKey: [32]byte{},
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{
				Root:    rootPinned1,
				HostKey: hk,
			},
			{
				Root:    rootPinned2,
				HostKey: hk,
			},
			{
				Root:    rootUnpinned,
				HostKey: hk,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// pin the first two sectors to the contract, the third remains unpinned
	if err := store.PinSectors(fcid, []types.Hash256{rootPinned1, rootPinned2}); err != nil {
		t.Fatal(err)
	}

	// a sector pinned to a contract that has not reached its proof height
	// counts against the host when the host reports it lost
	setScannedHeight(t, store, 599)
	if err := store.MarkSectorsLost(hk, []types.Hash256{rootPinned1}); err != nil {
		t.Fatal(err)
	}
	assertSectorLost(t, store, rootPinned1)
	assertHostLostSectors(t, store, hk, 1)
	assertLostSectorStats(t, store, 1, 1)

	// once the contract reached its proof height the host might have submitted
	// a proof and legitimately deleted the data, so the sector is unlinked but
	// doesn't count against the host or the global lost sectors stat
	setScannedHeight(t, store, 600)
	if err := store.MarkSectorsLost(hk, []types.Hash256{rootPinned2}); err != nil {
		t.Fatal(err)
	}
	assertSectorLost(t, store, rootPinned2)
	assertHostLostSectors(t, store, hk, 1)
	assertLostSectorStats(t, store, 2, 1)

	// an unpinned sector counts against the host since the host is expected to
	// retain it until it is either pinned or given up on and detached by
	// MarkSectorsUnpinnable
	if err := store.MarkSectorsLost(hk, []types.Hash256{rootUnpinned}); err != nil {
		t.Fatal(err)
	}
	assertSectorLost(t, store, rootUnpinned)
	assertHostLostSectors(t, store, hk, 2)
	assertLostSectorStats(t, store, 3, 2)
}

func TestMarkFailingSectorsLostProofHeightCutoff(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add a host with a contract, the test revision has a proof height of 600
	hk := store.addTestHost(t)
	fcid := store.addTestContract(t, hk)

	// pin a slab that adds 3 sectors to the host
	rootPinned1 := frand.Entropy256()
	rootPinned2 := frand.Entropy256()
	rootUnpinned := frand.Entropy256()
	_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		EncryptionKey: [32]byte{},
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{
				Root:    rootPinned1,
				HostKey: hk,
			},
			{
				Root:    rootPinned2,
				HostKey: hk,
			},
			{
				Root:    rootUnpinned,
				HostKey: hk,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// pin the first two sectors to the contract, the third remains unpinned
	if err := store.PinSectors(fcid, []types.Hash256{rootPinned1, rootPinned2}); err != nil {
		t.Fatal(err)
	}

	record := func(roots ...types.Hash256) {
		t.Helper()
		if err := store.RecordIntegrityCheck(false, time.Now(), hk, roots); err != nil {
			t.Fatal(err)
		}
	}

	// fail the integrity check twice for a pinned and an unpinned sector; the
	// sector pinned to a contract that has not reached its proof height counts
	// against the host, as does the unpinned sector
	setScannedHeight(t, store, 599)
	record(rootPinned1, rootUnpinned)
	record(rootPinned1, rootUnpinned)
	if err := store.MarkFailingSectorsLost(hk, 2); err != nil {
		t.Fatal(err)
	}
	assertSectorLost(t, store, rootPinned1)
	assertSectorLost(t, store, rootUnpinned)
	assertHostLostSectors(t, store, hk, 2)
	assertLostSectorStats(t, store, 2, 2)

	// once the contract reached its proof height, a failing sector is unlinked
	// but doesn't count against the host or the global lost sectors stat
	setScannedHeight(t, store, 600)
	record(rootPinned2)
	record(rootPinned2)
	if err := store.MarkFailingSectorsLost(hk, 2); err != nil {
		t.Fatal(err)
	}
	assertSectorLost(t, store, rootPinned2)
	assertHostLostSectors(t, store, hk, 2)
	assertLostSectorStats(t, store, 3, 2)
}

// BenchmarkMarkSectorsLost benchmarks MarkSectorsLost in various batch sizes.
func BenchmarkMarkSectorsLost(b *testing.B) {
	store := initPostgres(b, zap.NewNop())

	// create account, host and contract
	account := proto.Account{1}
	store.addTestAccount(b, types.PublicKey(account))
	hk := store.addTestHost(b)
	store.addTestContract(b, hk)

	// prepare base db
	const (
		dbBaseSize = 1 << 40 // 1TiB of sectors
		nSectors   = dbBaseSize / proto.SectorSize
	)

	// insert sectors in batches
	for remainingSectors := nSectors; remainingSectors > 0; {
		batchSize := min(remainingSectors, 10000)
		remainingSectors -= batchSize
		var sectors []slabs.PinnedSector
		for range batchSize {
			sectors = append(sectors, slabs.PinnedSector{
				Root:    frand.Entropy256(),
				HostKey: hk,
			})
		}
		_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
			MinShards:     1,
			EncryptionKey: frand.Entropy256(),
			Sectors:       sectors,
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	// helper to mark sectors "unlost".
	markNotLost := func() {
		b.Helper()
		_, err := store.pool.Exec(b.Context(), `
			UPDATE sectors
			SET contract_sectors_map_id = 1, host_id = 1
			WHERE contract_sectors_map_id IS NULL AND host_id IS NULL
		`)
		if err != nil {
			b.Fatal(err)
		}

		// recalculate sector stats
		_, err = store.pool.Exec(b.Context(), `
		UPDATE stats SET stat_value = (
			SELECT COUNT(id)
			FROM sectors
			WHERE host_id IS NOT NULL AND contract_sectors_map_id IS NOT NULL
		) WHERE stat_name = $1`, statPinnedSectors)
		if err != nil {
			b.Fatal(err)
		}
	}

	// helper to find sectors to mark as lost
	sectorsToMark := func(batchSize int) []types.Hash256 {
		b.Helper()
		rows, err := store.pool.Query(b.Context(), `
			SELECT sector_root
			FROM sectors
			WHERE host_id IS NOT NULL
			LIMIT $1
		`, batchSize)
		if err != nil {
			b.Fatal(err)
		}
		defer rows.Close()
		var roots []types.Hash256
		for rows.Next() {
			var root types.Hash256
			if err := rows.Scan((*sqlHash256)(&root)); err != nil {
				b.Fatal(err)
			}
			roots = append(roots, root)
		}
		if err := rows.Err(); err != nil {
			b.Fatal(err)
		}
		return roots
	}

	// run benchmark for various batch sizes
	for _, batchSize := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprint(batchSize), func(b *testing.B) {
			markNotLost()
			goodSectors := nSectors
			b.SetBytes(int64(batchSize) * proto.SectorSize)
			b.ResetTimer()

			for b.Loop() {
				b.StopTimer()
				toMark := sectorsToMark(batchSize)
				if len(toMark) != batchSize {
					b.Fatalf("expected %d sectors to mark, got %d", batchSize, len(toMark))
				}
				goodSectors -= batchSize
				b.StartTimer()

				if goodSectors < batchSize {
					// reset all sectors to avoid running out
					b.StopTimer()
					markNotLost()
					goodSectors = nSectors
					b.StartTimer()
				} else {
					// pin fetched sectors to fetch different ones next
					err := store.MarkSectorsLost(hk, toMark)
					if err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

// BenchmarkMigrateSector benchmarks MigrateSector.
func BenchmarkMigrateSector(b *testing.B) {
	store := initPostgres(b, zap.NewNop())

	// create account, host and contract
	account := proto.Account{1}
	store.addTestAccount(b, types.PublicKey(account))

	// add 100 hosts and contracts
	var hks []types.PublicKey
	for range 100 {
		hk := store.addTestHost(b)
		store.addTestContract(b, hk)
		hks = append(hks, hk)
	}

	// prepare base db
	const (
		dbBaseSize = 1 << 40 // 1TiB of sectors
		nSectors   = dbBaseSize / proto.SectorSize
	)

	// insert sectors in batches
	hostIdx := 0
	var roots []types.Hash256
	rootsByContract := make(map[types.FileContractID][]types.Hash256)
	for remainingSectors := nSectors; remainingSectors > 0; {
		batchSize := min(remainingSectors, 10000)
		remainingSectors -= batchSize
		var sectors []slabs.PinnedSector
		for range batchSize {
			hk := hks[hostIdx]
			root := frand.Entropy256()
			sectors = append(sectors, slabs.PinnedSector{
				Root:    root,
				HostKey: hks[hostIdx],
			})
			rootsByContract[types.FileContractID(hk)] = append(rootsByContract[types.FileContractID(hk)], root)
			roots = append(roots, root)
			hostIdx = (hostIdx + 1) % len(hks)
		}

		// pin slab
		_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
			MinShards:     1,
			EncryptionKey: frand.Entropy256(),
			Sectors:       sectors,
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	// pin all sectors to contracts
	for contractID, roots := range rootsByContract {
		err := store.PinSectors(contractID, roots)
		if err != nil {
			b.Fatal(err)
		}
	}

	b.SetBytes(proto.SectorSize)
	for b.Loop() {
		// migrate random sector to random host
		root := roots[frand.Intn(len(roots))]
		hostKey := hks[frand.Intn(len(hks))]
		_, err := store.MigrateSector(root, hostKey)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRecordSlabMigrated benchmarks RecordSlabMigrated.
func BenchmarkRecordSlabMigrated(b *testing.B) {
	const (
		numAccounts       = 1000
		objectsPerAccount = 1000
		flushEvery        = 50
	)

	store := initPostgres(b, zap.NewNop())

	connectKey, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
		Key:         "benchmark-connect-key",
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

	sampleSlabDigests := make([]slabs.SlabID, 0, numAccounts*objectsPerAccount)

	flush := func(batch *pgx.Batch) {
		b.Helper()
		if err := store.pool.SendBatch(b.Context(), batch).Close(); err != nil {
			b.Fatal(err)
		}
	}

	batch := &pgx.Batch{}
	accountID, objectID, slabID := 0, 0, 0
	for range numAccounts {
		ak := types.GeneratePrivateKey().PublicKey()
		batch.Queue(`INSERT INTO accounts(public_key, connect_key_id, max_pinned_data) VALUES ($1, $2, 1000000000000)`, sqlPublicKey(ak), connectKeyID)
		accountID++

		for range objectsPerAccount {
			objectKey := frand.Entropy256()
			slabDigest := slabs.SlabID(frand.Entropy256())

			batch.Queue(`INSERT INTO objects(object_key, account_id, encrypted_data_key, encrypted_meta_key, data_signature, meta_signature, size) VALUES ($1, $2, $3, $4, $5, $6, 0)`,
				sqlHash256(objectKey), accountID, frand.Bytes(72), frand.Bytes(72), frand.Bytes(64), frand.Bytes(64))
			objectID++

			batch.Queue(`INSERT INTO object_events(object_key, account_id, was_deleted) VALUES ($1, $2, FALSE)`, sqlHash256(objectKey), accountID)

			batch.Queue(`INSERT INTO slabs(digest, encryption_key, min_shards) VALUES ($1, $2, 1)`, sqlHash256(slabDigest), sqlHash256(frand.Entropy256()))
			slabID++

			batch.Queue(`INSERT INTO account_slabs(account_id, slab_id) VALUES ($1, $2)`, accountID, slabID)
			batch.Queue(`INSERT INTO object_slabs(object_id, slab_digest, slab_index, slab_offset, slab_length) VALUES ($1, $2, 0, 0, 0)`, objectID, sqlHash256(slabDigest))

			sampleSlabDigests = append(sampleSlabDigests, slabDigest)
		}

		if accountID%flushEvery == 0 {
			flush(batch)
			batch = &pgx.Batch{}
		}
	}
	if batch.Len() > 0 {
		flush(batch)
	}

	if _, err := store.pool.Exec(b.Context(), `VACUUM FULL ANALYZE;`); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for b.Loop() {
		digest := sampleSlabDigests[frand.Intn(len(sampleSlabDigests))]
		if err := store.RecordSlabMigrated(digest); err != nil {
			b.Fatal(err)
		}
	}
}

func (s *Store) pinTestSlab(t testing.TB, account proto.Account, minShards uint, hks []types.PublicKey) slabs.SlabID {
	params := slabs.SlabPinParams{
		EncryptionKey: [32]byte(types.GeneratePrivateKey()),
		MinShards:     minShards,
		Sectors:       make([]slabs.PinnedSector, len(hks)),
	}

	for i, hk := range hks {
		params.Sectors[i] = slabs.PinnedSector{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}
	}
	slabIDs, err := s.PinSlabs(account, time.Time{}, params)
	if err != nil {
		t.Fatal(err)
	}
	return slabIDs[0]
}

// assertSectorLost asserts that the sector with the given root is lost, i.e.
// detached from both its host and contract.
func assertSectorLost(t *testing.T, store *Store, root types.Hash256) {
	t.Helper()
	var isLost bool
	err := store.pool.QueryRow(t.Context(), `SELECT host_id IS NULL AND contract_sectors_map_id IS NULL FROM sectors WHERE sector_root = $1`, sqlHash256(root)).Scan(&isLost)
	if err != nil {
		t.Fatal(err)
	} else if !isLost {
		t.Fatalf("expected sector %x to be lost", root)
	}
}

// assertHostLostSectors asserts the lost_sectors counter of the given host.
func assertHostLostSectors(t *testing.T, store *Store, hk types.PublicKey, numLost int) {
	t.Helper()
	var count int
	err := store.pool.QueryRow(t.Context(), `SELECT lost_sectors FROM hosts WHERE public_key = $1`, sqlPublicKey(hk)).Scan(&count)
	if err != nil {
		t.Fatal(err)
	} else if count != numLost {
		t.Fatalf("expected %d lost sectors for host %x, got %d", numLost, hk, count)
	}
}

// assertLostSectorStats asserts the global unpinnable and lost sector stats.
// Every sector detached from its host becomes unpinnable, but only sectors the
// host was still expected to hold on to count as lost.
func assertLostSectorStats(t *testing.T, store *Store, unpinnable, lost int64) {
	t.Helper()
	stats, err := store.SectorStats()
	if err != nil {
		t.Fatal(err)
	} else if stats.Unpinnable != unpinnable {
		t.Fatalf("expected %d unpinnable sectors, got %d", unpinnable, stats.Unpinnable)
	} else if stats.Lost != lost {
		t.Fatalf("expected %d lost sectors, got %d", lost, stats.Lost)
	}
}

// setScannedHeight updates the global scanned height.
func setScannedHeight(t *testing.T, store *Store, height uint64) {
	t.Helper()
	if _, err := store.pool.Exec(t.Context(), `UPDATE global_settings SET scanned_height = $1`, height); err != nil {
		t.Fatal(err)
	}
}

// sectorUploadedAt returns the sector's uploaded_at timestamp.
func (s *Store) sectorUploadedAt(t testing.TB, root types.Hash256) (uploadedAt time.Time) {
	t.Helper()

	err := s.pool.QueryRow(t.Context(), `
		SELECT uploaded_at
		FROM sectors
		WHERE sector_root = $1
	`, sqlHash256(root)).Scan(&uploadedAt)
	if err != nil {
		t.Fatal(err)
	}
	return
}
