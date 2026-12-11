package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/geoip"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/slabs"
	"go.sia.tech/indexd/subscriber"
	"go.uber.org/zap/zaptest"
	"lukechampine.com/frand"
)

func TestObjectStats(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))
	owner := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(owner))
	key := store.addTestSpace(t, owner).PublicKey()
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	store.assertUnpublishedEvents(t, 0)
	obj := store.pinTestObject(t, owner, hk)
	store.assertUnpublishedEvents(t, 1)
	if err := store.PinSpaceObject(owner, key, obj.PinRequest()); err != nil {
		t.Fatal(err)
	}
	store.assertUnpublishedEvents(t, 2)
	store.publishEvents(t)
	store.assertUnpublishedEvents(t, 0)

	if err := store.DeleteSpaceObject(owner, key, obj.ID()); err != nil {
		t.Fatal(err)
	}
	store.assertUnpublishedEvents(t, 1)
	if err := store.PinObject(owner, obj.PinRequest()); err != nil {
		t.Fatal(err)
	}
	store.assertUnpublishedEvents(t, 2)
	store.publishEvents(t)
	store.assertUnpublishedEvents(t, 0)
}

func TestSectorStatsNumSlabs(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account and host
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// helper to create slabs
	newSlab := func(i byte) slabs.SlabPinParams {
		slab := slabs.SlabPinParams{
			EncryptionKey: [32]byte{i},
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
			},
		}
		return slab
	}

	assertStats := func(numSlabs int64) {
		t.Helper()
		stats, err := store.SectorStats()
		if err != nil {
			t.Fatal(err)
		} else if stats.Slabs != numSlabs {
			t.Fatalf("expected %d slabs, got %d", numSlabs, stats.Slabs)
		}
	}

	// we start with 0 slabs
	assertStats(0)

	// pin some slabs
	var pinned []slabs.SlabID
	for i := range byte(10) {
		slabIDs, err := store.PinSlabs(account, time.Now(), newSlab(i))
		if err != nil {
			t.Fatal(err)
		}
		pinned = append(pinned, slabIDs[0])
		assertStats(int64(len(pinned)))
	}

	// unpin them again
	for len(pinned) > 0 {
		slabID := pinned[0]
		if err := store.UnpinSlab(account, slabID); err != nil {
			t.Fatal(err)
		}
		store.pruneAllDeletedSlabs(t)
		pinned = pinned[1:]
		assertStats(int64(len(pinned)))
	}
}

func TestSlabRepairStats(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account and host
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	assertStats := func(unrecoverable, stuck int64) {
		t.Helper()
		stats, err := store.SectorStats()
		if err != nil {
			t.Fatal(err)
		} else if stats.UnrecoverableSlabs != unrecoverable {
			t.Fatalf("expected %d unrecoverable slabs, got %d", unrecoverable, stats.UnrecoverableSlabs)
		} else if stats.StuckSlabs != stuck {
			t.Fatalf("expected %d stuck slabs, got %d", stuck, stats.StuckSlabs)
		}
	}

	// a freshly pinned slab is neither stuck nor unrecoverable
	slabIDs := make([]slabs.SlabID, 3)
	for i := range slabIDs {
		slabIDs[i] = store.pinTestSlab(t, account, 1, []types.PublicKey{hk, hk})
	}
	assertStats(0, 0)

	// a single failed repair is not enough to count as stuck
	for _, slabID := range slabIDs[:2] {
		if err := store.MarkSlabRepaired(slabID, false); err != nil {
			t.Fatal(err)
		}
	}
	assertStats(0, 0)

	// a second one does
	for _, slabID := range slabIDs[:2] {
		if err := store.MarkSlabRepaired(slabID, false); err != nil {
			t.Fatal(err)
		}
	}
	assertStats(0, 2)

	// an unrecoverable slab isn't stuck, even with failed repairs on record
	if err := store.MarkSlabUnrecoverable(slabIDs[0], "shard root mismatch"); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 1)

	// a successful repair clears the stuck state
	if err := store.MarkSlabRepaired(slabIDs[1], true); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 0)

	// a slab can become unrecoverable without any failed repairs
	if err := store.MarkSlabUnrecoverable(slabIDs[2], "shard root mismatch"); err != nil {
		t.Fatal(err)
	}
	assertStats(2, 0)

	// deleting a slab drops it from the counts
	if err := store.UnpinSlab(account, slabIDs[2]); err != nil {
		t.Fatal(err)
	}
	store.pruneAllDeletedSlabs(t)
	assertStats(1, 0)
}

// TestSlabRecoveryStats asserts the repair stats track the recovery window.
func TestSlabRecoveryStats(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account, host, contract and slab
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)
	slab := newTestSlab(hk)
	id := store.pinTestSlabs(t, account, slab)[0]

	assertStats := func(unrecoverable, stuck int64) {
		t.Helper()
		stats, err := store.SectorStats()
		if err != nil {
			t.Fatal(err)
		} else if stats.UnrecoverableSlabs != unrecoverable {
			t.Fatalf("expected %d unrecoverable slabs, got %d", unrecoverable, stats.UnrecoverableSlabs)
		} else if stats.StuckSlabs != stuck {
			t.Fatalf("expected %d stuck slabs, got %d", stuck, stats.StuckSlabs)
		}
	}
	recordFailure := func() {
		t.Helper()
		if _, err := store.RecordFailedSlabRecovery(id, "shard recovery failed"); err != nil {
			t.Fatal(err)
		}
	}
	// loseAllSectors marks the slab's sectors lost so failed recoveries count
	loseAllSectors := func() {
		t.Helper()
		roots := make([]types.Hash256, 0, len(slab.Sectors))
		for _, sector := range slab.Sectors {
			roots = append(roots, sector.Root)
		}
		if err := store.MarkSectorsLost(hk, roots); err != nil {
			t.Fatal(err)
		}
	}
	nextRepairAttempt := func() (next time.Time) {
		t.Helper()
		if err := store.pool.QueryRow(t.Context(), `SELECT next_repair_attempt FROM slabs WHERE digest = $1`, sqlHash256(id)).Scan(&next); err != nil {
			t.Fatal(err)
		}
		return
	}
	// exhaustRecoveryWindow records failed recoveries spanning the whole
	// recovery window
	exhaustRecoveryWindow := func() {
		t.Helper()
		recordFailure()
		store.backdateRecoveryWindow(t, id, slabs.RecoveryWindow)
		recordFailure()
	}

	// the slab is stuck after two failed repairs
	for range 2 {
		if err := store.MarkSlabRepaired(id, false); err != nil {
			t.Fatal(err)
		}
	}
	assertStats(0, 1)

	// failures within the recovery window leave the slab stuck, even after
	// flushing
	loseAllSectors()
	for range 2 {
		recordFailure()
		assertStats(0, 1)
	}
	if _, err := store.FlushStatsDelta(1000); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 1)

	// re-pinning a slab that is still in the repair rotation leaves its repair
	// state alone, so a claimed slab isn't handed out again
	before := nextRepairAttempt()
	store.pinTestSlabs(t, account, slab)
	assertStats(0, 1)
	if after := nextRepairAttempt(); !after.Equal(before) {
		t.Fatalf("expected next repair attempt %v to be kept, got %v", before, after)
	}
	loseAllSectors()

	// the first failure after the recovery window has passed marks the slab
	// unrecoverable
	exhaustRecoveryWindow()
	assertStats(1, 0)
	recordFailure()
	assertStats(1, 0)

	// a later repair, even a failed one, puts it back into the repair rotation
	if err := store.MarkSlabRepaired(id, false); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 1)

	// a slab that can never be fully repaired counts immediately
	recordFailure()
	if err := store.MarkSlabUnrecoverable(id, "shard root mismatch"); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 0)
	recordFailure()
	assertStats(1, 0)

	// re-pinning revives the slab
	store.pinTestSlabs(t, account, slab)
	assertStats(0, 0)

	// deleting an unrecoverable slab removes it from the count
	loseAllSectors()
	exhaustRecoveryWindow()
	assertStats(1, 0)
	if err := store.UnpinSlab(account, id); err != nil {
		t.Fatal(err)
	}
	store.pruneAllDeletedSlabs(t)
	assertStats(0, 0)
}

func TestFlushStatsDelta(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// insert deltas by pinning slabs
	for i := range 5 {
		if _, err := store.PinSlabs(account, time.Now(), slabs.SlabPinParams{
			EncryptionKey: [32]byte{byte(i)},
			MinShards:     1,
			Sectors: []slabs.PinnedSector{
				{Root: frand.Entropy256(), HostKey: hk},
			},
		}); err != nil {
			t.Fatal(err)
		}
	}

	// flush with a batch size of 3 — should report more remaining
	more, err := store.FlushStatsDelta(3)
	if err != nil {
		t.Fatal(err)
	} else if !more {
		t.Fatal("expected more deltas to flush")
	}

	// flush the rest
	more, err = store.FlushStatsDelta(math.MaxInt)
	if err != nil {
		t.Fatal(err)
	} else if more {
		t.Fatal("expected no more deltas to flush")
	}

	// verify the stats are correct after all flushes
	stats, err := store.SectorStats()
	if err != nil {
		t.Fatal(err)
	} else if stats.Slabs != 5 {
		t.Fatalf("expected 5 slabs, got %d", stats.Slabs)
	} else if stats.Unpinned != 5 {
		t.Fatalf("expected 5 unpinned, got %d", stats.Unpinned)
	}

	// flushing with nothing pending should return false
	more, err = store.FlushStatsDelta(math.MaxInt)
	if err != nil {
		t.Fatal(err)
	} else if more {
		t.Fatal("expected no more deltas to flush")
	}
}

func TestSectorStats(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	assertStats := func(pinned, unpinned, unpinnable, migrated int64) {
		t.Helper()
		stats, err := store.SectorStats()
		if err != nil {
			t.Fatal(err)
		}
		if stats.Pinned != pinned || stats.Unpinned != unpinned || stats.Unpinnable != unpinnable || stats.Migrated != migrated {
			t.Fatalf("unexpected sector stats: pinned=%d unpinned=%d unpinnable=%d migrated=%d", stats.Pinned, stats.Unpinned, stats.Unpinnable, stats.Migrated)
		}
	}

	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)
	hk3 := store.addTestHost(t)
	hk4 := store.addTestHost(t)
	fcidHK2 := store.addTestContract(t, hk2)
	store.addTestContract(t, hk3)
	fcidHK1 := store.addTestContract(t, hk1, types.FileContractID{1})
	fcidHK4 := store.addTestContract(t, hk4, types.FileContractID{2})

	roots := []types.Hash256{
		frand.Entropy256(),
		frand.Entropy256(),
		frand.Entropy256(),
	}

	params := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{HostKey: hk1, Root: roots[0]},
			{HostKey: hk2, Root: roots[1]},
			{HostKey: hk3, Root: roots[2]},
		},
	}
	if _, err := store.PinSlabs(account, time.Time{}, params); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 3, 0, 0)

	if err := store.PinSectors(fcidHK1, []types.Hash256{roots[0]}); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 2, 0, 0) // r0 is pinned

	var uploadedAt time.Time
	if err := store.pool.QueryRow(t.Context(), `
		SELECT uploaded_at
		FROM sectors
		WHERE sector_root = $1
	`, sqlHash256(roots[0])).Scan(&uploadedAt); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkSectorsUnpinnable(uploadedAt.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 0, 2, 0) // r0 still pinned, others unpinnable

	// migrate sectors to h2
	_, err1 := store.MigrateSector(roots[1], hk4)
	_, err2 := store.MigrateSector(roots[2], hk4)
	if err := errors.Join(err1, err2); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 2, 0, 2) // r0 still pinned, others unpinned and 2 migrated

	if err := store.PinSectors(fcidHK4, []types.Hash256{roots[1], roots[2]}); err != nil {
		t.Fatal(err)
	}
	assertStats(3, 0, 0, 2) // all roots pinned

	// h1 lost the sector
	if err := store.MarkSectorsLost(hk1, []types.Hash256{roots[0]}); err != nil {
		t.Fatal(err)
	}
	assertStats(2, 0, 1, 2) // r0 is unpinnable

	if _, err := store.pool.Exec(t.Context(), `
		UPDATE sectors
		SET consecutive_failed_checks = 10
		WHERE sector_root = $1
	`, sqlHash256(roots[1])); err != nil {
		t.Fatal(err)
	}

	if err := store.MarkFailingSectorsLost(hk4, 10); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 0, 2, 2) // r0 and r1 are unpinnable

	_, err1 = store.MigrateSector(roots[0], hk4)
	_, err2 = store.MigrateSector(roots[1], hk4)
	if err := errors.Join(err1, err2); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 2, 0, 4) // r2 is still pinned, r0 and r1 migrated and unpinned

	if err := store.PinSectors(fcidHK4, []types.Hash256{roots[0], roots[1]}); err != nil {
		t.Fatal(err)
	}

	assertStats(3, 0, 0, 4) // all sectors are pinned

	// the following section verifies MarkSectorsLost properly tracks both
	// pinned and unpinned sectors, moving them to unpinnable but more
	// importantly correctly decrementing from pinned/unpinned stats
	if err := store.MarkSectorsLost(hk4, []types.Hash256{roots[0]}); err != nil {
		t.Fatal(err)
	}
	assertStats(2, 0, 1, 4)

	if _, err := store.MigrateSector(roots[0], hk4); err != nil {
		t.Fatal(err)
	}
	assertStats(2, 1, 0, 5)

	if err := store.MarkSectorsLost(hk4, roots); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 0, 3, 5)

	// the following section verifies BlockHosts properly unpins the sectors and
	// updates the stats accordingly
	if _, err := store.MigrateSector(roots[0], hk1); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 1, 2, 6)

	err := store.BlockHosts([]types.PublicKey{hk1}, []string{t.Name()})
	if err != nil {
		t.Fatal(err)
	}
	assertStats(0, 0, 3, 6)

	// unpinning a slab should decrement sector stats for all deleted sector
	// states: pinned, unpinned, and unpinnable.
	mixedRoots := []types.Hash256{
		frand.Entropy256(),
		frand.Entropy256(),
		frand.Entropy256(),
	}
	slabIDs, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{HostKey: hk2, Root: mixedRoots[0]},
			{HostKey: hk3, Root: mixedRoots[1]},
			{HostKey: hk4, Root: mixedRoots[2]},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	assertStats(0, 3, 3, 6)

	if err := store.PinSectors(fcidHK2, []types.Hash256{mixedRoots[0]}); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 2, 3, 6)

	var mixedUploadedAt time.Time
	if err := store.pool.QueryRow(t.Context(), `
		SELECT uploaded_at
		FROM sectors
		WHERE sector_root = $1
	`, sqlHash256(mixedRoots[1])).Scan(&mixedUploadedAt); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(t.Context(), `
		UPDATE sectors
		SET uploaded_at = $2
		WHERE sector_root = $1
	`, sqlHash256(mixedRoots[2]), mixedUploadedAt.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkSectorsUnpinnable(mixedUploadedAt.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 1, 4, 6)

	if err := store.UnpinSlab(account, slabIDs[0]); err != nil {
		t.Fatal(err)
	}
	// prune the background slab/sector deletion queued by UnpinSlab
	store.pruneAllDeletedSlabs(t)
	assertStats(0, 0, 3, 6)

	if unpinned, err := store.UnpinnedSectors(hk1, 1); err != nil {
		t.Fatal(err)
	} else if len(unpinned) != 0 {
		t.Fatalf("expected 0 unpinned sectors, got %d", len(unpinned))
	}

	// pinning an unpinnable sector should decrement num_unpinnable_sectors,
	// not num_unpinned_sectors
	unpinnableRoot := frand.Entropy256()
	if _, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{HostKey: hk2, Root: unpinnableRoot}},
	}); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 1, 3, 6)

	var unpinnableUploadedAt time.Time
	if err := store.pool.QueryRow(t.Context(), `
   SELECT uploaded_at FROM sectors WHERE sector_root = $1
 `, sqlHash256(unpinnableRoot)).Scan(&unpinnableUploadedAt); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkSectorsUnpinnable(unpinnableUploadedAt.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 0, 4, 6)

	if err := store.PinSectors(fcidHK2, []types.Hash256{unpinnableRoot}); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 0, 3, 6) // unpinnable decremented, not unpinned
}

func TestIntegrityCheckStats(t *testing.T) {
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

	assertSectorStats := func(expectedLost, expectedChecked, expectedCheckFailed int64) {
		t.Helper()
		var lost, checked, checkFailed int64
		err := store.pool.QueryRow(context.Background(), sqlStatSelect(statSectorsLost, statSectorsChecked, statSectorsCheckFailed)).
			Scan(&lost, &checked, &checkFailed)
		if err != nil {
			t.Fatal(err)
		}
		if lost != expectedLost || checked != expectedChecked || checkFailed != expectedCheckFailed {
			t.Fatalf("unexpected sector stats: lost=%d (want %d) checked=%d (want %d) checkFailed=%d (want %d)", lost, expectedLost, checked, expectedChecked, checkFailed, expectedCheckFailed)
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
	assertSectorStats(0, 0, 0)

	// record success for both
	now := time.Now().Round(time.Microsecond)
	record(true, now, []types.Hash256{root1, root2})
	assertSectorStats(0, 2, 0)

	// record failure for both
	now = now.Add(time.Minute)
	record(false, now, []types.Hash256{root1, root2})
	assertSectorStats(0, 4, 2)

	// one more failure for root1 and success for root2
	now = now.Add(time.Minute)
	record(false, now, []types.Hash256{root1})
	record(true, now, []types.Hash256{root2})
	assertSectorStats(0, 6, 3)

	// mark sectors lost with a threshold of 3 which is too high to mark
	// root1 as lost
	if err := store.MarkFailingSectorsLost(hk, 3); err != nil {
		t.Fatal(err)
	}
	assertSectorStats(0, 6, 3)

	// one more time with threshold of 2
	if err := store.MarkFailingSectorsLost(hk, 2); err != nil {
		t.Fatal(err)
	}

	// host should have lost sector
	assertSectorStats(1, 6, 3)

	// marking both lost should result in lost=2 because root1 is already lost
	if err := store.MarkSectorsLost(hk, []types.Hash256{root1, root2}); err != nil {
		t.Fatal(err)
	}
	assertSectorStats(2, 6, 3)
}

func TestAccountStatsRegistered(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	var accs []types.PublicKey
	for i := range 5 {
		if stats, err := store.AccountStats(); err != nil {
			t.Fatal(err)
		} else if stats.Registered != uint64(i) {
			t.Fatalf("expected %d accounts, got %d", i, stats.Registered)
		}

		acc := types.GeneratePrivateKey().PublicKey()
		store.addTestAccount(t, acc)
		accs = append(accs, acc)
	}

	for i := range accs {
		if err := store.DeleteAccount(proto.Account(accs[i])); err != nil {
			t.Fatal(err)
		} else if err := store.PruneAccounts(1); err != nil {
			t.Fatal(err)
		}

		if stats, err := store.AccountStats(); err != nil {
			t.Fatal(err)
		} else if expected := uint64(len(accs)) - uint64(i) - 1; stats.Registered != expected {
			t.Fatalf("expected %d accounts, got %d", expected, stats.Registered)
		}
	}
}

func TestAccountStatsFunding(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))
	assertFunding := func(active, ready uint64) {
		t.Helper()
		stats, err := store.AccountStats()
		if err != nil {
			t.Fatal(err)
		} else if stats.Active != active || stats.Ready != ready {
			t.Fatalf("expected active=%d ready=%d, got %+v", active, ready, stats)
		}
	}
	assertFunding(0, 0)

	connectKey, poolKey := store.addTestAppConnectKey(t)
	ak := types.GeneratePrivateKey().PublicKey()
	store.addTestAccountForKey(t, connectKey, ak)
	pending := types.GeneratePrivateKey().PublicKey()
	store.addTestAccount(t, pending)
	assertFunding(2, 0)

	// funding the same host directly and through a pool must only count once
	var direct []accounts.HostAccount
	for range accounts.ReadyHostThreshold - 1 {
		hk := store.addTestHost(t)
		direct = append(direct, accounts.HostAccount{
			AccountKey: proto.Account(ak),
			HostKey:    hk,
			NextFund:   time.Now().Add(time.Hour),
		})
		if err := store.UpdateHostPools([]accounts.HostPool{{
			PoolKey:  poolKey,
			HostKey:  hk,
			NextFund: time.Now().Add(time.Hour),
		}}); err != nil {
			t.Fatal(err)
		} else if err := store.InsertPoolAttachments(hk, []accounts.PendingAttachment{{
			AccountKey: proto.Account(ak), PoolKey: poolKey,
		}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.UpdateHostAccounts(direct); err != nil {
		t.Fatal(err)
	}
	assertFunding(2, 0)

	// a funded pool must be attached before it contributes to readiness
	hk := store.addTestHost(t)
	pool := []accounts.HostPool{{PoolKey: poolKey, HostKey: hk, NextFund: time.Now().Add(time.Hour)}}
	if err := store.UpdateHostPools(pool); err != nil {
		t.Fatal(err)
	}
	assertFunding(2, 0)
	if err := store.InsertPoolAttachments(hk, []accounts.PendingAttachment{{
		AccountKey: proto.Account(ak), PoolKey: poolKey,
	}}); err != nil {
		t.Fatal(err)
	}
	assertFunding(2, 1)

	// a failed pool funding makes the account pending again
	pool[0].ConsecutiveFailedFunds = 1
	if err := store.UpdateHostPools(pool); err != nil {
		t.Fatal(err)
	}
	assertFunding(2, 0)

	// direct funding on the remaining host restores readiness
	if err := store.UpdateHostAccounts([]accounts.HostAccount{{
		AccountKey: proto.Account(ak), HostKey: hk, NextFund: time.Now().Add(time.Hour),
	}}); err != nil {
		t.Fatal(err)
	}
	assertFunding(2, 1)

	// inactive and soft-deleted accounts do not contribute to either gauge
	if _, err := store.pool.Exec(t.Context(), `UPDATE accounts SET last_used = $1 WHERE public_key = $2`,
		time.Now().Add(-accounts.AccountActivityThreshold-time.Hour), sqlPublicKey(ak)); err != nil {
		t.Fatal(err)
	}
	assertFunding(1, 0)
	if err := store.DeleteAccount(proto.Account(pending)); err != nil {
		t.Fatal(err)
	}
	assertFunding(0, 0)
	if exists, err := store.HasAccount(ak); err != nil {
		t.Fatal(err)
	} else if !exists {
		t.Fatal("expected account to exist")
	}
	assertFunding(1, 1)
}

func TestAppStats(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	appID1 := types.Hash256{1}
	appID2 := types.Hash256{2}

	addAccountWithApp := func(ak types.PublicKey, appID types.Hash256, name string) {
		t.Helper()
		connectKey := fmt.Sprintf("test-connect-key-%x", frand.Bytes(8))
		_, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
			Key:         connectKey,
			Description: "test connect key",
			Quota:       "default",
		})
		if err != nil {
			t.Fatal(err)
		}
		err = store.transaction(func(ctx context.Context, tx *txn) error {
			return addAccount(ctx, tx, connectKey, ak, accounts.AppMeta{ID: appID, Name: name})
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	assertStats := func(appID types.Hash256, expectedName string, expectedAccounts, expectedActive, expectedPinnedData uint64) {
		t.Helper()
		all, err := store.AppStats(0, 100)
		if err != nil {
			t.Fatal(err)
		}
		var stats accounts.AppStats
		var found bool
		for _, s := range all {
			if s.AppID == appID {
				stats = s
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("app %s not found in stats", appID)
		}
		if stats.Name != expectedName {
			t.Fatalf("expected name %q, got %q", expectedName, stats.Name)
		} else if stats.Accounts != expectedAccounts {
			t.Fatalf("expected %d accounts, got %d", expectedAccounts, stats.Accounts)
		} else if stats.Active != expectedActive {
			t.Fatalf("expected %d active, got %d", expectedActive, stats.Active)
		} else if stats.PinnedData != expectedPinnedData {
			t.Fatalf("expected %d pinned data, got %d", expectedPinnedData, stats.PinnedData)
		}
	}

	// add accounts to app1
	acc1 := types.GeneratePrivateKey().PublicKey()
	acc2 := types.GeneratePrivateKey().PublicKey()
	addAccountWithApp(acc1, appID1, "App One")
	addAccountWithApp(acc2, appID1, "App One")

	// add account to app2
	acc3 := types.GeneratePrivateKey().PublicKey()
	addAccountWithApp(acc3, appID2, "App Two")

	// all accounts are active (recently created)
	assertStats(appID1, "App One", 2, 2, 0)
	assertStats(appID2, "App Two", 1, 1, 0)

	// set pinned_data for some accounts, keeping each account's connect key
	// total consistent so DeleteAccount can reclaim it
	setPinnedData := func(ak types.PublicKey, pinned uint64) {
		t.Helper()
		if _, err := store.pool.Exec(t.Context(), `
WITH updated AS (
	UPDATE accounts SET pinned_data = $2 WHERE public_key = $1 RETURNING connect_key_id
)
UPDATE app_connect_keys SET pinned_data = $2 WHERE id = (SELECT connect_key_id FROM updated)`,
			sqlPublicKey(ak), pinned); err != nil {
			t.Fatal(err)
		}
	}
	setPinnedData(acc1, 100)
	setPinnedData(acc2, 200)
	setPinnedData(acc3, 500)
	assertStats(appID1, "App One", 2, 2, 300)
	assertStats(appID2, "App Two", 1, 1, 500)

	// make acc1 inactive by setting last_used sufficiently before the inactivity threshold
	inactiveTime := time.Now().Add(-accounts.AccountActivityThreshold - time.Hour)
	if _, err := store.pool.Exec(t.Context(), `UPDATE accounts SET last_used = $1 WHERE public_key = $2`, inactiveTime, sqlPublicKey(acc1)); err != nil {
		t.Fatal(err)
	}
	assertStats(appID1, "App One", 2, 1, 300)

	// soft-delete acc2 — should be excluded entirely
	if err := store.DeleteAccount(proto.Account(acc2)); err != nil {
		t.Fatal(err)
	}
	assertStats(appID1, "App One", 1, 0, 100) // only acc1 remains (inactive)
	assertStats(appID2, "App Two", 1, 1, 500) // app2 unaffected
}

func TestHostStats(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	updateUsageTotalSpent := func(hk types.PublicKey, spent types.Currency) {
		t.Helper()
		if _, err := store.pool.Exec(t.Context(), "UPDATE hosts SET usage_total_spent = $1 WHERE public_key = $2", sqlCurrency(spent), sqlPublicKey(hk)); err != nil {
			t.Fatal(err)
		}
	}
	updateContractAllowances := func(id types.FileContractID, initial, remaining types.Currency) {
		t.Helper()
		res, err := store.pool.Exec(t.Context(), "UPDATE contracts SET initial_allowance = $1, remaining_allowance = $2 WHERE contract_id = $3", sqlCurrency(initial), sqlCurrency(remaining), sqlHash256(id))
		if err != nil {
			t.Fatal(err)
		} else if res.RowsAffected() != 1 {
			t.Fatalf("expected 1 row to be affected, got %d", res.RowsAffected())
		}
	}

	// add three hosts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)
	hk3 := store.addTestHost(t)

	// assert empty stats
	stats, err := store.HostStats(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(stats) != 0 {
		t.Fatalf("expected 0 hosts, got %d", len(stats))
	}

	// add test contracts
	fcid1 := store.addTestContract(t, hk1)
	fcid2 := store.addTestContract(t, hk2)
	fcid3 := store.addTestContract(t, hk3)
	updateContractAllowances(fcid1, types.Siacoins(10), types.Siacoins(4))
	updateContractAllowances(fcid2, types.Siacoins(20), types.Siacoins(15))
	updateContractAllowances(fcid3, types.Siacoins(30), types.Siacoins(20))

	// assert empty stats - no usage
	stats, err = store.HostStats(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(stats) != 0 {
		t.Fatalf("expected 0 hosts, got %d", len(stats))
	}

	// update usage spent
	updateUsageTotalSpent(hk1, types.NewCurrency64(10))
	updateUsageTotalSpent(hk2, types.NewCurrency64(20))
	// hk3 remains at 0

	testRevision := newTestRevision(types.PublicKey{})

	// assert updated stats

	stats, err = store.HostStats(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(stats) != 2 {
		t.Fatalf("expected 2 hosts, got %d", len(stats))
	} else if stats[0].PublicKey != hk2 {
		t.Fatalf("expected first host to be hk2, got %s", stats[0].PublicKey.String())
	} else if stats[1].PublicKey != hk1 {
		t.Fatalf("expected second host to be hk1, got %s", stats[1].PublicKey.String())
	} else if stats[0].ActiveContractsSize != int64(testRevision.Filesize) {
		t.Fatalf("expected first host to have %d active contract size, got %d", testRevision.Filesize, stats[0].ActiveContractsSize)
	} else if stats[1].ActiveContractsSize != int64(testRevision.Filesize) {
		t.Fatalf("expected second host to have %d active contract size, got %d", testRevision.Filesize, stats[1].ActiveContractsSize)
	} else if !stats[0].LockedAllowance.Equals(types.Siacoins(20)) || !stats[0].RemainingAllowance.Equals(types.Siacoins(15)) {
		t.Fatalf("expected first host to have locked %v and remaining %v, got locked %v and remaining %v", types.Siacoins(20), types.Siacoins(15), stats[0].LockedAllowance, stats[0].RemainingAllowance)
	} else if !stats[1].LockedAllowance.Equals(types.Siacoins(10)) || !stats[1].RemainingAllowance.Equals(types.Siacoins(4)) {
		t.Fatalf("expected second host to have locked %v and remaining %v, got locked %v and remaining %v", types.Siacoins(10), types.Siacoins(4), stats[1].LockedAllowance, stats[1].RemainingAllowance)
	}
	if stats[0].Blocked || stats[1].Blocked {
		t.Fatal("expected both hosts to be unblocked")
	}

	reason := t.Name()
	if err := store.BlockHosts([]types.PublicKey{hk1}, []string{reason}); err != nil {
		t.Fatal(err)
	}

	stats, err = store.HostStats(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(stats) != 2 {
		t.Fatalf("expected 2 hosts, got %d", len(stats))
	} else if stats[0].Blocked {
		t.Fatal("expected first host to remain unblocked")
	} else if !stats[1].Blocked {
		t.Fatal("expected second host to be blocked")
	} else if !reflect.DeepEqual(stats[1].BlockedReasons, []string{reason}) {
		t.Fatalf("expected blocked reasons %v, got %v", []string{reason}, stats[1].BlockedReasons)
	}

	// resolve first contract manually - should exclude it from active_contracts_size
	_, err = store.pool.Exec(t.Context(), "UPDATE contracts SET state = $1 WHERE contract_id = $2", sqlContractState(2), sqlHash256(fcid1))
	if err != nil {
		t.Fatal(err)
	}

	// set protocol and release version for hk2
	protocolVersion := rhp.ProtocolVersion502
	const release = "hostd v2.4.1"
	_, err = store.pool.Exec(t.Context(), "UPDATE hosts SET settings_protocol_version = $1, settings_release = $2 WHERE public_key = $3", sqlProtocolVersion(protocolVersion), release, sqlPublicKey(hk2))
	if err != nil {
		t.Fatal(err)
	}

	// assert updated stats
	stats, err = store.HostStats(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(stats) != 2 {
		t.Fatalf("expected 2 hosts, got %d", len(stats))
	} else if stats[0].PublicKey != hk2 {
		t.Fatalf("expected first host to be hk2, got %s", stats[0].PublicKey.String())
	} else if stats[1].PublicKey != hk1 {
		t.Fatalf("expected second host to be hk1, got %s", stats[1].PublicKey.String())
	} else if stats[0].ActiveContractsSize != int64(testRevision.Filesize) {
		t.Fatalf("expected first host to have %d active contract size, got %d", testRevision.Filesize, stats[0].ActiveContractsSize)
	} else if stats[1].ActiveContractsSize != 0 {
		t.Fatalf("expected second host to have 0 active contract size, got %d", stats[1].ActiveContractsSize)
	} else if !stats[0].LockedAllowance.Equals(types.Siacoins(20)) || !stats[0].RemainingAllowance.Equals(types.Siacoins(15)) {
		t.Fatalf("expected first host to have locked %v and remaining %v, got locked %v and remaining %v", types.Siacoins(20), types.Siacoins(15), stats[0].LockedAllowance, stats[0].RemainingAllowance)
	} else if !stats[1].LockedAllowance.IsZero() || !stats[1].RemainingAllowance.IsZero() {
		t.Fatalf("expected resolved contract allowances to be excluded, got locked %v, remaining %v", stats[1].LockedAllowance, stats[1].RemainingAllowance)
	}
	// set scanned height to the proof height - should exclude it
	proofHeight := testRevision.ProofHeight
	if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateLastScannedIndex(types.ChainIndex{Height: proofHeight})
	}); err != nil {
		t.Fatal(err)
	}

	// assert updated stats
	stats, err = store.HostStats(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(stats) != 2 {
		t.Fatalf("expected 2 hosts, got %d", len(stats))
	} else if stats[0].ActiveContractsSize != 0 {
		t.Fatalf("expected first host to have 0 active contract size, got %d", stats[0].ActiveContractsSize)
	} else if stats[1].ActiveContractsSize != 0 {
		t.Fatalf("expected second host to have 0 active contract size, got %d", stats[1].ActiveContractsSize)
	} else if !stats[0].LockedAllowance.IsZero() || !stats[0].RemainingAllowance.IsZero() {
		t.Fatalf("expected expired contract allowances to be excluded, got locked %v, remaining %v", stats[0].LockedAllowance, stats[0].RemainingAllowance)
	} else if !stats[1].LockedAllowance.IsZero() || !stats[1].RemainingAllowance.IsZero() {
		t.Fatalf("expected resolved contract allowances to remain excluded, got locked %v, remaining %v", stats[1].LockedAllowance, stats[1].RemainingAllowance)
	}

	// assert limit and offset are applied
	if stats, err := store.HostStats(1, 1); err != nil {
		t.Fatal(err)
	} else if len(stats) != 1 {
		t.Fatalf("expected 1 host, got %d", len(stats))
	} else if stats[0].PublicKey != hk1 {
		t.Fatalf("expected host to be hk1, got %s", stats[0].PublicKey.String())
	} else if stats, err := store.HostStats(2, 1); err != nil {
		t.Fatal(err)
	} else if len(stats) != 0 {
		t.Fatalf("expected 0 hosts, got %d", len(stats))
	}

	// neither host should be usable (no scans)
	stats, err = store.HostStats(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if stats[0].Usable || stats[1].Usable {
		t.Fatal("expected neither host to be usable")
	} else if stats[0].GoodForUpload || stats[1].GoodForUpload {
		t.Fatal("expected neither host to be good for upload")
	}

	// lower global settings so test host settings pass usability checks, reset
	// scanned height so contracts are active, and scan hk2 so it has settings
	// and a last_successful_scan that let it pass usability checks
	if _, err := store.pool.Exec(t.Context(), `UPDATE global_settings SET
		hosts_min_protocol_version = $1, contracts_period = $2,
		contracts_renew_window = $3, hosts_min_collateral = $4`,
		sqlProtocolVersion(rhp.ProtocolVersion400), 100, 50, sqlCurrency(types.ZeroCurrency)); err != nil {
		t.Fatal(err)
	} else if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateLastScannedIndex(types.ChainIndex{Height: 0})
	}); err != nil {
		t.Fatal(err)
	} else if err := store.UpdateHostScan(hk2, newTestHostSettings(hk2), geoip.Location{}, true, time.Now()); err != nil {
		t.Fatal(err)
	}

	// hk2 should be usable and good for upload; hk1 should not (resolved contract)
	stats, err = store.HostStats(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if stats[0].PublicKey != hk2 {
		t.Fatalf("expected stats[0] to be hk2, got %v", stats[0].PublicKey)
	} else if !stats[0].Usable {
		t.Fatal("expected hk2 to be usable")
	} else if !stats[0].GoodForUpload {
		t.Fatal("expected hk2 to be good for upload")
	} else if stats[1].PublicKey != hk1 {
		t.Fatalf("expected stats[1] to be hk1, got %v", stats[1].PublicKey)
	} else if stats[1].Usable {
		t.Fatal("expected hk1 to not be usable")
	} else if stats[1].GoodForUpload {
		t.Fatal("expected hk1 to not be good for upload")
	}

	// mark hk2 as stuck — still usable but not good for upload
	if err := store.UpdateStuckHosts([]types.PublicKey{hk2}); err != nil {
		t.Fatal(err)
	}
	stats, err = store.HostStats(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if stats[0].PublicKey != hk2 {
		t.Fatalf("expected stats[0] to be hk2, got %v", stats[0].PublicKey)
	} else if !stats[0].Usable {
		t.Fatal("expected hk2 to still be usable when stuck")
	} else if stats[0].GoodForUpload {
		t.Fatal("expected hk2 to not be good for upload when stuck")
	}

	// hk2 stops accepting contracts — still usable but not good for upload
	settings := newTestHostSettings(hk2)
	settings.AcceptingContracts = false
	if err := store.UpdateStuckHosts(nil); err != nil {
		t.Fatal(err)
	} else if err := store.UpdateHostScan(hk2, settings, geoip.Location{}, true, time.Now()); err != nil {
		t.Fatal(err)
	}
	stats, err = store.HostStats(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if stats[0].PublicKey != hk2 {
		t.Fatalf("expected stats[0] to be hk2, got %v", stats[0].PublicKey)
	} else if !stats[0].Usable || stats[0].AcceptingContracts || stats[0].GoodForUpload {
		t.Fatalf("expected hk2 to be usable, not accepting contracts and not good for upload, got %+v", stats[0])
	}

	// block hk2 — should no longer be usable or good for upload
	if err := store.BlockHosts([]types.PublicKey{hk2}, []string{"test"}); err != nil {
		t.Fatal(err)
	}
	stats, err = store.HostStats(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if stats[0].PublicKey != hk2 {
		t.Fatalf("expected stats[0] to be hk2, got %v", stats[0].PublicKey)
	} else if stats[0].Usable {
		t.Fatal("expected hk2 to not be usable when blocked")
	} else if stats[0].GoodForUpload {
		t.Fatal("expected hk2 to not be good for upload when blocked")
	}
}

func TestAggregatedHostStats(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add two hosts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)
	store.addTestContract(t, hk1)
	store.addTestContract(t, hk2)
	hs := newTestHostSettings(hk1)

	updateUsageTotalSpent := func(hk types.PublicKey, spent types.Currency) {
		t.Helper()
		if _, err := store.pool.Exec(t.Context(), "UPDATE hosts SET usage_total_spent = $1 WHERE public_key = $2", sqlCurrency(spent), sqlPublicKey(hk)); err != nil {
			t.Fatal(err)
		}
	}
	// set this so hosts show up in HostStats
	updateUsageTotalSpent(hk1, types.Siacoins(1))
	updateUsageTotalSpent(hk2, types.Siacoins(1))

	assertStats := func(expectedActiveHosts, expectedGoodForUpload uint64, expectedScans, expectedFailed int64) {
		t.Helper()

		stats, err := store.AggregatedHostStats()
		if err != nil {
			t.Fatal(err)
		} else if expectedActiveHosts != stats.Active {
			t.Fatalf("expected %d active hosts, got %d", expectedActiveHosts, stats.Active)
		} else if expectedGoodForUpload != stats.GoodForUpload {
			t.Fatalf("expected %d good for upload hosts, got %d", expectedGoodForUpload, stats.GoodForUpload)
		} else if expectedScans != stats.TotalScans {
			t.Fatalf("expected %d scans, got %d", expectedScans, stats.TotalScans)
		} else if expectedFailed != stats.FailedScans {
			t.Fatalf("expected %d failed scans, got %d", expectedFailed, stats.FailedScans)
		}
	}
	assertHost := func(hk types.PublicKey, expectedScans, expectedFailed int64) {
		t.Helper()

		hosts, err := store.HostStats(0, 500)
		if err != nil {
			t.Fatal(err)
		}
		for _, host := range hosts {
			if host.PublicKey != hk {
				continue
			}

			if expectedScans != host.Scans {
				t.Fatalf("expected %d scans, got %d", expectedScans, host.Scans)
			} else if expectedFailed != host.ScansFailed {
				t.Fatalf("expected %d scans, got %d", expectedFailed, host.ScansFailed)
			}
			return
		}
		t.Fatal("host missing from HostStats", hosts)
	}

	// both hosts have good contracts, so both should be active
	// neither has been scanned yet so remaining_storage is 0 — none good for upload
	assertStats(2, 0, 0, 0)
	assertHost(hk1, 0, 0)
	assertHost(hk2, 0, 0)

	// add successful scan - hk1 now has remaining_storage > 0
	if err := store.UpdateHostScan(hk1, hs, geoip.Location{}, true, time.Now()); err != nil {
		t.Fatal(err)
	}
	assertStats(2, 1, 1, 0)
	assertHost(hk1, 1, 0)
	assertHost(hk2, 0, 0)

	// add failed scan
	if err := store.UpdateHostScan(hk1, hs, geoip.Location{}, false, time.Now()); err != nil {
		t.Fatal(err)
	}
	assertStats(2, 1, 2, 1)
	assertHost(hk1, 2, 1)
	assertHost(hk2, 0, 0)

	// add another successful scan - hk2 now also has remaining_storage > 0
	if err := store.UpdateHostScan(hk2, hs, geoip.Location{}, true, time.Now()); err != nil {
		t.Fatal(err)
	}
	assertStats(2, 2, 3, 1)
	assertHost(hk1, 2, 1)
	assertHost(hk2, 1, 0)

	// mark hk2 as stuck - should reduce both active and good for upload
	if err := store.UpdateStuckHosts([]types.PublicKey{hk2}); err != nil {
		t.Fatal(err)
	}
	assertStats(1, 1, 3, 1)

	// scans where host doesn't exist shouldn't affect stats
	if err := store.UpdateHostScan(types.GeneratePrivateKey().PublicKey(), hs, geoip.Location{}, true, time.Now()); !errors.Is(err, hosts.ErrNotFound) {
		t.Fatalf("expected error %v, got %v", hosts.ErrNotFound, err)
	}
	assertStats(1, 1, 3, 1)
	assertHost(hk1, 2, 1)
	assertHost(hk2, 1, 0)

	if err := store.UpdateHostScan(types.GeneratePrivateKey().PublicKey(), hs, geoip.Location{}, false, time.Now()); !errors.Is(err, hosts.ErrNotFound) {
		t.Fatalf("expected error %v, got %v", hosts.ErrNotFound, err)
	}
	assertStats(1, 1, 3, 1)
	assertHost(hk1, 2, 1)
	assertHost(hk2, 1, 0)
}

func TestConnectKeyStats(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// no connect keys yet
	stats, err := store.ConnectKeyStats()
	if err != nil {
		t.Fatal(err)
	} else if stats.Total != 0 {
		t.Fatalf("expected 0 total connect keys, got %d", stats.Total)
	} else if len(stats.Quotas) != 0 {
		t.Fatalf("expected 0 quotas, got %d", len(stats.Quotas))
	}

	// create a second quota
	fundTarget := uint64(1 << 30)
	if err := store.PutQuota("premium", accounts.PutQuotaRequest{
		Description:     "Premium quota",
		MaxPinnedData:   1e12,
		TotalUses:       100,
		FundTargetBytes: &fundTarget,
	}); err != nil {
		t.Fatal(err)
	}

	// add 3 keys on default, 2 on premium
	for i := range 3 {
		if _, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
			Key:         fmt.Sprintf("default-key-%d", i),
			Description: "default key",
			Quota:       "default",
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 2 {
		if _, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
			Key:         fmt.Sprintf("premium-key-%d", i),
			Description: "premium key",
			Quota:       "premium",
		}); err != nil {
			t.Fatal(err)
		}
	}

	stats, err = store.ConnectKeyStats()
	if err != nil {
		t.Fatal(err)
	} else if stats.Total != 5 {
		t.Fatalf("expected 5 total connect keys, got %d", stats.Total)
	} else if stats.Active != 0 {
		t.Fatalf("expected 0 active connect keys, got %d", stats.Active)
	} else if len(stats.Quotas) != 2 {
		t.Fatalf("expected 2 quotas, got %d", len(stats.Quotas))
	}

	// quotas are ordered by name
	if stats.Quotas[0].Quota != "default" || stats.Quotas[0].Total != 3 {
		t.Fatalf("expected default quota with 3 keys, got %q with %d", stats.Quotas[0].Quota, stats.Quotas[0].Total)
	}
	if stats.Quotas[1].Quota != "premium" || stats.Quotas[1].Total != 2 {
		t.Fatalf("expected premium quota with 2 keys, got %q with %d", stats.Quotas[1].Quota, stats.Quotas[1].Total)
	}

	recent := time.Now().Add(-time.Hour)
	stale := time.Now().Add(-2 * accounts.AccountActivityThreshold)

	if _, err := store.pool.Exec(t.Context(),
		`UPDATE app_connect_keys SET last_used = $1 WHERE app_key = $2`, recent, "default-key-0"); err != nil {
		t.Fatal(err)
	}

	insertAccount := func(appKey string, lastUsed time.Time) {
		var connectKeyID int64
		if err := store.pool.QueryRow(t.Context(), `SELECT id FROM app_connect_keys WHERE app_key = $1`, appKey).Scan(&connectKeyID); err != nil {
			t.Fatal(err)
		}
		if _, err := store.pool.Exec(t.Context(),
			`INSERT INTO accounts (public_key, connect_key_id, last_used, max_pinned_data) VALUES ($1, $2, $3, 1000000)`,
			sqlPublicKey(types.GeneratePrivateKey().PublicKey()), connectKeyID, lastUsed); err != nil {
			t.Fatal(err)
		}
	}
	insertAccount("default-key-1", recent)
	insertAccount("premium-key-0", stale)

	stats, err = store.ConnectKeyStats()
	if err != nil {
		t.Fatal(err)
	} else if stats.Active != 2 {
		t.Fatalf("expected 2 active connect keys, got %d", stats.Active)
	} else if stats.Quotas[0].Quota != "default" || stats.Quotas[0].Active != 2 {
		t.Fatalf("expected default quota with 2 active keys, got %q with %d", stats.Quotas[0].Quota, stats.Quotas[0].Active)
	} else if stats.Quotas[1].Quota != "premium" || stats.Quotas[1].Active != 0 {
		t.Fatalf("expected premium quota with 0 active keys, got %q with %d", stats.Quotas[1].Quota, stats.Quotas[1].Active)
	}

	// delete a key and verify stats update
	if err := store.DeleteAppConnectKey("default-key-0"); err != nil {
		t.Fatal(err)
	}

	stats, err = store.ConnectKeyStats()
	if err != nil {
		t.Fatal(err)
	} else if stats.Total != 4 {
		t.Fatalf("expected 4 total connect keys, got %d", stats.Total)
	} else if stats.Quotas[0].Quota != "default" || stats.Quotas[0].Total != 2 {
		t.Fatalf("expected default quota with 2 keys, got %q with %d", stats.Quotas[0].Quota, stats.Quotas[0].Total)
	} else if stats.Quotas[1].Quota != "premium" || stats.Quotas[1].Total != 2 {
		t.Fatalf("expected premium quota with 2 keys, got %q with %d", stats.Quotas[1].Quota, stats.Quotas[1].Total)
	}
}
