package contracts_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/chain"
	"go.sia.tech/coreutils/rhp/v4/siamux"
	"go.sia.tech/indexd/contracts"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
)

// concurrentPruningStore blocks ContractsForPruning until all callers fetched
// their contracts and counts successful and rejected claims.
type concurrentPruningStore struct {
	testStore
	barrier sync.WaitGroup

	claimed  atomic.Int32
	rejected atomic.Int32
}

func (s *concurrentPruningStore) ClaimContractForPruning(contractID types.FileContractID, claimDuration time.Duration) (bool, error) {
	claimed, err := s.testStore.ClaimContractForPruning(contractID, claimDuration)
	if err != nil {
		return false, err
	} else if claimed {
		s.claimed.Add(1)
	} else {
		s.rejected.Add(1)
	}
	return claimed, nil
}

func (s *concurrentPruningStore) ContractsForPruning(hk types.PublicKey) ([]types.FileContractID, error) {
	fcids, err := s.testStore.ContractsForPruning(hk)
	s.barrier.Done()
	s.barrier.Wait()
	return fcids, err
}

// checkedRootsStore wraps a testStore and records the roots passed to
// ClassifyContractRoots.
type checkedRootsStore struct {
	testStore
	checked []types.Hash256
}

func (s *checkedRootsStore) ClassifyContractRoots(contractID types.FileContractID, roots []types.Hash256) (prunable, unpinned []types.Hash256, err error) {
	s.checked = append(s.checked, roots...)
	return s.testStore.ClassifyContractRoots(contractID, roots)
}

func TestPerformContractPruningOnHost(t *testing.T) {
	store := newTestStore(t)
	hmMock := newHostManagerMock(store)
	cmMock := newChainManagerMock()

	// h1 is good
	hk1 := types.PublicKey{1}
	h1 := hosts.Host{
		PublicKey: hk1,
		Addresses: []chain.NetAddress{{Protocol: siamux.Protocol, Address: "host1.com"}},
		Settings:  goodSettings,
		Usability: hosts.GoodUsability,
	}
	h1.Settings.Prices.StoragePrice = types.NewCurrency64(123)
	h1.Settings.Prices.TipHeight = 111
	store.addTestHost(t, h1)
	hmMock.settings[hk1] = h1.Settings

	// h2 is good
	hk2 := types.PublicKey{2}
	h2 := hosts.Host{
		PublicKey: hk2,
		Addresses: []chain.NetAddress{{Protocol: siamux.Protocol, Address: "host2.com"}},
		Settings:  goodSettings,
		Usability: hosts.GoodUsability,
	}
	h2.Settings.Prices.StoragePrice = types.NewCurrency64(456)
	h2.Settings.Prices.TipHeight = 222
	store.addTestHost(t, h2)
	hmMock.settings[hk2] = h2.Settings

	// h3 is bad
	badSettings := goodSettings
	badSettings.AcceptingContracts = false
	hk3 := types.PublicKey{3}
	h3 := hosts.Host{
		PublicKey: hk3,
		Addresses: []chain.NetAddress{{Protocol: siamux.Protocol, Address: "host3.com"}},
		Settings:  badSettings,
		Usability: hosts.Usability{}, // not usable
	}
	store.addTestHost(t, h3)
	hmMock.settings[hk3] = h3.Settings

	// h4 is good, but upon rescan it's bad
	hk4 := types.PublicKey{4}
	h4 := hosts.Host{
		PublicKey: hk4,
		Addresses: []chain.NetAddress{{Protocol: siamux.Protocol, Address: "host4.com"}},
		Settings:  goodSettings,
		Usability: hosts.GoodUsability,
	}
	store.addTestHost(t, h4)
	hmMock.settings[hk4] = badSettings // bad settings on rescan

	// h5 is good
	hk5 := types.PublicKey{5}
	h5 := hosts.Host{
		PublicKey: hk5,
		Addresses: []chain.NetAddress{{Protocol: siamux.Protocol, Address: "host5.com"}},
		Settings:  goodSettings,
		Usability: hosts.GoodUsability,
	}
	store.addTestHost(t, h5)
	hmMock.settings[hk5] = h5.Settings

	// add two contracts for h1, one for h2 and one for h5 to give it all
	// chances of succeeding, but it won't
	fcid1 := store.addTestContract(t, hk1, true, types.FileContractID{1})
	fcid2 := store.addTestContract(t, hk1, true, types.FileContractID{2})
	fcid3 := store.addTestContract(t, hk2, true, types.FileContractID{3})
	fcid4 := store.addTestContract(t, hk5, true, types.FileContractID{4})

	// set remaining allowance for all contracts
	store.setRevisionRemainingAllowance(t, fcid1, types.Siacoins(1))
	store.setRevisionRemainingAllowance(t, fcid2, types.Siacoins(1))
	store.setRevisionRemainingAllowance(t, fcid3, types.Siacoins(1))
	store.setRevisionRemainingAllowance(t, fcid4, types.Siacoins(1))

	// prepare roots
	r1 := types.Hash256{1}
	r2 := types.Hash256{2}
	r3 := types.Hash256{3}
	r4 := types.Hash256{4}
	r5 := types.Hash256{5}
	r6 := types.Hash256{6}
	r7 := types.Hash256{7}
	r8 := types.Hash256{8}
	r9 := types.Hash256{9}
	r10 := types.Hash256{10}
	r11 := types.Hash256{11}

	// r1, r2 pinned to fcid1 and r3 trashed (host has r1, r2, r3 - so r3 is prunable)
	store.addPinnedSectors(t, hk1, fcid1, []types.Hash256{r1, r2})
	store.addTrashedSectors(t, hk1, fcid1, []types.Hash256{r3})
	// r4, r7, r8 pinned to fcid2 and r5, r6 trashed (host has r4, r5, r6, r7, r8 - so r5, r6 are prunable)
	store.addPinnedSectors(t, hk1, fcid2, []types.Hash256{r4, r7, r8})
	store.addTrashedSectors(t, hk1, fcid2, []types.Hash256{r5, r6})
	// r10 trashed on fcid4 (host has r10, but RPCs fail)
	store.addTrashedSectors(t, hk5, fcid4, []types.Hash256{r10})
	// r9 trashed on fcid3 and pinned to it again (host has r9 - nothing prunable)
	store.addTrashedSectors(t, hk2, fcid3, []types.Hash256{r9})
	if err := store.PinSectors(fcid3, []types.Hash256{r9}); err != nil {
		t.Fatalf("failed to pin sectors: %v", err)
	}
	// r11 trashed on fcid3 but gone from the host, so fcid3 is still up for pruning
	store.addTrashedSectors(t, hk2, fcid3, []types.Hash256{r11})

	// prepare client mock
	mock := newClientMock()
	h1Mock := mock.host(hk1)
	h2Mock := mock.host(hk2)
	mock.host(hk4) // just create it
	h5Mock := mock.host(hk5)
	h5Mock.failsRPCs = true

	// prepare roots
	h1Mock.sectorRoots[fcid1] = []types.Hash256{r1, r2, r3}
	h1Mock.sectorRoots[fcid2] = []types.Hash256{r4, r5, r6, r7, r8}
	h2Mock.sectorRoots[fcid3] = []types.Hash256{r9}
	h5Mock.sectorRoots[fcid4] = []types.Hash256{r10}

	// set contract sizes and revision filesizes
	store.setContractSize(t, fcid1, proto.SectorSize*uint64(len(h1Mock.sectorRoots[fcid1])))
	store.setRevisionFilesize(t, fcid1, proto.SectorSize*uint64(len(h1Mock.sectorRoots[fcid1])))
	store.setContractSize(t, fcid2, proto.SectorSize*uint64(len(h1Mock.sectorRoots[fcid2])))
	store.setRevisionFilesize(t, fcid2, proto.SectorSize*uint64(len(h1Mock.sectorRoots[fcid2])))
	store.setContractSize(t, fcid3, proto.SectorSize*uint64(len(h2Mock.sectorRoots[fcid3])))
	store.setRevisionFilesize(t, fcid3, proto.SectorSize*uint64(len(h2Mock.sectorRoots[fcid3])))
	store.setContractSize(t, fcid4, proto.SectorSize*uint64(len(h5Mock.sectorRoots[fcid4])))
	store.setRevisionFilesize(t, fcid4, proto.SectorSize*uint64(len(h5Mock.sectorRoots[fcid4])))

	// schedule contracts for pruning
	store.scheduleContractsForPruning(t)

	// prepare contract manager
	rev := contracts.NewRevisionManager(mock, cmMock, store, 1, zaptest.NewLogger(t))
	cm := contracts.NewTestContractManager(types.PublicKey{}, nil, nil, cmMock, store, mock, nil, rev, contracts.NewContractLocker(), hmMock, nil, nil)

	// prune contracts on h1
	err := cm.PerformContractPruningOnHost(context.Background(), h1, zap.NewNop())
	if err != nil {
		t.Fatalf("failed to perform contract pruning: %v", err)
	}

	// assert rpc calls
	if len(h1Mock.sectorRootsCalls) != 2 {
		t.Fatalf("expected 2 sector roots calls, got %d", len(h1Mock.sectorRootsCalls))
	} else if call := h1Mock.sectorRootsCalls[0]; call.contractID != fcid2 {
		t.Fatalf("expected contract ID %v, got %v", fcid2, call.contractID)
	} else if call.offset != 0 || call.length != 5 {
		t.Fatalf("expected offset 0 and length 5, got offset %d and length %d", call.offset, call.length)
	} else if call = h1Mock.sectorRootsCalls[1]; call.contractID != fcid1 {
		t.Fatalf("expected contract ID %v, got %v", fcid1, call.contractID)
	} else if call.offset != 0 || call.length != 3 {
		t.Fatalf("expected offset 0 and length 3, got offset %d and length %d", call.offset, call.length)
	} else if len(h1Mock.freeSectorsCalls) != 2 {
		t.Fatalf("expected 2 free sectors calls, got %d", len(h1Mock.freeSectorsCalls))
	} else if call := h1Mock.freeSectorsCalls[0]; call.contractID != fcid2 {
		t.Fatalf("expected contract ID %v, got %v", fcid2, call.contractID)
	} else if len(call.indices) != 2 {
		t.Fatalf("expected 2 indices, got %d", len(call.indices))
	} else if call.indices[0] != 1 || call.indices[1] != 2 {
		t.Fatalf("expected indices [1, 2], got %v", call.indices)
	} else if call = h1Mock.freeSectorsCalls[1]; call.contractID != fcid1 {
		t.Fatalf("expected contract ID %v, got %v", fcid1, call.contractID)
	} else if len(call.indices) != 1 {
		t.Fatalf("expected 1 index, got %d", len(call.indices))
	} else if call.indices[0] != 2 {
		t.Fatalf("expected index 2, got %v", call.indices)
	}

	// prune contracts on h2 with two concurrent callers
	concurrentStore := &concurrentPruningStore{testStore: store}
	concurrentStore.barrier.Add(2)
	concurrentCM := contracts.NewTestContractManager(types.PublicKey{}, nil, nil, cmMock, concurrentStore, mock, nil, rev, contracts.NewContractLocker(), hmMock, nil, nil)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			if err := concurrentCM.PerformContractPruningOnHost(context.Background(), h2, zap.NewNop()); err != nil {
				t.Errorf("failed to perform contract pruning: %v", err)
			}
		})
	}
	wg.Wait()

	// assert one caller claimed the contract and the other was rejected
	if claimed, rejected := concurrentStore.claimed.Load(), concurrentStore.rejected.Load(); claimed != 1 || rejected != 1 {
		t.Fatalf("expected 1 claimed and 1 rejected, got %d claimed and %d rejected", claimed, rejected)
	}

	// assert rpc calls
	if len(h2Mock.sectorRootsCalls) != 1 {
		t.Fatalf("expected 1 sector roots calls, got %d", len(h2Mock.sectorRootsCalls))
	} else if call := h2Mock.sectorRootsCalls[0]; call.contractID != fcid3 {
		t.Fatalf("expected contract ID %v, got %v", fcid3, call.contractID)
	} else if call.offset != 0 || call.length != 1 {
		t.Fatalf("expected offset 0 and length 1, got offset %d and length %d", call.offset, call.length)
	} else if len(h2Mock.freeSectorsCalls) != 0 {
		t.Fatalf("expected 0 free sectors calls, got %d", len(h2Mock.freeSectorsCalls))
	}

	// assert contracts are marked as pruned
	if contracts, err := store.ContractsForPruning(hk1); err != nil {
		t.Fatalf("failed to fetch contracts for pruning: %v", err)
	} else if len(contracts) != 0 {
		t.Fatalf("expected no contracts for pruning, got %v", contracts)
	} else if contracts, err := store.ContractsForPruning(hk2); err != nil {
		t.Fatalf("failed to fetch contracts for pruning: %v", err)
	} else if len(contracts) != 0 {
		t.Fatalf("expected no contracts for pruning, got %v", contracts)
	}

	performPruning := func(hostKey types.PublicKey) error {
		return hmMock.WithScannedHost(context.Background(), hostKey, func(h hosts.Host) error {
			return cm.PerformContractPruningOnHost(context.Background(), h, zap.NewNop())
		})
	}

	// prune contracts on h3
	err = performPruning(hk3)
	if !errors.Is(err, hosts.ErrBadHost) {
		t.Fatal("unexpected", err)
	}

	// prune contracts on h4
	err = performPruning(hk4)
	if !errors.Is(err, hosts.ErrBadHost) {
		t.Fatal("unexpected", err)
	}

	// prune contracts on h5
	err = performPruning(hk5)
	if err != nil {
		t.Fatalf("failed to perform contract pruning: %v", err)
	}

	// assert only r10 is left in the trash, r9 was pinned again
	if stats, err := store.SectorStats(); err != nil {
		t.Fatalf("failed to fetch sector stats: %v", err)
	} else if stats.Trashed != 1 {
		t.Fatalf("expected 1 trashed sector, got %d", stats.Trashed)
	}

	allContracts, err := store.Contracts(0, 10)
	if err != nil {
		t.Fatalf("failed to fetch contracts: %v", err)
	} else if len(allContracts) != 4 {
		t.Fatalf("expected 4 contracts, got %d", len(allContracts))
	}

	success := time.Now().Add(contracts.PruneIntervalSuccess)
	failure := time.Now().Add(contracts.PruneIntervalFailure)
	for _, c := range allContracts {
		switch c.ID {
		case fcid1, fcid2, fcid3:
			if !(c.NextPrune.After(success.Add(-time.Minute)) && c.NextPrune.Before(success.Add(time.Minute))) {
				t.Fatal("expected next prune to be scheduled 24h from now", c.ID, success, c.NextPrune)
			}
		case fcid4:
			if !(c.NextPrune.After(failure.Add(-time.Minute)) && c.NextPrune.Before(failure.Add(time.Minute))) {
				t.Fatal("expected next prune to be scheduled 3h from now", c.ID, failure, c.NextPrune)
			}
		default:
			t.Fatal("unexpected contract ID", c.ID)
		}
	}
}

func TestPruneContractBatchBoundary(t *testing.T) {
	store := newTestStore(t)
	hmMock := newHostManagerMock(store)
	cmMock := newChainManagerMock()

	hk := types.PublicKey{1}
	h := hosts.Host{
		PublicKey: hk,
		Addresses: []chain.NetAddress{{Protocol: siamux.Protocol, Address: "host.com"}},
		Settings:  goodSettings,
		Usability: hosts.GoodUsability,
	}
	store.addTestHost(t, h)
	hmMock.settings[hk] = h.Settings

	fcid := store.addTestContract(t, hk, true, types.FileContractID{1})
	store.setRevisionRemainingAllowance(t, fcid, types.Siacoins(1))

	// prepare 7 sector roots, with batch size 3 this spans 3 batches
	r1 := types.Hash256{1}
	r2 := types.Hash256{2}
	r3 := types.Hash256{3}
	r4 := types.Hash256{4}
	r5 := types.Hash256{5}
	r6 := types.Hash256{6}
	r7 := types.Hash256{7}

	// pin r1, r4 to the contract and trash r2, r3, r5, r6
	store.addPinnedSectors(t, hk, fcid, []types.Hash256{r1, r4})
	store.addTrashedSectors(t, hk, fcid, []types.Hash256{r2, r3, r5, r6})

	// migrating r4 to the same host trashes it although it is still needed
	if moved, err := store.MigrateSector(r4, hk); err != nil {
		t.Fatal(err)
	} else if !moved {
		t.Fatal("expected r4 to be migrated")
	}

	mock := newClientMock()
	hMock := mock.host(hk)

	// host has 7 roots with r2 stored twice and without r6
	hMock.sectorRoots[fcid] = []types.Hash256{r1, r2, r3, r4, r5, r2, r7}

	store.setContractSize(t, fcid, proto.SectorSize*7)
	store.setRevisionFilesize(t, fcid, proto.SectorSize*7)
	store.scheduleContractsForPruning(t)

	// use batch size 3 so the contract spans multiple batches; after
	// FreeSectors removes sectors in the first batch, subsequent batches must
	// account for the reduced sector count to avoid requesting out-of-bounds
	// ranges from the host
	rev := contracts.NewRevisionManager(mock, cmMock, store, 1, zaptest.NewLogger(t))
	checkedStore := &checkedRootsStore{testStore: store}
	cm := contracts.NewTestContractManager(types.PublicKey{}, nil, nil, cmMock, checkedStore, mock, nil, rev, contracts.NewContractLocker(), hmMock, nil, nil, contracts.WithSectorRootsBatchSize(3))

	err := cm.PerformContractPruningOnHost(context.Background(), h, zap.NewNop())
	if err != nil {
		t.Fatalf("failed to prune contract: %v", err)
	}

	// assert only trashed roots on the host were classified
	for _, root := range checkedStore.checked {
		if !slices.Contains([]types.Hash256{r2, r3, r4, r5}, root) {
			t.Fatalf("unexpected classified root %v", root)
		}
	}

	// assert both copies of r2 were freed and only r4 is left in the trash
	if len(hMock.freeSectorsCalls) != 2 {
		t.Fatalf("expected 2 FreeSectors calls, got %d", len(hMock.freeSectorsCalls))
	} else if expected := []types.Hash256{r1, r4, r7}; !slices.Equal(hMock.sectorRoots[fcid], expected) {
		t.Fatalf("expected remaining roots %v, got %v", expected, hMock.sectorRoots[fcid])
	} else if stats, err := store.SectorStats(); err != nil {
		t.Fatal(err)
	} else if stats.Trashed != 1 {
		t.Fatalf("expected 1 trashed sector, got %d", stats.Trashed)
	}

	// mark r4 as lost, its trash entry lets the next pass free it
	if err := store.MarkSectorsLost(hk, []types.Hash256{r4}); err != nil {
		t.Fatal(err)
	}
	store.scheduleContractsForPruning(t)
	if err := cm.PerformContractPruningOnHost(context.Background(), h, zap.NewNop()); err != nil {
		t.Fatal(err)
	} else if !slices.Equal(hMock.sectorRoots[fcid], []types.Hash256{r1, r7}) {
		t.Fatalf("expected remaining roots %v, got %v", []types.Hash256{r1, r7}, hMock.sectorRoots[fcid])
	}

	// assert the trash is empty
	if stats, err := store.SectorStats(); err != nil {
		t.Fatal(err)
	} else if stats.Trashed != 0 {
		t.Fatalf("expected 0 trashed sectors, got %d", stats.Trashed)
	}
}

// TestPruneContractRevisedBetweenBatches asserts that pruning picks up
// revisions made by the pinning loop in between batches.
func TestPruneContractRevisedBetweenBatches(t *testing.T) {
	store := newTestStore(t)
	hmMock := newHostManagerMock(store)
	cmMock := newChainManagerMock()

	h := goodHost(1)
	hk := h.PublicKey
	store.addTestHost(t, h)
	hmMock.settings[hk] = h.Settings

	fcid := store.addTestContract(t, hk, true, types.FileContractID{1})
	store.setRevisionRemainingAllowance(t, fcid, types.Siacoins(1))
	store.setRevisionRemainingCollateral(t, fcid, types.Siacoins(1))

	r1, r2, r3, r4, r5, r6, r7, r8, r9 := types.Hash256{1}, types.Hash256{2}, types.Hash256{3}, types.Hash256{4}, types.Hash256{5}, types.Hash256{6}, types.Hash256{7}, types.Hash256{8}, types.Hash256{9}

	// host has r1-r7, only r1 and r4 are pinned and the rest is trashed
	store.addPinnedSectors(t, hk, fcid, []types.Hash256{r1, r4})
	store.addTrashedSectors(t, hk, fcid, []types.Hash256{r2, r3, r5, r6, r7})
	_, trash, err := store.ContractSectorTrash(fcid, 100)
	if err != nil {
		t.Fatal(err)
	}
	mock := newClientMock()
	hMock := mock.host(hk)
	hMock.prices = h.Settings.Prices
	hMock.sectorRoots[fcid] = []types.Hash256{r1, r2, r3, r4, r5, r6, r7}

	store.setContractSize(t, fcid, proto.SectorSize*7)
	store.setRevisionFilesize(t, fcid, proto.SectorSize*7)
	store.setRevisionCapacity(t, fcid, proto.SectorSize*20)

	rev := contracts.NewRevisionManager(mock, cmMock, store, 1, zaptest.NewLogger(t))
	cm := contracts.NewTestContractManager(types.PublicKey{}, nil, nil, cmMock, store, mock, nil, rev, contracts.NewContractLocker(), hmMock, nil, nil, contracts.WithSectorRootsBatchSize(3))

	assertFilesize := func(n int) {
		t.Helper()
		if len(hMock.sectorRoots[fcid]) != n {
			t.Fatalf("expected host to have %d sectors, got %d", n, len(hMock.sectorRoots[fcid]))
		} else if c, _, err := store.ContractRevision(fcid); err != nil {
			t.Fatal(err)
		} else if c.Revision.Filesize != uint64(n)*proto.SectorSize {
			t.Fatalf("expected filesize %d, got %d", uint64(n)*proto.SectorSize, c.Revision.Filesize)
		}
	}

	// the tail batch frees r5, r6 and r7
	if n, next, _, err := cm.PruneContractBatch(context.Background(), fcid, math.MaxUint64, trash); err != nil {
		t.Fatal(err)
	} else if n != 3 || next != 4 {
		t.Fatalf("expected 3 pruned and next end 4, got %d %d", n, next)
	}
	assertFilesize(4)

	// migrate r3 to the same host and let the pinning loop append it with r8
	// and r9
	if moved, err := store.MigrateSector(r3, hk); err != nil {
		t.Fatal(err)
	} else if !moved {
		t.Fatal("expected r3 to be migrated")
	}
	store.addUnpinnedSectors(t, hk, []types.Hash256{r8, r9})
	if err := cm.PerformSectorPinningOnHost(context.Background(), h, zap.NewNop()); err != nil {
		t.Fatal(err)
	} else if len(hMock.appendSectorCalls) != 1 {
		t.Fatalf("expected 1 append call, got %d", len(hMock.appendSectorCalls))
	}
	assertFilesize(7)

	// r3 is pinned again, so only r2 is freed
	if n, next, _, err := cm.PruneContractBatch(context.Background(), fcid, 4, trash); err != nil {
		t.Fatal(err)
	} else if n != 1 || next != 1 {
		t.Fatalf("expected 1 pruned and next end 1, got %d %d", n, next)
	}
	assertFilesize(6)

	// the last batch frees nothing and finishes the pass
	if n, next, _, err := cm.PruneContractBatch(context.Background(), fcid, 1, trash); err != nil {
		t.Fatal(err)
	} else if n != 0 || next != 0 {
		t.Fatalf("expected 0 pruned and next end 0, got %d %d", n, next)
	}

	// assert pinned sectors are untouched
	for _, root := range []types.Hash256{r1, r3, r4, r8, r9} {
		if !slices.Contains(hMock.sectorRoots[fcid], root) {
			t.Fatalf("expected host to keep %v", root)
		}
		if got := store.getSectorContractID(t, root); got == nil || *got != fcid {
			t.Fatalf("expected %v to be pinned to %v", root, fcid)
		}
	}
}

// TestPruneContractBackfill asserts the backfill trashes the roots of an
// existing contract that aren't pinned to it and the next pass prunes them.
func TestPruneContractBackfill(t *testing.T) {
	store := newTestStore(t)
	hmMock := newHostManagerMock(store)
	cmMock := newChainManagerMock()

	h := goodHost(1)
	hk := h.PublicKey
	store.addTestHost(t, h)
	hmMock.settings[hk] = h.Settings

	fcid := store.addTestContract(t, hk, true, types.FileContractID{1})
	store.setRevisionRemainingAllowance(t, fcid, types.Siacoins(1))

	// r1 and r4 are pinned, r3 is unpinned on the host and r2 and r5 are
	// orphans that predate the trash
	r1, r2, r3, r4, r5 := types.Hash256{1}, types.Hash256{2}, types.Hash256{3}, types.Hash256{4}, types.Hash256{5}
	store.addPinnedSectors(t, hk, fcid, []types.Hash256{r1, r4})
	store.addUnpinnedSectors(t, hk, []types.Hash256{r3})

	mock := newClientMock()
	hMock := mock.host(hk)
	hMock.sectorRoots[fcid] = []types.Hash256{r1, r2, r3, r4, r5, r2}
	store.setContractSize(t, fcid, proto.SectorSize*6)
	store.setRevisionFilesize(t, fcid, proto.SectorSize*6)

	if _, err := store.Exec(t.Context(), `UPDATE contract_sectors_map SET prune_backfill_end = 9223372036854775807`); err != nil {
		t.Fatal(err)
	}
	store.scheduleContractsForPruning(t)

	rev := contracts.NewRevisionManager(mock, cmMock, store, 1, zaptest.NewLogger(t))
	cm := contracts.NewTestContractManager(types.PublicKey{}, nil, nil, cmMock, store, mock, nil, rev, contracts.NewContractLocker(), hmMock, nil, nil, contracts.WithSectorRootsBatchSize(4))

	// the backfill only trashes the roots that aren't pinned to the contract
	if err := cm.PerformContractPruningOnHost(context.Background(), h, zap.NewNop()); err != nil {
		t.Fatal(err)
	} else if len(hMock.freeSectorsCalls) != 0 {
		t.Fatalf("expected no FreeSectors calls, got %d", len(hMock.freeSectorsCalls))
	} else if end, err := store.PruneBackfillEnd(fcid); err != nil {
		t.Fatal(err)
	} else if end != 0 {
		t.Fatalf("expected the backfill to be done, got end %d", end)
	} else if stats, err := store.SectorStats(); err != nil {
		t.Fatal(err)
	} else if stats.Trashed != 3 {
		t.Fatalf("expected 3 trashed sectors, got %d", stats.Trashed)
	}

	// the backfill reschedules the contract right away and the next pass
	// prunes the orphans, r3 stays trashed until it is pinned
	if err := cm.PerformContractPruningOnHost(context.Background(), h, zap.NewNop()); err != nil {
		t.Fatal(err)
	} else if remaining := hMock.sectorRoots[fcid]; len(remaining) != 3 || !slices.Contains(remaining, r1) || !slices.Contains(remaining, r3) || !slices.Contains(remaining, r4) {
		t.Fatalf("expected remaining roots r1, r3 and r4, got %v", remaining)
	} else if stats, err := store.SectorStats(); err != nil {
		t.Fatal(err)
	} else if stats.Trashed != 1 {
		t.Fatalf("expected 1 trashed sector, got %d", stats.Trashed)
	}
}
