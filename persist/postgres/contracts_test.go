package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/contracts"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/slabs"
	"go.sia.tech/indexd/subscriber"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"lukechampine.com/frand"
)

const (
	defaultLimit = 100
	maxLimit     = 500
)

func TestContracts(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host with three contracts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)
	fcid1 := store.addTestContract(t, hk1, types.FileContractID{1})
	fcid2 := store.addTestContract(t, hk1, types.FileContractID{2})
	fcid3 := store.addTestContract(t, hk2, types.FileContractID{3})

	// mark the second one resolved so it's considered inactive
	if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateContractState(fcid2, contracts.ContractStateResolved)
	}); err != nil {
		t.Fatal(err)
	}

	// mark the third as bad so it's considered not good
	if err := store.transaction(func(ctx context.Context, tx *txn) error {
		_, err := tx.Exec(ctx, `UPDATE contracts SET good = FALSE WHERE contract_id = $1`, sqlHash256(fcid3))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// assert store returns all contracts without filters
	if css, err := store.Contracts(0, 10); err != nil {
		t.Fatal(err)
	} else if len(css) != 3 {
		t.Fatal("expected 3 contracts, got", len(css))
	}

	// assert limit and offset
	if css, err := store.Contracts(1, 1); err != nil {
		t.Fatal(err)
	} else if len(css) != 1 {
		t.Fatal("expected 1 contract, got", len(css))
	} else if css, err := store.Contracts(3, 1); err != nil {
		t.Fatal(err)
	} else if len(css) != 0 {
		t.Fatal("expected no contracts, got", len(css))
	}

	// assert ID filtering works
	if css, err := store.Contracts(0, 10, contracts.WithIDs([]types.FileContractID{fcid1, fcid2})); err != nil {
		t.Fatal(err)
	} else if len(css) != 2 {
		t.Fatal("expected 2 contracts, got", len(css))
	} else if css, err := store.Contracts(0, 10, contracts.WithIDs([]types.FileContractID{fcid3})); err != nil {
		t.Fatal(err)
	} else if len(css) != 1 {
		t.Fatal("expected 1 contract, got", len(css))
	} else if css[0].ID != fcid3 {
		t.Fatalf("expected contract %v, got %v", fcid3, css[0].ID)
	}

	// assert public key filtering works
	if css, err := store.Contracts(0, 10, contracts.WithHostKeys([]types.PublicKey{hk1})); err != nil {
		t.Fatal(err)
	} else if len(css) != 2 {
		t.Fatal("expected 2 contracts, got", len(css))
	} else if css, err := store.Contracts(0, 10, contracts.WithHostKeys([]types.PublicKey{hk2})); err != nil {
		t.Fatal(err)
	} else if len(css) != 1 {
		t.Fatal("expected 1 contract, got", len(css))
	} else if css[0].ID != fcid3 {
		t.Fatalf("expected contract %v, got %v", fcid3, css[0].ID)
	}

	// assert WithRevisable(true)
	if css, err := store.Contracts(0, 10, contracts.WithRevisable(true)); err != nil {
		t.Fatal(err)
	} else if len(css) != 2 {
		t.Fatal("expected 2 contracts, got", len(css))
	}

	// assert WithRevisable(true) + ID filtering
	if css, err := store.Contracts(0, 10, contracts.WithRevisable(true), contracts.WithIDs([]types.FileContractID{fcid2, fcid3})); err != nil {
		t.Fatal(err)
	} else if len(css) != 1 {
		t.Fatal("expected 1 contract, got", len(css))
	} else if css[0].ID != fcid3 {
		t.Fatalf("expected contract %v, got %v", fcid3, css[0].ID)
	}

	// assert WithRevisable(false)
	if css, err := store.Contracts(0, 10, contracts.WithRevisable(false)); err != nil {
		t.Fatal(err)
	} else if len(css) != 1 {
		t.Fatal("expected 1 contract, got", len(css))
	} else if css[0].ID != fcid2 {
		t.Fatalf("expected contract %v, got %v", fcid2, css[0].ID)
	}

	// assert WithRevisable(true) + WithGood(true)
	if css, err := store.Contracts(0, 10, contracts.WithRevisable(true), contracts.WithGood(true)); err != nil {
		t.Fatal(err)
	} else if len(css) != 1 {
		t.Fatal("expected 1 contract, got", len(css))
	} else if css[0].ID != fcid1 {
		t.Fatalf("expected contract %v, got %v", fcid1, css[0].ID)
	}

	// assert WithRevisable(true) takes into account renewed_to
	fcid4 := types.FileContractID{4}
	if err := store.AddRenewedContract(fcid1, fcid4, newTestRevision(hk1), types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
		t.Fatal(err)
	} else if css, err := store.Contracts(0, 10, contracts.WithRevisable(true), contracts.WithGood(true)); err != nil {
		t.Fatal(err)
	} else if len(css) != 1 {
		t.Fatal("expected 1 contract, got", len(css))
	} else if css[0].ID != fcid4 {
		t.Fatalf("expected contract %v, got %v", fcid4, css[0].ID)
	}

	updateContract := func(id types.FileContractID, column string, value any) {
		t.Helper()

		switch column {
		case "initial_allowance",
			"remaining_allowance",
			"total_collateral",
			"used_collateral",
			"contract_price",
			"miner_fee",
			"append_sector_spending",
			"free_sector_spending",
			"fund_account_spending",
			"sector_roots_spending":
			value = sqlCurrency(value.(types.Currency))
		case "renewed_from", "renewed_to":
			value = sqlHash256(value.(types.FileContractID))
		}

		res, err := store.pool.Exec(t.Context(), fmt.Sprintf(`UPDATE contracts SET %s = $1 WHERE contract_id = $2`, column), value, sqlHash256(id))
		if err != nil {
			t.Fatal(err)
		} else if res.RowsAffected() != 1 {
			t.Fatalf("expected 1 row to be affected, got %d", res.RowsAffected())
		}
	}

	assertContractsOrder := func(ids []types.FileContractID, opts ...contracts.ContractQueryOpt) {
		t.Helper()

		idFilter := contracts.WithIDs(append([]types.FileContractID(nil), ids...))
		queryOpts := append([]contracts.ContractQueryOpt{idFilter}, opts...)
		cs, err := store.Contracts(0, len(ids), queryOpts...)
		if err != nil {
			t.Fatal(err)
		} else if len(cs) != len(ids) {
			t.Fatalf("expected %d contracts, got %d", len(ids), len(cs))
		}
		for i, contract := range cs {
			if contract.ID != ids[i] {
				t.Fatalf("expected contract %v at index %d, got %v", ids[i], i, contract.ID)
			}
		}
	}

	sortCases := []struct {
		name   string
		column string
		low    any
		high   any
	}{
		{"formation", "formation", time.Unix(10, 0), time.Unix(20, 0)},
		{"nextPrune", "next_prune", time.Unix(30, 0), time.Unix(40, 0)},
		{"lastBroadcastAttempt", "last_broadcast_attempt", time.Unix(50, 0), time.Unix(60, 0)},
		{"revisionNumber", "revision_number", int64(1), int64(2)},
		{"proofHeight", "proof_height", int64(100), int64(200)},
		{"expirationHeight", "expiration_height", int64(300), int64(400)},
		{"capacity", "capacity", int64(500), int64(600)},
		{"size", "size", int64(700), int64(800)},
		{"initialAllowance", "initial_allowance", types.NewCurrency64(1), types.NewCurrency64(2)},
		{"remainingAllowance", "remaining_allowance", types.NewCurrency64(3), types.NewCurrency64(4)},
		{"totalCollateral", "total_collateral", types.NewCurrency64(5), types.NewCurrency64(6)},
		{"usedCollateral", "used_collateral", types.NewCurrency64(7), types.NewCurrency64(8)},
		{"contractPrice", "contract_price", types.NewCurrency64(9), types.NewCurrency64(10)},
		{"minerFee", "miner_fee", types.NewCurrency64(11), types.NewCurrency64(12)},
		{"good", "good", false, true},
		{"state", "state", int16(0), int16(4)},
		{"spending.appendSector", "append_sector_spending", types.NewCurrency64(13), types.NewCurrency64(14)},
		{"spending.freeSector", "free_sector_spending", types.NewCurrency64(15), types.NewCurrency64(16)},
		{"spending.fundAccount", "fund_account_spending", types.NewCurrency64(17), types.NewCurrency64(18)},
		{"spending.sectorRoots", "sector_roots_spending", types.NewCurrency64(19), types.NewCurrency64(20)},
	}
	for _, tc := range sortCases {
		switch tc.name {
		case "capacity":
			updateContract(fcid1, "size", int64(0))
			updateContract(fcid3, "size", int64(0))
		case "size":
			updateContract(fcid1, "capacity", int64(1000))
			updateContract(fcid3, "capacity", int64(1000))
		case "usedCollateral":
			updateContract(fcid1, "total_collateral", types.NewCurrency64(100))
			updateContract(fcid3, "total_collateral", types.NewCurrency64(200))
		}

		updateContract(fcid1, tc.column, tc.low)
		updateContract(fcid3, tc.column, tc.high)
		assertContractsOrder([]types.FileContractID{fcid1, fcid3}, contracts.WithSorting(tc.name, false))
		assertContractsOrder([]types.FileContractID{fcid3, fcid1}, contracts.WithSorting(tc.name, true))
	}

	assertContractsOrder([]types.FileContractID{fcid1, fcid3}, contracts.WithSorting("id", false))
	assertContractsOrder([]types.FileContractID{fcid3, fcid1}, contracts.WithSorting("id", true))

	if bytes.Compare(hk1[:], hk2[:]) < 0 {
		assertContractsOrder([]types.FileContractID{fcid1, fcid3}, contracts.WithSorting("hostKey", false))
		assertContractsOrder([]types.FileContractID{fcid3, fcid1}, contracts.WithSorting("hostKey", true))
	} else {
		assertContractsOrder([]types.FileContractID{fcid3, fcid1}, contracts.WithSorting("hostKey", false))
		assertContractsOrder([]types.FileContractID{fcid1, fcid3}, contracts.WithSorting("hostKey", true))
	}

	fcid5 := types.FileContractID{5}
	if err := store.AddRenewedContract(fcid3, fcid5, newTestRevision(hk2), types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
		t.Fatal(err)
	}

	renewedFromAsc := []types.FileContractID{fcid4, fcid5}
	if bytes.Compare(fcid1[:], fcid3[:]) > 0 {
		renewedFromAsc = []types.FileContractID{fcid5, fcid4}
	}
	assertContractsOrder(renewedFromAsc, contracts.WithSorting("renewedFrom", false))
	assertContractsOrder([]types.FileContractID{renewedFromAsc[1], renewedFromAsc[0]}, contracts.WithSorting("renewedFrom", true))

	renewedToAsc := []types.FileContractID{fcid1, fcid3}
	if bytes.Compare(fcid4[:], fcid5[:]) > 0 {
		renewedToAsc = []types.FileContractID{fcid3, fcid1}
	}
	assertContractsOrder(renewedToAsc, contracts.WithSorting("renewedTo", false))
	assertContractsOrder([]types.FileContractID{renewedToAsc[1], renewedToAsc[0]}, contracts.WithSorting("renewedTo", true))

	if _, err := store.Contracts(0, 10, contracts.WithSorting("does.not.exist", false)); !errors.Is(err, contracts.ErrInvalidSortField) {
		t.Fatalf("expected ErrInvalidSortField, got %v", err)
	}
}

func TestContractElement(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host
	hk := store.addTestHost(t)

	// assert contract element is not found
	_, err := store.ContractElement(types.FileContractID(hk))
	if !errors.Is(err, contracts.ErrNotFound) {
		t.Fatal(err)
	}

	// add a contract and an element
	fcid := store.addTestContract(t, hk)
	if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateContractElements(types.V2FileContractElement{
			ID: fcid,
			StateElement: types.StateElement{
				LeafIndex:   1,
				MerkleProof: []types.Hash256{{1}},
			},
			V2FileContract: types.V2FileContract{
				ExpirationHeight: 100,
				HostPublicKey:    hk,
			},
		})
	}); err != nil {
		t.Fatal(err)
	}

	// assert contract element is found
	_, err = store.ContractElement(fcid)
	if err != nil {
		t.Fatal(err)
	}
}

func TestContractElementsForBroadcast(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host
	hk := store.addTestHost(t)

	// add a contract
	fcid := store.addTestContract(t, hk, types.FileContractID{1})
	revision, _, err := store.ContractRevision(fcid)
	if err != nil {
		t.Fatal(err)
	}

	// helper to assert contracts to broadcast
	assertContractsToBroadcast := func(maxBlocksSinceExpiry uint64, n int) {
		t.Helper()
		fces, err := store.ContractElementsForBroadcast(maxBlocksSinceExpiry)
		if err != nil {
			t.Fatal(err)
		} else if len(fces) != n {
			t.Fatalf("expected %d contracts to broadcast, got %d", n, len(fces))
		}
	}

	// set height to 10 blocks after expiration
	err = store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateLastScannedIndex(types.ChainIndex{Height: revision.Revision.ExpirationHeight + 10})
	})
	if err != nil {
		t.Fatal(err)
	}

	// no contracts to broadcast since we haven't added the element yet
	assertContractsToBroadcast(1, 0)

	fce := types.V2FileContractElement{
		ID:             fcid,
		StateElement:   types.StateElement{LeafIndex: 1, MerkleProof: []types.Hash256{{1}}},
		V2FileContract: revision.Revision,
	}

	// add contract element, 1 contract to broadcast
	err = store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return errors.Join(
			tx.UpdateContractElements(fce),
			tx.UpdateContractState(fcid, contracts.ContractStateActive),
		)
	})
	if err != nil {
		t.Fatal(err)
	}

	assertContractsToBroadcast(11, 0) // still within bounds
	assertContractsToBroadcast(10, 1) // not within bounds

	// assert fce matches expected
	fces, err := store.ContractElementsForBroadcast(10)
	if err != nil {
		t.Fatal(err)
	} else if len(fces) != 1 {
		t.Fatalf("expected 1 contract to broadcast, got %d", len(fces))
	} else if !reflect.DeepEqual(fces[0], fce) {
		t.Fatalf("mismatch: \n%+v\n%+v", fce, fces[0])
	}

	// assert contract state are taken into account
	for _, state := range []contracts.ContractState{contracts.ContractStatePending, contracts.ContractStateResolved, contracts.ContractStateRejected} {
		if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
			return tx.UpdateContractState(fcid, state)
		}); err != nil {
			t.Fatal(err)
		}
		assertContractsToBroadcast(10, 0)
	}
	// assert renewed_to is taken into account
	if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateContractState(fcid, contracts.ContractStateActive)
	}); err != nil {
		t.Fatal(err)
	}
	assertContractsToBroadcast(10, 1)
	fcid2 := types.FileContractID{2}
	if err := store.AddRenewedContract(fcid, fcid2, newTestRevision(hk), types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
		t.Fatal(err)
	}
	assertContractsToBroadcast(10, 0)
}

func TestContractsForBroadcasting(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host with two contracts
	hk := store.addTestHost(t)
	fcid1 := store.addTestContract(t, hk, types.FileContractID{1})
	fcid2 := store.addTestContract(t, hk, types.FileContractID{2})

	// tweak timestamp to assert order next
	now := time.Now()
	store.transaction(func(ctx context.Context, tx *txn) error {
		_, err1 := tx.Exec(ctx, `UPDATE contracts SET last_broadcast_attempt = $1 WHERE contract_id = $2`, now.Add(-1*time.Minute), sqlHash256(fcid1))
		_, err2 := tx.Exec(ctx, `UPDATE contracts SET last_broadcast_attempt = $1 WHERE contract_id = $2`, now.Add(-2*time.Minute), sqlHash256(fcid2))
		return errors.Join(err1, err2)
	})

	// assert both are returned
	res, err := store.ContractsForBroadcasting(now, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(res) != 2 {
		t.Fatalf("expected 2 contracts, got %d", len(res))
	} else if res[0] != fcid2 || res[1] != fcid1 {
		t.Fatalf("expected %v, %v, got %v, %v", fcid2, fcid1, res[0], res[1])
	}

	// assert limit is respected
	res, err = store.ContractsForBroadcasting(now, 1)
	if err != nil {
		t.Fatal(err)
	} else if len(res) != 1 {
		t.Fatalf("expected 1 contract, got %d", len(res))
	}

	// mark broadcast attempt
	err = store.MarkBroadcastAttempt(res[0])
	if err != nil {
		t.Fatal(err)
	}

	// assert only one gets returned
	res, err = store.ContractsForBroadcasting(now, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(res) != 1 {
		t.Fatalf("expected 1 contracts, got %d", len(res))
	}

	// renew the contract
	if err := store.AddRenewedContract(res[0], types.FileContractID{9, 9, 9}, newTestRevision(hk), types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
		t.Fatal(err)
	}

	// assert none are returned
	res, err = store.ContractsForBroadcasting(now, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(res) != 0 {
		t.Fatalf("expected 0 contracts, got %d", len(res))
	}
}

func TestContractsForFunding(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	const maxContractSize = 1 << 40

	updateAllowance := func(contractID types.FileContractID, allowance types.Currency) {
		t.Helper()
		_, err := store.pool.Exec(t.Context(), `UPDATE contracts SET initial_allowance = $1, remaining_allowance = $1 WHERE contract_id = $2`, sqlCurrency(allowance), sqlHash256(contractID))
		if err != nil {
			t.Fatal(err)
		}
	}

	// add two hosts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)

	// add four contracts for h1
	fcid1 := store.addTestContract(t, hk1, types.FileContractID{1})
	fcid2 := store.addTestContract(t, hk1, types.FileContractID{2})
	fcid3 := store.addTestContract(t, hk1, types.FileContractID{3})
	fcid4 := store.addTestContract(t, hk1, types.FileContractID{4})

	// update their allowance
	updateAllowance(fcid1, types.Siacoins(1))
	updateAllowance(fcid2, types.Siacoins(3))
	updateAllowance(fcid3, types.Siacoins(2))
	updateAllowance(fcid4, types.ZeroCurrency)

	// assert only 3 contracts are returned for h1, in order, the fourth has no
	// remaining allowance and h2 doesn't have contracts yet
	if fcids, err := store.ContractsForFunding(hk1, maxContractSize, 10); err != nil {
		t.Fatal("unexpected", err)
	} else if len(fcids) != 3 {
		t.Fatalf("expected 3 contract, got %d", len(fcids))
	} else if fcids[0] != fcid2 {
		t.Fatalf("expected contract %v, got %v", fcid2, fcids[0])
	} else if fcids[1] != fcid3 {
		t.Fatalf("expected contract %v, got %v", fcid3, fcids[1])
	} else if fcids[2] != fcid1 {
		t.Fatalf("expected contract %v, got %v", fcid1, fcids[2])
	} else if fcids, err := store.ContractsForFunding(hk1, maxContractSize, 1); err != nil {
		t.Fatal("unexpected", err)
	} else if len(fcids) != 1 {
		t.Fatalf("expected 1 contract, got %d", len(fcids))
	} else if fcids, err := store.ContractsForFunding(hk2, maxContractSize, 10); err != nil {
		t.Fatal("unexpected", err)
	} else if len(fcids) != 0 {
		t.Fatalf("expected no contracts, got %d", len(fcids))
	}

	// mark first contract as resolved
	if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateContractState(fcid1, contracts.ContractStateResolved)
	}); err != nil {
		t.Fatal(err)
	}

	// mark second one as bad
	if err := store.transaction(func(ctx context.Context, tx *txn) error {
		_, err := tx.Exec(ctx, `UPDATE contracts SET good = FALSE WHERE contract_id = $1`, sqlHash256(fcid2))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// add a contract for h2 with allowance
	fcid5 := store.addTestContract(t, hk2, types.FileContractID{5})
	updateAllowance(fcid5, types.Siacoins(1))

	// assert we have only one contract for h1 now, and one on h2
	if fcids, err := store.ContractsForFunding(hk1, maxContractSize, 10); err != nil {
		t.Fatal("unexpected", err)
	} else if len(fcids) != 1 {
		t.Fatalf("expected 1 contract, got %d", len(fcids))
	} else if fcids[0] != fcid3 {
		t.Fatalf("expected contract %v, got %v", fcid3, fcids[0])
	} else if fcids, err := store.ContractsForFunding(hk2, maxContractSize, 10); err != nil {
		t.Fatal("unexpected", err)
	} else if len(fcids) != 1 {
		t.Fatalf("expected 1 contract, got %d", len(fcids))
	} else if fcids[0] != fcid5 {
		t.Fatalf("expected contract %v, got %v", fcid5, fcids[0])
	}

	// assert contracts that reached the max size are not returned
	if _, err := store.pool.Exec(t.Context(), `UPDATE contracts SET capacity = $1, size = $1 WHERE contract_id = $2`, proto.SectorSize, sqlHash256(fcid5)); err != nil {
		t.Fatal(err)
	} else if fcids, err := store.ContractsForFunding(hk2, proto.SectorSize, 10); err != nil {
		t.Fatal("unexpected", err)
	} else if len(fcids) != 0 {
		t.Fatalf("expected no contracts, got %d", len(fcids))
	} else if fcids, err := store.ContractsForFunding(hk2, proto.SectorSize+1, 10); err != nil {
		t.Fatal("unexpected", err)
	} else if len(fcids) != 1 {
		t.Fatalf("expected 1 contract, got %d", len(fcids))
	}
}

func TestContractsForPinning(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	addContract := func(hk types.PublicKey, fcid types.FileContractID, allowance types.Currency, size, capacity uint64, state contracts.ContractState, good bool) {
		t.Helper()
		store.addTestContract(t, hk, fcid)
		query := `UPDATE contracts SET size = $1, capacity = $2, state = $3, good = $4, initial_allowance = $5, remaining_allowance = $5 WHERE contract_id = $6`
		_, err := store.pool.Exec(t.Context(), query, size, capacity, sqlContractState(state), good, sqlCurrency(allowance), sqlHash256(fcid))
		if err != nil {
			t.Fatal(err)
		}
	}

	// add two hosts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)

	// add contracts for h1
	const maxContractSize = 499
	addContract(hk1, types.FileContractID{1}, types.ZeroCurrency, 100, 100, contracts.ContractStateActive, true)       // no allowance
	addContract(hk1, types.FileContractID{2}, types.NewCurrency64(1), 100, 100, contracts.ContractStateResolved, true) // resolved
	addContract(hk1, types.FileContractID{3}, types.NewCurrency64(1), 100, 100, contracts.ContractStateActive, false)  // bad
	addContract(hk1, types.FileContractID{4}, types.NewCurrency64(1), 500, 500, contracts.ContractStateActive, true)   // too big
	addContract(hk1, types.FileContractID{5}, types.NewCurrency64(1), 100, 100, contracts.ContractStateActive, true)   // ok - low capacity
	addContract(hk1, types.FileContractID{6}, types.NewCurrency64(1), 300, 400, contracts.ContractStateActive, true)   // ok - matching capacity - large contract
	addContract(hk1, types.FileContractID{7}, types.NewCurrency64(1), 200, 400, contracts.ContractStateActive, true)   // ok - matching capacity - smaller contract

	// add contracts for h2
	addContract(hk2, types.FileContractID{8}, types.NewCurrency64(1), 100, 100, contracts.ContractStateActive, true) // ok

	// assert contracts for pinning for h1
	contractIDs, err := store.ContractsForPinning(hk1, maxContractSize)
	if err != nil {
		t.Fatal(err)
	} else if len(contractIDs) != 3 {
		t.Fatalf("expected 3 contracts, got %d", len(contractIDs))
	} else if contractIDs[0] != (types.FileContractID{7}) {
		t.Fatalf("expected contract %v, got %v", types.FileContractID{7}, contractIDs[0])
	} else if contractIDs[1] != (types.FileContractID{6}) {
		t.Fatalf("expected contract %v, got %v", types.FileContractID{6}, contractIDs[1])
	} else if contractIDs[2] != (types.FileContractID{5}) {
		t.Fatalf("expected contract %v, got %v", types.FileContractID{5}, contractIDs[2])
	}

	// assert contracts for pinning for h2
	contractIDs, err = store.ContractsForPinning(hk2, maxContractSize)
	if err != nil {
		t.Fatal(err)
	} else if len(contractIDs) != 1 {
		t.Fatalf("expected 1 contract, got %d", len(contractIDs))
	} else if contractIDs[0] != (types.FileContractID{8}) {
		t.Fatalf("expected contract %v, got %v", types.FileContractID{8}, contractIDs[0])
	}
}

func TestContractsForPruning(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	addContract := func(hk types.PublicKey, fcid types.FileContractID, allowance types.Currency, size uint64, state contracts.ContractState, good bool, nextPrune time.Time) {
		t.Helper()
		store.addTestContract(t, hk, fcid)
		query := `UPDATE contracts SET state = $1, good = $2, size = $3, capacity = $4, next_prune = $5, initial_allowance = $6, remaining_allowance = $6 WHERE contract_id = $7`
		_, err := store.pool.Exec(t.Context(), query, sqlContractState(state), good, size, size, nextPrune, sqlCurrency(allowance), sqlHash256(fcid))
		if err != nil {
			t.Fatal(err)
		}
	}

	// add two hosts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)

	now := time.Now().Round(time.Microsecond).Add(-time.Microsecond)
	tomorrow := now.Add(24 * time.Hour)

	// add contracts for h1
	addContract(hk1, types.FileContractID{1}, types.ZeroCurrency, 100, contracts.ContractStateActive, true, now)          // no allowance
	addContract(hk1, types.FileContractID{2}, types.NewCurrency64(1), 100, contracts.ContractStateResolved, true, now)    // resolved
	addContract(hk1, types.FileContractID{3}, types.NewCurrency64(1), 100, contracts.ContractStateActive, false, now)     // bad
	addContract(hk1, types.FileContractID{4}, types.NewCurrency64(1), 100, contracts.ContractStateActive, true, tomorrow) // pruned recently
	addContract(hk1, types.FileContractID{5}, types.NewCurrency64(1), 100, contracts.ContractStateActive, true, now)      // ok - small size
	addContract(hk1, types.FileContractID{6}, types.NewCurrency64(1), 200, contracts.ContractStateActive, true, now)      // ok - big size

	// add contracts for h2
	addContract(hk2, types.FileContractID{7}, types.NewCurrency64(1), 100, contracts.ContractStateActive, true, now) // ok

	addContract(hk2, types.FileContractID{8}, types.NewCurrency64(1), 100, contracts.ContractStateActive, true, now) // no trashed sectors

	// trash a sector on every contract except contract 8
	for i := range byte(7) {
		if err := store.AddSectorTrash(types.FileContractID{i + 1}, []types.Hash256{{1}}); err != nil {
			t.Fatal(err)
		}
	}

	// assert contracts for pruning for h1
	contractIDs, err := store.ContractsForPruning(hk1)
	if err != nil {
		t.Fatal(err)
	} else if len(contractIDs) != 2 {
		t.Fatalf("expected 2 contracts, got %d", len(contractIDs))
	} else if contractIDs[0] != (types.FileContractID{6}) {
		t.Fatalf("expected contract %v, got %v", types.FileContractID{6}, contractIDs[0])
	} else if contractIDs[1] != (types.FileContractID{5}) {
		t.Fatalf("expected contract %v, got %v", types.FileContractID{5}, contractIDs[1])
	}

	// assert contracts for pruning for h2
	contractIDs, err = store.ContractsForPruning(hk2)
	if err != nil {
		t.Fatal(err)
	} else if len(contractIDs) != 1 {
		t.Fatalf("expected 1 contract, got %d", len(contractIDs))
	} else if contractIDs[0] != (types.FileContractID{7}) {
		t.Fatalf("expected contract %v, got %v", types.FileContractID{7}, contractIDs[0])
	}
}

func TestPrunableContractRoots(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add account
	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add two hosts
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)

	// add a contract for each host and a second contract on host 1
	fcid1 := store.addTestContract(t, hk1, types.FileContractID{1})
	fcid2 := store.addTestContract(t, hk2, types.FileContractID{2})
	fcid3 := store.addTestContract(t, hk1, types.FileContractID{3})

	// prepare roots
	roots := []types.Hash256{
		frand.Entropy256(),
		frand.Entropy256(),
		frand.Entropy256(),
		frand.Entropy256(),
	}

	// pin two slabs to add sectors
	_, err := store.PinSlabs(account, time.Now(), slabs.SlabPinParams{
		EncryptionKey: [32]byte{},
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{Root: roots[0], HostKey: hk1},
			{Root: roots[2], HostKey: hk2},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	slabIDs, err := store.PinSlabs(account, time.Now(), slabs.SlabPinParams{
		EncryptionKey: [32]byte{},
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{Root: roots[1], HostKey: hk1},
			{Root: roots[3], HostKey: hk2},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	slabID := slabIDs[0]

	// freshly pinned slabs shouldn't have prunable roots
	if prunable, err := store.PrunableContractRoots(fcid1, roots[:2]); err != nil {
		t.Fatal(err)
	} else if len(prunable) != 0 {
		t.Fatalf("unexpected prunable roots, %+v", prunable)
	} else if prunable, err := store.PrunableContractRoots(fcid2, roots[2:]); err != nil {
		t.Fatal(err)
	} else if len(prunable) != 0 {
		t.Fatalf("unexpected prunable roots, %+v", prunable)
	}

	// unpinned sectors on another host are prunable
	if prunable, err := store.PrunableContractRoots(fcid1, roots[2:]); err != nil {
		t.Fatal(err)
	} else if len(prunable) != 2 {
		t.Fatalf("unexpected prunable roots, %+v", prunable)
	}

	// pin sectors for h1
	if sectors, err := store.UnpinnedSectors(hk1, 10); err != nil {
		t.Fatal(err)
	} else if err := store.PinSectors(fcid1, sectors); err != nil {
		t.Fatal(err)
	}

	// pin sectors for h2
	if sectors, err := store.UnpinnedSectors(hk2, 10); err != nil {
		t.Fatal(err)
	} else if err := store.PinSectors(fcid2, sectors); err != nil {
		t.Fatal(err)
	}

	// assert there are still no prunable roots for either contract after
	// pinning
	if prunable, err := store.PrunableContractRoots(fcid1, roots[:2]); err != nil {
		t.Fatal(err)
	} else if len(prunable) != 0 {
		t.Fatalf("unexpected prunable roots, %+v", prunable)
	} else if prunable, err := store.PrunableContractRoots(fcid2, roots[2:]); err != nil {
		t.Fatal(err)
	} else if len(prunable) != 0 {
		t.Fatalf("unexpected prunable roots, %+v", prunable)
	}

	// sectors pinned to another contract are prunable, even on the same host
	if prunable, err := store.PrunableContractRoots(fcid3, roots[:2]); err != nil {
		t.Fatal(err)
	} else if len(prunable) != 2 {
		t.Fatalf("unexpected prunable roots, %+v", prunable)
	} else if prunable, err := store.PrunableContractRoots(fcid1, roots[2:]); err != nil {
		t.Fatal(err)
	} else if len(prunable) != 2 {
		t.Fatalf("unexpected prunable roots, %+v", prunable)
	}

	// unpin the second slab to remove sectors for both hosts
	if err := store.UnpinSlab(account, slabID); err != nil {
		t.Fatal(err)
	}
	// unpinning queues the slab for background deletion; prune it so the
	// sectors are actually removed and become prunable
	store.pruneAllDeletedSlabs(t)

	// assert prunable roots for both contracts
	if prunable, err := store.PrunableContractRoots(fcid1, roots[:2]); err != nil {
		t.Fatal(err)
	} else if len(prunable) != 1 || prunable[0] != roots[1] {
		t.Fatalf("unexpected prunable roots, %+v", prunable)
	} else if prunable, err := store.PrunableContractRoots(fcid2, roots[2:]); err != nil {
		t.Fatal(err)
	} else if len(prunable) != 1 || prunable[0] != roots[3] {
		t.Fatalf("unexpected prunable roots, %+v", prunable)
	}

	assertTrashed := func(n int64) {
		t.Helper()
		if stats, err := store.SectorStats(); err != nil {
			t.Fatal(err)
		} else if stats.Trashed != n {
			t.Fatalf("expected %d trashed sectors, got %d", n, stats.Trashed)
		}
	}

	// assert deleting the slab only trashed its sectors on their contracts
	if trash := store.contractTrash(t, fcid1); len(trash) != 1 {
		t.Fatalf("unexpected trash on contract 1: %v", trash)
	} else if _, ok := trash[roots[1]]; !ok {
		t.Fatalf("unexpected trash on contract 1: %v", trash)
	} else if trash := store.contractTrash(t, fcid2); len(trash) != 1 {
		t.Fatalf("unexpected trash on contract 2: %v", trash)
	} else if _, ok := trash[roots[3]]; !ok {
		t.Fatalf("unexpected trash on contract 2: %v", trash)
	}
	assertTrashed(2)

	// unpinning a sector twice keeps a single trash entry
	if err := store.MarkSectorsLost(hk1, roots[:1]); err != nil {
		t.Fatal(err)
	} else if err := store.PinSectors(fcid1, roots[:1]); err != nil {
		t.Fatal(err)
	} else if err := store.MarkSectorsLost(hk1, roots[:1]); err != nil {
		t.Fatal(err)
	} else if trash := store.contractTrash(t, fcid1); len(trash) != 2 {
		t.Fatalf("expected 2 trashed sectors on contract 1, got %v", trash)
	}
	assertTrashed(3)

	// deleting the oldest root's trash only removes its entry
	if trash, err := store.ContractSectorTrash(fcid1, math.MaxInt64, 1); err != nil {
		t.Fatal(err)
	} else if id, ok := trash[roots[1]]; len(trash) != 1 || !ok {
		t.Fatalf("expected root 1, got %v", trash)
	} else if err := store.DeleteSectorTrash(fcid1, []int64{id}); err != nil {
		t.Fatal(err)
	} else if trash := store.contractTrash(t, fcid1); len(trash) != 1 {
		t.Fatalf("expected 1 trashed sector on contract 1, got %v", trash)
	}
	assertTrashed(2)

	// trashing a root again during a walk gives it a new ID, so deleting
	// the walk's trash keeps it
	if trash := store.contractTrash(t, fcid1); len(trash) != 1 {
		t.Fatalf("expected 1 trashed sector on contract 1, got %v", trash)
	} else if err := store.AddSectorTrash(fcid1, slices.Collect(maps.Keys(trash))); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteSectorTrash(fcid1, slices.Collect(maps.Values(trash))); err != nil {
		t.Fatal(err)
	} else if retrashed := store.contractTrash(t, fcid1); len(retrashed) != 1 || maps.Equal(trash, retrashed) {
		t.Fatalf("expected the trash entry to survive with a new ID, got %v", retrashed)
	}
	assertTrashed(2)

	// renew the contract and assert the trash moved to the renewed contract
	renewedTo := types.FileContractID{4}
	if err := store.AddRenewedContract(fcid1, renewedTo, newTestRevision(hk1), types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
		t.Fatal(err)
	} else if trash := store.contractTrash(t, fcid1); len(trash) != 0 {
		t.Fatalf("expected no trash on the original contract, got %v", trash)
	} else if trash := store.contractTrash(t, renewedTo); len(trash) != 1 {
		t.Fatalf("expected 1 trashed sector on the renewed contract, got %v", trash)
	}

	// delete the renewed contract and assert its trash is deleted with it
	if err := store.DeleteContract(renewedTo); err != nil {
		t.Fatal(err)
	}
	assertTrashed(1)
}

func TestPruneExpiredContractElements(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host
	hk := store.addTestHost(t)

	addContract := func(expirationHeight uint64) types.FileContractID {
		t.Helper()
		var contractID types.FileContractID
		frand.Read(contractID[:])

		revision := newTestRevision(hk)
		revision.ExpirationHeight = expirationHeight
		if err := store.AddFormedContract(hk, contractID, revision, types.ZeroCurrency, types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
			t.Fatal(err)
		}
		if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
			return tx.UpdateContractElements(types.V2FileContractElement{
				ID: contractID,
			})
		}); err != nil {
			t.Fatal(err)
		}
		return contractID
	}

	assertContracts := func(contractIDs []types.FileContractID) {
		t.Helper()
		_ = store.UpdateChainState(func(tx subscriber.UpdateTx) error {
			fces, err := tx.ContractElements()
			if err != nil {
				t.Fatal(err)
			} else if len(fces) != len(contractIDs) {
				t.Fatalf("expected %d contracts, got %d", len(contractIDs), len(fces))
			}
		outer:
			for _, c := range fces {
				for _, id := range contractIDs {
					if c.ID == id {
						continue outer
					}
				}
				t.Fatalf("contract %v is missing", c.ID)
			}
			return nil
		})
	}

	// set height to block 12
	bh := uint64(12)
	if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateLastScannedIndex(types.ChainIndex{Height: bh})
	}); err != nil {
		t.Fatal(err)
	}

	// add 3 contracts at different expiration heights
	c1 := addContract(10)
	c2 := addContract(11)
	c3 := addContract(12)

	// prune with a buffer of 3, should not prune anything
	if err := store.PruneExpiredContractElements(3); err != nil {
		t.Fatal(err)
	}
	assertContracts([]types.FileContractID{c1, c2, c3})

	// prune with a buffer of 1, should prune c1 and c2
	if err := store.PruneExpiredContractElements(1); err != nil {
		t.Fatal(err)
	}
	assertContracts([]types.FileContractID{c3})

	// prune with a buffer of 0 to prune c3 too
	if err := store.PruneExpiredContractElements(0); err != nil {
		t.Fatal(err)
	}
	assertContracts([]types.FileContractID{})

	// assert only the elements got pruned but the contracts remain
	if err := store.transaction(func(ctx context.Context, tx *txn) error {
		var count int
		err := tx.QueryRow(ctx, "SELECT COUNT(*) FROM contracts").Scan(&count)
		if err != nil {
			return err
		} else if count != 3 {
			t.Fatalf("expected 3 contracts, got %d", count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPruneContractSectorsMap(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host
	hk := store.addTestHost(t)

	addContract := func(expirationHeight uint64) types.FileContractID {
		t.Helper()
		var contractID types.FileContractID
		frand.Read(contractID[:])

		revision := newTestRevision(hk)
		revision.ExpirationHeight = expirationHeight
		if err := store.AddFormedContract(hk, contractID, revision, types.ZeroCurrency, types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
			t.Fatal(err)
		}
		return contractID
	}

	assertContracts := func(contractIDs []types.FileContractID) {
		t.Helper()
		rows, err := store.pool.Query(t.Context(), "SELECT contract_id FROM contract_sectors_map")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var readIDs []types.FileContractID
		for rows.Next() {
			var id types.FileContractID
			if err := rows.Scan((*sqlHash256)(&id)); err != nil {
				t.Fatal(err)
			}
			readIDs = append(readIDs, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		} else if len(readIDs) != len(contractIDs) {
			t.Fatalf("expected %d contracts, got %d", len(contractIDs), len(readIDs))
		}

	outer:
		for _, readID := range readIDs {
			for _, id := range contractIDs {
				if readID == id {
					continue outer
				}
			}
			t.Fatalf("contract %v is missing", readID)
		}
	}

	// set height to block 12
	bh := uint64(12)
	if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateLastScannedIndex(types.ChainIndex{Height: bh})
	}); err != nil {
		t.Fatal(err)
	}

	// add 3 contracts at different expiration heights
	c1 := addContract(10)
	c2 := addContract(11)
	c3 := addContract(12)

	// all of them should be in the map
	assertContracts([]types.FileContractID{c1, c2, c3})

	// prune with a buffer of 3, should not prune anything
	if err := store.PruneContractSectorsMap(t.Context(), 3); err != nil {
		t.Fatal(err)
	}
	assertContracts([]types.FileContractID{c1, c2, c3})

	// prune with a buffer of 1, should prune c1 and c2
	if err := store.PruneContractSectorsMap(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	assertContracts([]types.FileContractID{c3})

	// prune with a buffer of 0 to prune c3 too
	if err := store.PruneContractSectorsMap(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	assertContracts([]types.FileContractID{})

	// assert only the map got pruned but the contracts remain
	if err := store.transaction(func(ctx context.Context, tx *txn) error {
		var count int
		err := tx.QueryRow(ctx, "SELECT COUNT(*) FROM contracts").Scan(&count)
		if err != nil {
			return err
		} else if count != 3 {
			t.Fatalf("expected 3 contracts, got %d", count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestPruneContractSectorsMapBatches asserts that sectors are pruned across
// multiple batches and that locked sectors are left for the next call.
func TestPruneContractSectorsMapBatches(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a contract, the test revision expires at height 800
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)
	setScannedHeight(t, store, 800)

	// pin enough sectors for multiple batches
	const n = 2500
	if err := store.transaction(func(ctx context.Context, tx *txn) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO sectors (sector_root, host_id, contract_sectors_map_id, next_integrity_check)
			SELECT sha256(i::text::bytea), c.host_id, csm.id, NOW()
			FROM generate_series(1, $1::int) i, contract_sectors_map csm
			INNER JOIN contracts c ON c.contract_id = csm.contract_id`, n); err != nil {
			return err
		}
		return incrementNumPinnedSectors(ctx, tx, n)
	}); err != nil {
		t.Fatal(err)
	}

	assertPruned := func(pinned, maps int64) {
		t.Helper()
		var gotPinned, gotMaps int64
		if err := store.pool.QueryRow(t.Context(), `SELECT
			(SELECT COUNT(*) FROM sectors WHERE contract_sectors_map_id IS NOT NULL),
			(SELECT COUNT(*) FROM contract_sectors_map)`).Scan(&gotPinned, &gotMaps); err != nil {
			t.Fatal(err)
		} else if gotPinned != pinned || gotMaps != maps {
			t.Fatalf("expected %d pinned sectors and %d maps, got %d and %d", pinned, maps, gotPinned, gotMaps)
		}
		stats, err := store.SectorStats()
		if err != nil {
			t.Fatal(err)
		} else if stats.Pinned != pinned || stats.Unpinnable != n-pinned {
			t.Fatalf("unexpected stats: %d pinned, %d unpinnable", stats.Pinned, stats.Unpinnable)
		}
	}
	assertPruned(n, 1)

	// a cancelled context stops pruning
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := store.PruneContractSectorsMap(ctx, 0); !errors.Is(err, context.Canceled) {
		t.Fatal("expected context.Canceled, got", err)
	}
	assertPruned(n, 1)

	// lock a sector, pruning must not wait for it
	tx, err := store.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM sectors ORDER BY id LIMIT 1 FOR UPDATE`); err != nil {
		t.Fatal(err)
	} else if err := store.PruneContractSectorsMap(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	assertPruned(1, 1)

	// the next call prunes the rest
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	} else if err := store.PruneContractSectorsMap(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	assertPruned(0, 0)
}

// TestPruneContractSectorsMapDetachesHost asserts that pruning the sectors of
// an expired contract also detaches them from their host, since the host is no
// longer obligated to hold on to the data.
func TestPruneContractSectorsMapDetachesHost(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add a host with a contract, the test revision expires at height 800
	hk := store.addTestHost(t)
	fcid := store.addTestContract(t, hk)

	// pin a slab and its sector to the contract
	root := frand.Entropy256()
	_, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
		MinShards: 1,
		Sectors:   []slabs.PinnedSector{{Root: root, HostKey: hk}},
	})
	if err != nil {
		t.Fatal(err)
	} else if err := store.PinSectors(fcid, []types.Hash256{root}); err != nil {
		t.Fatal(err)
	}

	assertSector := func(hosted, pinned bool) {
		t.Helper()
		var isHosted, isPinned bool
		if err := store.pool.QueryRow(t.Context(),
			`SELECT host_id IS NOT NULL, contract_sectors_map_id IS NOT NULL FROM sectors WHERE sector_root = $1`,
			sqlHash256(root)).Scan(&isHosted, &isPinned); err != nil {
			t.Fatal(err)
		} else if isHosted != hosted {
			t.Fatalf("expected sector hosted=%t, got %t", hosted, isHosted)
		} else if isPinned != pinned {
			t.Fatalf("expected sector pinned=%t, got %t", pinned, isPinned)
		}
	}

	assertStats := func(pinned, unpinned, unpinnable, lost int64) {
		t.Helper()
		stats, err := store.SectorStats()
		if err != nil {
			t.Fatal(err)
		}
		if stats.Pinned != pinned {
			t.Fatalf("expected %d pinned sectors, got %d", pinned, stats.Pinned)
		} else if stats.Unpinned != unpinned {
			t.Fatalf("expected %d unpinned sectors, got %d", unpinned, stats.Unpinned)
		} else if stats.Unpinnable != unpinnable {
			t.Fatalf("expected %d unpinnable sectors, got %d", unpinnable, stats.Unpinnable)
		} else if stats.Lost != lost {
			t.Fatalf("expected %d lost sectors, got %d", lost, stats.Lost)
		}

		var hostUnpinned int64
		if err := store.pool.QueryRow(t.Context(),
			`SELECT unpinned_sectors FROM hosts WHERE public_key = $1`, sqlPublicKey(hk)).Scan(&hostUnpinned); err != nil {
			t.Fatal(err)
		} else if hostUnpinned != 0 {
			t.Fatalf("expected host to have 0 unpinned sectors, got %d", hostUnpinned)
		}
	}

	assertUnhealthy := func(expected int) {
		t.Helper()
		unhealthy, _, err := store.UnhealthySlabs(0, 100)
		if err != nil {
			t.Fatal(err)
		} else if len(unhealthy) != expected {
			t.Fatalf("expected %d unhealthy slabs, got %d", expected, len(unhealthy))
		}
	}

	// while the contract is live the sector is pinned and the slab is healthy
	assertSector(true, true)
	assertStats(1, 0, 0, 0)
	assertUnhealthy(0)

	// advance past the expiration height plus the prune buffer and prune
	setScannedHeight(t, store, 836)
	if err := store.PruneContractSectorsMap(t.Context(), 36); err != nil {
		t.Fatal(err)
	}

	// the sector is now detached from the host entirely, not merely unpinned
	assertSector(false, false)

	// it counts as unpinnable rather than unpinned, and is not counted as lost
	assertStats(0, 0, 1, 0)

	// it is no longer offered to the host for re-pinning, so the host can't be
	// blamed for no longer having it
	if roots, err := store.UnpinnedSectors(hk, 10); err != nil {
		t.Fatal(err)
	} else if len(roots) != 0 {
		t.Fatalf("expected no re-pin candidates, got %d", len(roots))
	}

	// and the slab is now reported as needing repair
	assertUnhealthy(1)
}

func TestFormRenewContract(t *testing.T) {
	start := time.Now().Round(time.Microsecond)
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host
	hk := store.addTestHost(t)

	// define helper to assert contract in db
	assertContract := func(id types.FileContractID, expected contracts.Contract) {
		t.Helper()

		contract, err := store.Contract(id)
		if err != nil {
			t.Fatal("failed to fetch contract", err)
		} else if contract.Formation.Before(start) || contract.Formation.After(time.Now().Round(time.Microsecond)) {
			t.Fatalf("expected formation time to be after start time but not in the future")
		}

		contract.Formation = time.Time{}
		contract.LastBroadcastAttempt = time.Time{}
		contract.NextPrune = time.Time{}
		if !reflect.DeepEqual(contract, expected) {
			t.Fatalf("mismatch: \n%+v\n%+v", contract, expected)
		}
	}

	// define helper to assert host usage
	assertUsage := func(hk types.PublicKey, expectedAccountUsage, expectedTotalUsage types.Currency) {
		t.Helper()

		host, err := store.Host(hk)
		if err != nil {
			t.Fatal("failed to fetch host", err)
		} else if host.AccountFunding != expectedAccountUsage {
			t.Fatalf("expected host account usage to be %v, got %v", expectedAccountUsage, host.AccountFunding)
		} else if host.TotalSpent != expectedTotalUsage {
			t.Fatalf("expected host total usage to be %v, got %v", expectedTotalUsage, host.TotalSpent)
		}
	}

	// define helper to simulate contract spending
	simulateSpending := func(contractID types.FileContractID) {
		t.Helper()
		if err := store.transaction(func(ctx context.Context, tx *txn) error {
			resp, err := tx.Exec(t.Context(), `UPDATE contracts SET state = 1, good = FALSE, append_sector_spending = 1, free_sector_spending = 2, fund_account_spending = 3, sector_roots_spending = 4 WHERE contract_id = $1`, sqlHash256(contractID))
			if err != nil {
				return err
			} else if resp.RowsAffected() != 1 {
				t.Fatalf("expected 1 row to be affected, got %d", resp.RowsAffected())
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// assert no usage
	assertUsage(hk, types.ZeroCurrency, types.ZeroCurrency)

	// form contract
	formation := newTestRevision(hk)
	formation.RenterOutput.Value = types.NewCurrency64(math.MaxUint64) // initial allowance

	expectedUsage := proto.Usage{
		AccountFunding: types.NewCurrency64(frand.Uint64n(math.MaxUint64)),
		RPC:            types.NewCurrency64(frand.Uint64n(math.MaxUint64)),
	}
	expectedFormed := contracts.Contract{
		ID:      types.FileContractID{1},
		HostKey: hk,
		State:   contracts.ContractStatePending,

		// revision fields
		RevisionNumber:     formation.RevisionNumber,
		ProofHeight:        formation.ProofHeight,
		ExpirationHeight:   formation.ExpirationHeight,
		Capacity:           formation.Capacity,
		Size:               formation.Filesize,
		InitialAllowance:   formation.RenterOutput.Value,
		RemainingAllowance: formation.RenterOutput.Value,
		TotalCollateral:    formation.TotalCollateral,

		ContractPrice: types.Siacoins(1),
		MinerFee:      types.Siacoins(2),

		Good: true,
	}
	if err := store.AddFormedContract(hk, expectedFormed.ID, formation, expectedFormed.ContractPrice, expectedFormed.InitialAllowance, expectedFormed.MinerFee, expectedUsage); err != nil {
		t.Fatal("failed to add formed contract", err)
	}

	// assert the contract matches the expectations
	assertContract(expectedFormed.ID, expectedFormed)

	// assert host usage was updated
	assertUsage(hk, expectedUsage.AccountFunding, expectedUsage.RenterCost())

	// assert the contract sector mapping exists
	var mapID int64
	if err := store.pool.QueryRow(t.Context(), `SELECT id FROM contract_sectors_map WHERE contract_id = $1`, sqlHash256(expectedFormed.ID)).Scan(&mapID); err != nil {
		t.Fatal(err)
	}

	// simulate usage, assert the contract is active, bad and has spending
	simulateSpending(expectedFormed.ID)
	expectedFormed.State = contracts.ContractStateActive
	expectedFormed.Good = false
	expectedFormed.Spending = contracts.ContractSpending{
		AppendSector: types.NewCurrency64(1),
		FreeSector:   types.NewCurrency64(2),
		FundAccount:  types.NewCurrency64(3),
		SectorRoots:  types.NewCurrency64(4),
	}
	assertContract(expectedFormed.ID, expectedFormed)

	// prepare a refresh of the contract, we want to assert spending gets reset,
	// refreshed contracts are good and the renewed from is set
	refresh := formation
	refresh.RenterOutput.Value = types.NewCurrency64(math.MaxUint64) // new initial allowance

	expectedRefreshed := contracts.Contract{
		ID:          types.FileContractID{2},
		HostKey:     expectedFormed.HostKey, // same host
		RenewedFrom: expectedFormed.ID,      // refreshed from formed contract

		// revision fields
		RevisionNumber:     refresh.RevisionNumber,
		ProofHeight:        refresh.ProofHeight,
		ExpirationHeight:   refresh.ExpirationHeight,
		Capacity:           refresh.Capacity,
		Size:               refresh.Filesize,
		InitialAllowance:   refresh.RenterOutput.Value,
		RemainingAllowance: refresh.RenterOutput.Value,
		TotalCollateral:    refresh.TotalCollateral,
		UsedCollateral:     refresh.RiskedCollateral(),

		ContractPrice: types.Siacoins(2), // new contract price
		MinerFee:      types.Siacoins(4), // new miner fee

		State: contracts.ContractStatePending, // refresh resets state
		Good:  true,                           // refreshed contract is good

		Spending: contracts.ContractSpending{}, // spending is reset
	}

	refreshUsage := proto.Usage{
		AccountFunding: types.NewCurrency64(frand.Uint64n(math.MaxUint64)),
		RPC:            types.NewCurrency64(frand.Uint64n(math.MaxUint64)),
	}
	expectedUsage = expectedUsage.Add(refreshUsage)

	if err := store.AddRenewedContract(expectedRefreshed.RenewedFrom, expectedRefreshed.ID, refresh, expectedRefreshed.ContractPrice, expectedRefreshed.MinerFee, refreshUsage); err != nil {
		t.Fatal("failed to add refreshed contract", err)
	}
	expectedFormed.RenewedTo = expectedRefreshed.ID
	assertContract(expectedFormed.ID, expectedFormed)
	assertContract(expectedRefreshed.ID, expectedRefreshed)

	// assert host usage was updated
	assertUsage(hk, expectedUsage.AccountFunding, expectedUsage.RenterCost())

	// modify the refreshed contract
	simulateSpending(expectedRefreshed.ID)
	expectedRefreshed.State = contracts.ContractStateActive
	expectedRefreshed.Good = false
	expectedRefreshed.Spending = contracts.ContractSpending{
		AppendSector: types.NewCurrency64(1),
		FreeSector:   types.NewCurrency64(2),
		FundAccount:  types.NewCurrency64(3),
		SectorRoots:  types.NewCurrency64(4),
	}
	assertContract(expectedRefreshed.ID, expectedRefreshed)

	// renew the refreshed contract
	renewal := refresh
	renewal.RenterOutput.Value = types.Siacoins(6) // new initial allowance
	renewal.Capacity = renewal.Filesize            // capacity shrinks to size upon renewal
	renewal.ProofHeight *= 2                       // higher proof height for renew
	renewal.ExpirationHeight *= 2                  // higher expiration height for renew

	expectedRenewed := contracts.Contract{
		ID:          types.FileContractID{7, 8, 9},
		HostKey:     expectedRefreshed.HostKey, // same host
		RenewedFrom: expectedRefreshed.ID,      // renewed from refreshed contract

		// revision fields
		RevisionNumber:     renewal.RevisionNumber,
		ProofHeight:        renewal.ProofHeight,
		ExpirationHeight:   renewal.ExpirationHeight,
		Capacity:           renewal.Capacity,
		Size:               renewal.Filesize,
		InitialAllowance:   renewal.RenterOutput.Value,
		RemainingAllowance: renewal.RenterOutput.Value,
		TotalCollateral:    renewal.TotalCollateral,
		UsedCollateral:     renewal.RiskedCollateral(),

		ContractPrice: types.Siacoins(5), // new contract price
		MinerFee:      types.Siacoins(7), // new miner fee

		State: contracts.ContractStatePending, // renewal resets state
		Good:  true,                           // renewed contract is good

		Spending: contracts.ContractSpending{}, // spending is reset
	}

	renewUsage := proto.Usage{
		AccountFunding: types.NewCurrency64(frand.Uint64n(math.MaxUint64)),
		RPC:            types.NewCurrency64(frand.Uint64n(math.MaxUint64)),
	}
	expectedUsage = expectedUsage.Add(renewUsage)

	if err := store.AddRenewedContract(expectedRenewed.RenewedFrom, expectedRenewed.ID, renewal, expectedRenewed.ContractPrice, expectedRenewed.MinerFee, renewUsage); err != nil {
		t.Fatal("failed to add renewed contract", err)
	}
	expectedRefreshed.RenewedTo = expectedRenewed.ID
	assertContract(expectedFormed.ID, expectedFormed)
	assertContract(expectedRefreshed.ID, expectedRefreshed)
	assertContract(expectedRenewed.ID, expectedRenewed)

	// assert host usage was updated
	assertUsage(hk, expectedUsage.AccountFunding, expectedUsage.RenterCost())

	// assert `contract_sectors_map` entry was updated when renewing the contract
	var currID int64
	if err := store.pool.QueryRow(t.Context(), `SELECT id FROM contract_sectors_map WHERE contract_id = $1`, sqlHash256(expectedRenewed.ID)).Scan(&mapID); err != nil {
		t.Fatal(err)
	} else if currID == mapID {
		t.Fatalf("expected contract_sectors_map entry to be updated, got %d", mapID)
	}
}

func TestRejectContracts(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host
	hk := store.addTestHost(t)

	// helper to assert contract state
	assertContractState := func(id types.FileContractID, state contracts.ContractState) {
		t.Helper()
		contract, err := store.Contract(id)
		if err != nil {
			t.Fatal("failed to fetch contract", err)
		} else if contract.State != state {
			t.Fatalf("expected state %v, got %v", state, contract.State)
		}
	}

	// helper to modify contract
	updateStateAndFormation := func(id types.FileContractID, state contracts.ContractState, formation time.Time) {
		t.Helper()
		err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
			return tx.UpdateContractState(id, state)
		})
		if err != nil {
			t.Fatal(err)
		}
		err = store.transaction(func(ctx context.Context, tx *txn) error {
			_, err := tx.Exec(ctx, `UPDATE contracts SET formation = $1 WHERE contract_id = $2`, formation, sqlHash256(id))
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// form 3 contracts
	now := time.Now()
	for i := range 3 {
		contractID := store.addTestContract(t, hk, types.FileContractID{byte(i + 1)})
		switch i {
		case 0:
			updateStateAndFormation(contractID, contracts.ContractStatePending, now) // recently formed
		case 1:
			updateStateAndFormation(contractID, contracts.ContractStatePending, now.Add(-time.Hour)) // formed an hour ago
		case 2:
			updateStateAndFormation(contractID, contracts.ContractStateActive, now.Add(-time.Hour)) // formed an hour ago but active
		}
	}

	// assert initial state of contracts
	recentID := types.FileContractID{1}
	assertContractState(recentID, contracts.ContractStatePending)
	oldID := types.FileContractID{2}
	assertContractState(oldID, contracts.ContractStatePending)
	activeID := types.FileContractID{3}
	assertContractState(activeID, contracts.ContractStateActive)

	// reject pending contracts older than 30 minutes
	if err := store.RejectPendingContracts(now.Add(-30 * time.Minute)); err != nil {
		t.Fatal(err)
	}

	// assert state of contracts after rejection
	assertContractState(recentID, contracts.ContractStatePending)
	assertContractState(oldID, contracts.ContractStateRejected)
	assertContractState(activeID, contracts.ContractStateActive)
}

func TestUpdateContractElement(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host
	hk := store.addTestHost(t)

	fce := types.V2FileContractElement{
		ID: types.FileContractID{1, 2, 3},
		StateElement: types.StateElement{
			LeafIndex:   1,
			MerkleProof: []types.Hash256{{3}, {2}, {1}},
		},
		V2FileContract: types.V2FileContract{}, // can be empty
	}

	assertFileContractElement := func() {
		t.Helper()
		ele, err := store.FileContractElement(fce.ID)
		if err != nil {
			t.Fatal(err)
		} else if !reflect.DeepEqual(ele, fce) {
			t.Fatalf("mismatch: \n%+v\n%+v", fce, ele)
		}
		var fces []types.V2FileContractElement
		err = store.UpdateChainState(func(tx subscriber.UpdateTx) (err error) {
			fces, err = tx.ContractElements()
			return
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, ele := range fces {
			if reflect.DeepEqual(ele, fce) {
				return // found
			}
		}
		t.Fatal("contract element not found")
	}

	// contract shouldn't exist
	assertKnownContract := func(known bool) {
		t.Helper()
		var storedKnown bool
		if err := store.UpdateChainState(func(tx subscriber.UpdateTx) (err error) {
			storedKnown, err = tx.IsKnownContract(fce.ID)
			return err
		}); err != nil {
			t.Fatal(err)
		} else if storedKnown != known {
			t.Fatalf("expected known=%v, got %v", known, storedKnown)
		}
	}
	assertKnownContract(false)

	// add a contract
	store.addTestContract(t, hk, fce.ID)
	assertKnownContract(true)

	updateElement := func() {
		t.Helper()
		err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
			return tx.UpdateContractElements(fce)
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// insert contract and assert state in db
	updateElement()
	assertFileContractElement()

	// update the elements fields
	fce.V2FileContract = types.V2FileContract{RevisionNumber: 12345}
	fce.StateElement.LeafIndex = 99
	fce.StateElement.MerkleProof = []types.Hash256{{9}, {8}, {7}}
	updateElement()
	assertFileContractElement()
}

// FileContractElement is a helper for fetching a types.V2FileContractElement
// from the database. It is within the test package since it's currently not
// used in production where we fetch elements in batches. If needed, this can be
// moved to `contracts.go` after adding a context to its list of args.
func (s *Store) FileContractElement(contractID types.FileContractID) (types.V2FileContractElement, error) {
	var fce types.V2FileContractElement
	err := s.transaction(func(ctx context.Context, tx *txn) (err error) {
		fce, err = scanContractElement(tx.QueryRow(ctx, `SELECT contract_id, contract, leaf_index, merkle_proof FROM contract_elements WHERE contract_id = $1`, sqlHash256(contractID)))
		return err
	})
	return fce, err
}

func TestUpdateContractState(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host
	hk := store.addTestHost(t)

	// create a contract
	contractID := types.FileContractID{1, 2, 3}

	updateState := func(state contracts.ContractState) {
		t.Helper()
		err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
			return tx.UpdateContractState(contractID, state)
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	assertState := func(state contracts.ContractState) {
		t.Helper()
		c, err := store.Contract(contractID)
		if err != nil {
			t.Fatal(err)
		} else if c.State != state {
			t.Fatalf("expected state %v, got %v", state, c.State)
		}
	}

	// run tests
	store.addTestContract(t, hk, contractID)
	assertState(contracts.ContractStatePending) // fresh contract state
	updateState(contracts.ContractStateActive)  // set to active
	assertState(contracts.ContractStateActive)  // assert active
}

func TestUpdateNextPruned(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host with one contract
	hk := store.addTestHost(t)
	fcid := store.addTestContract(t, hk)

	// assert contract is marked to be pruned within 24h
	tomorrow := time.Now().Add(24 * time.Hour)
	if contract, err := store.Contract(fcid); err != nil {
		t.Fatal(err)
	} else if !(tomorrow.Add(-time.Second).Before(contract.NextPrune) && tomorrow.Add(time.Second).After(contract.NextPrune)) {
		t.Fatal("contract should be scheduled for pruning 24h from now")
	}

	// mark as pruned and assert contract was updated correctly
	oneHourFromNow := time.Now().Add(time.Hour).Round(time.Microsecond)
	if err := store.UpdateNextPrune(fcid, oneHourFromNow); err != nil {
		t.Fatal(err)
	} else if contract, err := store.Contract(fcid); err != nil {
		t.Fatal(err)
	} else if !contract.NextPrune.Equal(oneHourFromNow) {
		t.Fatal("contract next_prune should be updated")
	}

	// assert field is decorated in store.Contracts as well
	if contracts, err := store.Contracts(0, 10); err != nil {
		t.Fatal(err)
	} else if len(contracts) != 1 {
		t.Fatalf("expected 1 contract, got %d", len(contracts))
	} else if contracts[0].NextPrune.IsZero() {
		t.Fatal("contract should be decorated with the next prune time")
	}
}

func TestClaimContractForPruning(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host with one contract that is up for pruning
	hk := store.addTestHost(t)
	fcid := store.addTestContract(t, hk)
	if err := store.UpdateNextPrune(fcid, time.Now().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}

	// assert the contract can be claimed
	if claimed, err := store.ClaimContractForPruning(fcid, time.Hour); err != nil {
		t.Fatal(err)
	} else if !claimed {
		t.Fatal("expected contract to be claimed")
	}

	// assert next_prune was pushed ~1h into the future
	if contract, err := store.Contract(fcid); err != nil {
		t.Fatal(err)
	} else if d := time.Until(contract.NextPrune); d < 59*time.Minute || d > time.Hour {
		t.Fatalf("expected next prune to be ~1h in the future, got %v", d)
	}

	// assert the contract can't be claimed again
	if claimed, err := store.ClaimContractForPruning(fcid, time.Hour); err != nil {
		t.Fatal(err)
	} else if claimed {
		t.Fatal("expected contract to not be claimed")
	}

	// assert unknown contracts can't be claimed
	if claimed, err := store.ClaimContractForPruning(types.FileContractID{1}, time.Hour); err != nil {
		t.Fatal(err)
	} else if claimed {
		t.Fatal("expected unknown contract to not be claimed")
	}
}

func TestMarkUnrenewableContractsBad(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	const proofHeight = 100

	// add a hosts
	hk := store.addTestHost(t)

	// prepare 2 contracts, one for testing and another one that remains good
	// for the duration of the test to serve as a canary
	fcid := types.FileContractID{1}
	goodFCID := types.FileContractID{2}

	// helper to assert state of contracts
	assertContractGood := func(good bool) {
		t.Helper()

		// check test contract
		contract, err := store.Contract(fcid)
		if err != nil {
			t.Fatal(err)
		} else if contract.Good != good {
			t.Fatalf("expected good=%v, got %v", good, contract.Good)
		}

		// check canary
		contract, err = store.Contract(goodFCID)
		if err != nil {
			t.Fatal(err)
		} else if !contract.Good {
			t.Fatal("canary should be good")
		}
	}

	revision1 := newTestRevision(hk)
	revision1.ProofHeight = proofHeight
	revision1.ExpirationHeight = 9999

	revision2 := newTestRevision(hk)
	revision2.ProofHeight = 8888
	revision2.ExpirationHeight = 9999

	if err := errors.Join(
		store.AddFormedContract(hk, fcid, revision1, types.ZeroCurrency, types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}),
		store.AddFormedContract(hk, goodFCID, revision2, types.ZeroCurrency, types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}),
	); err != nil {
		t.Fatal(err)
	}

	assertContractGood(true)
	store.MarkUnrenewableContractsBad(proofHeight - 1)
	assertContractGood(true)
	store.MarkUnrenewableContractsBad(proofHeight)
	assertContractGood(false)
	store.MarkUnrenewableContractsBad(proofHeight + 1)
	assertContractGood(false)

	// resolved/expired/rejected and already-renewed contracts are unrenewable
	// by definition, so MarkUnrenewableContractsBad must not flip their good
	// flag regardless of proof_height

	hk2 := store.addTestHost(t, types.PublicKey{42})

	// resolved, expired and rejected contracts within the cutoff stay good
	inactiveCases := []struct {
		fcid  types.FileContractID
		state contracts.ContractState
	}{
		{types.FileContractID{10}, contracts.ContractStateResolved},
		{types.FileContractID{13}, contracts.ContractStateExpired},
		{types.FileContractID{14}, contracts.ContractStateRejected},
	}
	var inactiveFCIDs []types.FileContractID
	for _, tc := range inactiveCases {
		rev := newTestRevision(hk2)
		rev.ProofHeight = proofHeight - 50
		rev.ExpirationHeight = 9999
		if err := store.AddFormedContract(hk2, tc.fcid, rev, types.ZeroCurrency, types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.pool.Exec(t.Context(), `UPDATE contracts SET state = $1 WHERE contract_id = $2`, tc.state, sqlHash256(tc.fcid)); err != nil {
			t.Fatal(err)
		}
		inactiveFCIDs = append(inactiveFCIDs, tc.fcid)
	}

	// renewed contract within the cutoff stays good
	renewedFromFCID := types.FileContractID{11}
	renewedToFCID := types.FileContractID{12}
	renewedFromRev := newTestRevision(hk2)
	renewedFromRev.ProofHeight = proofHeight - 50
	renewedFromRev.ExpirationHeight = 9999
	renewedToRev := newTestRevision(hk2)
	renewedToRev.ProofHeight = 9000
	renewedToRev.ExpirationHeight = 9999
	if err := store.AddFormedContract(hk2, renewedFromFCID, renewedFromRev, types.ZeroCurrency, types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
		t.Fatal(err)
	} else if err := store.AddRenewedContract(renewedFromFCID, renewedToFCID, renewedToRev, types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
		t.Fatal(err)
	}

	if err := store.MarkUnrenewableContractsBad(proofHeight); err != nil {
		t.Fatal(err)
	}

	for _, id := range append(inactiveFCIDs, renewedFromFCID) {
		c, err := store.Contract(id)
		if err != nil {
			t.Fatal(err)
		} else if !c.Good {
			t.Fatalf("contract %v should be good", id)
		}
	}
}

// TestMarkContractBad tests marking a contract as bad.
func TestMarkContractBad(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	hk := store.addTestHost(t)
	fcid := store.addTestContract(t, hk)

	contract, err := store.Contract(fcid)
	if err != nil {
		t.Fatal(err)
	} else if !contract.Good {
		t.Fatal("expected contract to be good initially")
	}

	if err := store.MarkContractBad(fcid); err != nil {
		t.Fatalf("failed to mark contract bad: %v", err)
	}
	contract, err = store.Contract(fcid)
	if err != nil {
		t.Fatal(err)
	} else if contract.Good {
		t.Fatal("expected contract to be marked bad")
	}

	var missingID types.FileContractID
	if err := store.MarkContractBad(missingID); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got: %v", err)
	}
}

func TestDeleteContract(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host and contract
	hk := store.addTestHost(t)
	fcid := store.addTestContract(t, hk)

	// verify contract is good initially
	contract, err := store.Contract(fcid)
	if err != nil {
		t.Fatal(err)
	} else if !contract.Good {
		t.Fatal("expected contract to be good initially")
	}

	account := proto.Account{1}
	store.addTestAccount(t, types.PublicKey(account))

	// add a slab with sectors
	params := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{
			{Root: frand.Entropy256(), HostKey: hk},
			{Root: frand.Entropy256(), HostKey: hk},
			{Root: frand.Entropy256(), HostKey: hk},
		},
	}
	_, err = store.PinSlabs(account, time.Now().Add(time.Hour), params)
	if err != nil {
		t.Fatal(err)
	}

	// get unpinned sectors and pin them to the contract
	unpinnedSectors, err := store.UnpinnedSectors(hk, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(unpinnedSectors) != 3 {
		t.Fatalf("expected 3 unpinned sectors, got %d", len(unpinnedSectors))
	}

	if err := store.PinSectors(fcid, unpinnedSectors); err != nil {
		t.Fatal(err)
	}

	// verify sectors are pinned
	statsBefore, err := store.SectorStats()
	if err != nil {
		t.Fatal(err)
	} else if statsBefore.Pinned != 3 {
		t.Fatalf("expected 3 pinned sectors, got %d", statsBefore.Pinned)
	} else if statsBefore.Unpinned != 0 {
		t.Fatalf("expected 0 unpinned sectors, got %d", statsBefore.Unpinned)
	}

	// assert host has no unpinned sectors
	var cnt int64
	err = store.pool.QueryRow(t.Context(), `SELECT unpinned_sectors FROM hosts WHERE public_key = $1`, sqlPublicKey(hk)).Scan(&cnt)
	if err != nil {
		t.Fatal(err)
	} else if cnt != 0 {
		t.Fatalf("expected host to have 0 unpinned sectors, got %d", cnt)
	}

	// get uploaded_at before deleting
	sqlRoots := make([]sqlHash256, len(params.Sectors))
	for i, s := range params.Sectors {
		sqlRoots[i] = sqlHash256(s.Root)
	}
	var uploadedAtBefore time.Time
	err = store.pool.QueryRow(t.Context(), `SELECT MAX(uploaded_at) FROM sectors WHERE sector_root = ANY($1)`, sqlRoots).Scan(&uploadedAtBefore)
	if err != nil {
		t.Fatal(err)
	}

	// delete the contract
	if err := store.DeleteContract(fcid); err != nil {
		t.Fatalf("failed to delete contract: %v", err)
	}

	// verify uploaded_at was updated for all affected sectors
	var uploadedAtAfter time.Time
	err = store.pool.QueryRow(t.Context(), `SELECT MIN(uploaded_at) FROM sectors WHERE sector_root = ANY($1)`, sqlRoots).Scan(&uploadedAtAfter)
	if err != nil {
		t.Fatal(err)
	} else if !uploadedAtAfter.After(uploadedAtBefore) {
		t.Fatalf("expected uploaded_at to be updated, got %v <= %v", uploadedAtAfter, uploadedAtBefore)
	}

	// verify contract is marked bad
	contract, err = store.Contract(fcid)
	if err != nil {
		t.Fatal(err)
	} else if contract.Good {
		t.Fatal("expected contract to be marked bad after deletion")
	}

	// verify sectors are unpinned
	statsAfter, err := store.SectorStats()
	if err != nil {
		t.Fatal(err)
	} else if statsAfter.Pinned != 0 {
		t.Fatalf("expected 0 pinned sectors after delete, got %d", statsAfter.Pinned)
	} else if statsAfter.Unpinned != 3 {
		t.Fatalf("expected 3 unpinned sectors after delete, got %d", statsAfter.Unpinned)
	}

	// assert host's unpinned sector count
	err = store.pool.QueryRow(t.Context(), `SELECT unpinned_sectors FROM hosts WHERE public_key = $1`, sqlPublicKey(hk)).Scan(&cnt)
	if err != nil {
		t.Fatal(err)
	} else if cnt != 3 {
		t.Fatalf("expected host to have 3 unpinned sectors after delete, got %d", cnt)
	}

	// verify sectors are still there but unpinned
	unpinnedAfter, err := store.UnpinnedSectors(hk, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(unpinnedAfter) != 3 {
		t.Fatalf("expected 3 unpinned sectors after delete, got %d", len(unpinnedAfter))
	}

	// test deleting a non-existent contract
	var missingID types.FileContractID
	if err := store.DeleteContract(missingID); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing contract, got: %v", err)
	}
}

func TestUpdateContractRevision(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	hk := store.addTestHost(t)
	contractID := store.addTestContract(t, hk)

	contract, renewed, err := store.ContractRevision(contractID)
	if err != nil {
		t.Fatal(err)
	} else if renewed {
		t.Fatal("expected contract to not be renewed")
	} else if contract.Revision != newTestRevision(hk) {
		t.Fatalf("expected revision to be %v, got %v", newTestRevision(hk), contract.Revision)
	} else if contract.ID != contractID {
		t.Fatalf("expected contract ID to be %v, got %v", contractID, contract.ID)
	}

	update := contract
	update.Revision.Capacity *= 2
	update.Revision.Filesize *= 2
	update.Revision.RevisionNumber++
	update.Revision.RenterOutput.Value = types.NewCurrency64(1000)
	update.Revision.MissedHostValue = types.NewCurrency64(100)

	if err := store.UpdateContractRevision(update, proto.Usage{}); err != nil {
		t.Fatal(err)
	} else if revision, renewed, err := store.ContractRevision(contractID); err != nil {
		t.Fatal(err)
	} else if renewed {
		t.Fatal("expected contract to not be renewed")
	} else if revision != update {
		t.Fatalf("expected revision to be %v, got %v", update, revision)
	}

	if err := store.AddRenewedContract(contractID, types.FileContractID{2}, newTestRevision(hk), types.ZeroCurrency, types.ZeroCurrency, proto.Usage{}); err != nil {
		t.Fatal(err)
	} else if revision, renewed, err := store.ContractRevision(contractID); err != nil {
		t.Fatal(err)
	} else if !renewed {
		t.Fatal("expected contract to be renewed")
	} else if revision != update {
		t.Fatalf("expected revision to be %v, got %v", update, revision)
	}

	// assert we can't update with an older revision number
	if revision, _, err := store.ContractRevision(contractID); err != nil {
		t.Fatal(err)
	} else if err := store.UpdateContractRevision(revision, proto.Usage{}); err == nil || !strings.Contains(err.Error(), "is not strictly higher than the existing revision number") {
		t.Fatalf("expected ErrHostNotFound, got %v", err)
	}

	// assert [contracts.ErrNotFound] is returned for non-existing contract
	if _, _, err := store.ContractRevision(types.FileContractID{}); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrContractNotFound, got %v", err)
	} else if err := store.UpdateContractRevision(rhp.ContractRevision{Revision: newTestRevision(types.PublicKey{})}, proto.Usage{}); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrContractNotFound, got %v", err)
	}

	// assert it returns [hosts.ErrHostNotFound] for non-existing host
	revision, _, err := store.ContractRevision(contractID)
	if err != nil {
		t.Fatal(err)
	}
	revision.Revision.RevisionNumber++
	revision.Revision.HostPublicKey = types.PublicKey{} // non-existing host
	if err := store.UpdateContractRevision(revision, proto.Usage{}); !errors.Is(err, hosts.ErrNotFound) {
		t.Fatalf("expected ErrHostNotFound, got %v", err)
	}
}

func TestSyncContractRevision(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	hk := store.addTestHost(t)
	contractID := store.addTestContract(t, hk)

	assertUsage := func(funding, total, lost types.Currency) {
		t.Helper()
		single, err := store.Host(hk)
		if err != nil {
			t.Fatal(err)
		}
		list, err := store.Hosts(0, 10)
		if err != nil {
			t.Fatal(err)
		} else if len(list) != 1 {
			t.Fatalf("expected 1 host, got %d", len(list))
		}
		for _, host := range []hosts.Host{single, list[0]} {
			if host.AccountFunding != funding || host.TotalSpent != total || host.LostRevisionSpending != lost {
				t.Fatalf("expected usage (%v, %v, %v), got (%v, %v, %v)", funding, total, lost, host.AccountFunding, host.TotalSpent, host.LostRevisionSpending)
			}
		}
	}

	// known usage is not tracked as lost
	contract, _, err := store.ContractRevision(contractID)
	if err != nil {
		t.Fatal(err)
	}
	contract.Revision.RevisionNumber++
	if err := store.UpdateContractRevision(contract, proto.Usage{AccountFunding: types.Siacoins(1), Storage: types.Siacoins(2)}); err != nil {
		t.Fatal(err)
	}
	assertUsage(types.Siacoins(1), types.Siacoins(3), types.ZeroCurrency)

	// lost spending is tracked separately and included in the total
	contract.Revision.RevisionNumber++
	if err := store.SyncContractRevision(contract, types.Siacoins(4)); err != nil {
		t.Fatal(err)
	} else if stored, _, err := store.ContractRevision(contractID); err != nil {
		t.Fatal(err)
	} else if stored != contract {
		t.Fatalf("expected revision to be %v, got %v", contract, stored)
	}
	assertUsage(types.Siacoins(1), types.Siacoins(7), types.Siacoins(4))

	// lost spending accumulates
	contract.Revision.RevisionNumber++
	if err := store.SyncContractRevision(contract, types.Siacoins(5)); err != nil {
		t.Fatal(err)
	}
	assertUsage(types.Siacoins(1), types.Siacoins(12), types.Siacoins(9))

	// failed updates don't change the usage
	if err := store.SyncContractRevision(contract, types.Siacoins(1)); err == nil || !strings.Contains(err.Error(), "is not strictly higher than the existing revision number") {
		t.Fatalf("expected revision number error, got %v", err)
	} else if err := store.SyncContractRevision(rhp.ContractRevision{Revision: newTestRevision(hk)}, types.Siacoins(1)); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected [contracts.ErrNotFound], got %v", err)
	}
	unknownHost := contract
	unknownHost.Revision.RevisionNumber++
	unknownHost.Revision.HostPublicKey = types.PublicKey{}
	if err := store.SyncContractRevision(unknownHost, types.Siacoins(1)); !errors.Is(err, hosts.ErrNotFound) {
		t.Fatalf("expected [hosts.ErrNotFound], got %v", err)
	}
	assertUsage(types.Siacoins(1), types.Siacoins(12), types.Siacoins(9))
}

func TestUpdateContractRenewedTo(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	hk1 := store.addTestHost(t)
	contractID := store.addTestContract(t, hk1)
	hk2 := store.addTestHost(t)
	renewedToID := store.addTestContract(t, hk2)

	if contract, err := store.Contract(contractID); err != nil {
		t.Fatal(err)
	} else if contract.RenewedTo != (types.FileContractID{}) {
		t.Fatal("expected contract to not be renewed")
	}

	// renewing to a contract that does not exist should do nothing
	if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		fcID := types.FileContractID{255}
		return tx.UpdateContractRenewedTo(contractID, &fcID)
	}); err != nil {
		t.Fatal(err)
	}

	if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateContractRenewedTo(contractID, &renewedToID)
	}); err != nil {
		t.Fatal(err)
	}

	if contract, err := store.Contract(contractID); err != nil {
		t.Fatal(err)
	} else if contract.RenewedTo != renewedToID {
		t.Fatalf("expected RenewedTo ID %v, got %v", renewedToID, contract.RenewedTo)
	}

	if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateContractRenewedTo(contractID, nil)
	}); err != nil {
		t.Fatal(err)
	}

	if contract, err := store.Contract(contractID); err != nil {
		t.Fatal(err)
	} else if contract.RenewedTo != (types.FileContractID{}) {
		t.Fatal("expected contract to not be renewed")
	}
}

func TestMarkBroadcastAttempt(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host
	hk := store.addTestHost(t)

	// assert broadcast attempt is defaulted
	fcid := store.addTestContract(t, hk)
	contract, err := store.Contract(fcid)
	if err != nil {
		t.Fatal(err)
	} else if contract.LastBroadcastAttempt.IsZero() {
		t.Fatal("unexpected", contract.LastBroadcastAttempt)
	}

	// mark broadcast attempt
	err = store.MarkBroadcastAttempt(fcid)
	if err != nil {
		t.Fatal(err)
	}

	// assert timestamp was updated
	updated, err := store.Contract(fcid)
	if err != nil {
		t.Fatal(err)
	} else if updated.LastBroadcastAttempt.IsZero() || !updated.LastBroadcastAttempt.After(contract.LastBroadcastAttempt) {
		t.Fatal("unexpected", contract.LastBroadcastAttempt, updated.LastBroadcastAttempt)
	}
}

func TestContractsStats(t *testing.T) {
	store := initPostgres(t, zap.NewNop())

	hk := types.PublicKey{1}
	fcid1 := types.FileContractID{1}
	fcid2 := types.FileContractID{2}
	fcid3 := types.FileContractID{3}
	fcid4 := types.FileContractID{4}
	fcid5 := types.FileContractID{5}

	store.addTestHost(t, hk)
	store.addTestContract(t, hk, fcid1)
	store.addTestContract(t, hk, fcid2)
	store.addTestContract(t, hk, fcid3)
	store.addTestContract(t, hk, fcid4)
	store.addTestContract(t, hk, fcid5)

	updateContract := func(id types.FileContractID, good bool, size, capacity, proofHeight uint64) {
		t.Helper()
		res, err := store.pool.Exec(t.Context(), `UPDATE contracts SET good = $1, size = $2, capacity = $3, proof_height = $4 WHERE contract_id = $5`,
			good, size, capacity, proofHeight, sqlHash256(id))
		if err != nil {
			t.Fatal(err)
		} else if res.RowsAffected() != 1 {
			t.Fatalf("expected 1 row to be affected, got %d", res.RowsAffected())
		}
	}
	updateContractAllowances := func(id types.FileContractID, initial, remaining types.Currency) {
		t.Helper()
		res, err := store.pool.Exec(t.Context(), `UPDATE contracts SET initial_allowance = $1, remaining_allowance = $2 WHERE contract_id = $3`,
			sqlCurrency(initial), sqlCurrency(remaining), sqlHash256(id))
		if err != nil {
			t.Fatal(err)
		} else if res.RowsAffected() != 1 {
			t.Fatalf("expected 1 row to be affected, got %d", res.RowsAffected())
		}
	}

	// set scanned height to 100 and renew window to 20
	res, err := store.pool.Exec(t.Context(), "UPDATE global_settings SET scanned_height = $1, contracts_renew_window = $2",
		80, 20)
	if err != nil {
		t.Fatal(err)
	} else if res.RowsAffected() != 1 {
		t.Fatalf("expected 1 row to be affected, got %d", res.RowsAffected())
	}

	// fcid1: good, active, not in renew window
	updateContract(fcid1, true, 1000, 2000, 200)
	updateContractAllowances(fcid1, types.Siacoins(10), types.Siacoins(8))

	// fcid2: bad, active, not in renew window
	updateContract(fcid2, false, 3000, 4000, 200)
	updateContractAllowances(fcid2, types.Siacoins(20), types.Siacoins(15))

	// fcid3: bad, active, in renew window
	updateContract(fcid3, false, 5000, 6000, 100)
	updateContractAllowances(fcid3, types.Siacoins(30), types.Siacoins(20))

	// fcid4: good, active, in renew window
	updateContract(fcid4, true, 7000, 8000, 100)
	updateContractAllowances(fcid4, types.Siacoins(40), types.Siacoins(10))

	// fcid5: bad, already expired
	updateContract(fcid5, true, 9000, 10_000, 10)
	updateContractAllowances(fcid5, types.Siacoins(50), types.ZeroCurrency)

	expected := contracts.Stats{
		Contracts:          4,                   // all but fcid5
		BadContracts:       2,                   // fcid2, fcid3
		Renewing:           1,                   // fcid4
		LockedAllowance:    types.Siacoins(100), // 10 + 20 + 30 + 40
		RemainingAllowance: types.Siacoins(53),  // 8 + 15 + 20 + 10
		TotalCapacity:      20000,               // (2000 + 4000 + 6000 + 8000) = 20000
		TotalSize:          16000,               // (1000 + 3000 + 5000 + 7000) = 16000
	}

	stats, err := store.ContractsStats()
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(stats, expected) {
		t.Fatalf("mismatch: \n%+v\n%+v", expected, stats)
	}

	// renew fcid4
	fcid6 := types.FileContractID{6}
	err = store.AddRenewedContract(fcid4, fcid6, newTestRevision(hk), types.ZeroCurrency, types.ZeroCurrency, proto.Usage{})
	if err != nil {
		t.Fatal(err)
	}

	// make sure fcid6 has the same attributes as its parent
	updateContract(fcid6, true, 7000, 8000, 100)
	updateContractAllowances(fcid6, types.Siacoins(40), types.Siacoins(10))

	// assert stats stay the same
	stats, err = store.ContractsStats()
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(stats, expected) {
		t.Fatalf("mismatch: \n%+v\n%+v", expected, stats)
	}
}

// BenchmarkContracts is a benchmark to ensure the performance of
// all methods on the store that return either a contract or a list of
// contract IDs.
func BenchmarkContracts(b *testing.B) {
	const (
		maxContractSize     = 10 * 1 << 40 // 10TB
		numContractsPerHost = 100
		numHosts            = 1000
	)

	var (
		apiLimits = []int{defaultLimit, maxLimit, 2 * maxLimit}
	)

	randomTime := func() time.Time {
		maxOneHour := time.Duration(frand.Uint64n(60*60)) * time.Second
		return time.Now().Add(-30 * time.Minute).Add(maxOneHour)
	}

	// prepare database
	store := initPostgres(b, zap.NewNop())
	hosts := make([]types.PublicKey, 0, numHosts)
	contractIDs := make([]types.FileContractID, 0, numHosts*numContractsPerHost)
	if err := store.transaction(func(ctx context.Context, tx *txn) error {
		for range numHosts {
			var hostID int64
			hk := types.GeneratePrivateKey().PublicKey()
			err := tx.QueryRow(ctx, `INSERT INTO hosts (public_key, last_announcement) VALUES ($1, NOW()) RETURNING id;`, sqlPublicKey(hk)).Scan(&hostID)
			if err != nil {
				return err
			}

			hostContractIDs := make([]types.FileContractID, numContractsPerHost)
			for i := range numContractsPerHost {
				hostContractIDs[i] = insertRandomContract(b, tx, hostID, hk)
			}
			for i := 1; i < len(hostContractIDs)-1; i++ {
				if _, err := tx.Exec(ctx, `UPDATE contracts SET renewed_from = $1, renewed_to = $2 WHERE contract_id = $3;`, hostContractIDs[i-1], hostContractIDs[i+1], hostContractIDs[i]); err != nil {
					return err
				}
			}
			contractIDs = append(contractIDs, hostContractIDs...)
			hosts = append(hosts, hk)
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}

	// analyze tables to ensure query planner has up-to-date statistics
	_, vErr1 := store.pool.Exec(b.Context(), `VACUUM (ANALYZE) hosts;`)
	_, vErr2 := store.pool.Exec(b.Context(), `VACUUM (ANALYZE) contracts;`)
	_, vErr3 := store.pool.Exec(b.Context(), `VACUUM (ANALYZE) contract_elements;`)
	if err := errors.Join(vErr1, vErr2, vErr3); err != nil {
		b.Fatal(err)
	}

	b.Run("contract", func(b *testing.B) {
		if b.N > len(contractIDs) {
			b.Fatalf("too many iterations, %d > %d", b.N, len(contractIDs))
		}
		for b.Loop() {
			rIdx := frand.Intn(len(contractIDs))
			_, err := store.Contract(contractIDs[rIdx])
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("contracts_revisions", func(b *testing.B) {
		for b.Loop() {
			contractID := contractIDs[frand.Intn(len(contractIDs))]
			contract, _, err := store.ContractRevision(contractID)
			if err != nil {
				b.Fatal(err)
			}

			contract.Revision.RevisionNumber++
			randomUsage := proto.Usage{RPC: types.NewCurrency64(frand.Uint64n(math.MaxInt64))}
			if err := store.UpdateContractRevision(contract, randomUsage); err != nil {
				b.Fatal(err)
			}
		}
	})

	// benchmark store.Contracts and all permutations of its parameters
	for _, limit := range apiLimits {
		b.Run(fmt.Sprintf("contracts_%d", limit), func(b *testing.B) {
			for b.Loop() {
				_, err := store.Contracts(0, limit)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("contracts_revisable_good_limit_%d", limit), func(b *testing.B) {
			for b.Loop() {
				_, err := store.Contracts(0, limit, contracts.WithRevisable(true), contracts.WithGood(true))
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("contracts_revisable_bad_limit_%d", limit), func(b *testing.B) {
			for b.Loop() {
				_, err := store.Contracts(0, limit, contracts.WithRevisable(true), contracts.WithGood(false))
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("contracts_nonrevisable_good_limit_%d", limit), func(b *testing.B) {
			for b.Loop() {
				_, err := store.Contracts(0, limit, contracts.WithRevisable(false), contracts.WithGood(true))
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("contracts_nonrevisable_bad_limit_%d", limit), func(b *testing.B) {
			for b.Loop() {
				_, err := store.Contracts(0, limit, contracts.WithRevisable(false), contracts.WithGood(false))
				if err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("contracts_ids_%d", limit), func(b *testing.B) {
			for b.Loop() {
				idx := frand.Intn(len(contractIDs) - limit)
				ids := contractIDs[idx : idx+limit]

				_, err := store.Contracts(0, limit, contracts.WithIDs(ids))
				if err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("contracts_hosts_%d", limit), func(b *testing.B) {
			for b.Loop() {
				_, err := store.Contracts(0, limit, contracts.WithHostKeys(hosts))
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}

	for _, limit := range apiLimits {
		b.Run(fmt.Sprintf("contracts_for_broadcasting_%d", limit), func(b *testing.B) {
			for b.Loop() {
				_, err := store.ContractsForBroadcasting(randomTime(), limit)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}

	b.Run("contracts_elements_for_broadcast", func(b *testing.B) {
		if err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
			return tx.UpdateLastScannedIndex(types.ChainIndex{Height: 700})
		}); err != nil {
			b.Fatal(err)
		}

		for b.Loop() {
			fces, err := store.ContractElementsForBroadcast(frand.Uint64n(10))
			if err != nil {
				b.Fatal(err)
			} else if len(fces) == 0 {
				b.Fatal("expected at least one element")
			}
		}
	})

	for _, limit := range apiLimits {
		b.Run(fmt.Sprintf("contracts_for_funding_limit_%d", limit), func(b *testing.B) {
			for b.Loop() {
				_, err := store.ContractsForFunding(hosts[frand.Intn(len(hosts))], maxContractSize, limit)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}

	b.Run("contracts_for_pinning", func(b *testing.B) {
		for b.Loop() {
			_, err := store.ContractsForPinning(hosts[frand.Intn(len(hosts))], maxContractSize)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("contracts_for_pruning", func(b *testing.B) {
		for b.Loop() {
			_, err := store.ContractsForPruning(hosts[frand.Intn(len(hosts))])
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("reject_expired_contracts", func(b *testing.B) {
		now := time.Now()
		start := now.Add(-30 * time.Minute)

		for b.Loop() {
			err := store.RejectPendingContracts(start)
			if err != nil {
				b.Fatal(err)
			}

			b.StopTimer()
			start = start.Add(time.Minute)
			if start.Equal(now.Add(30 * time.Minute)) {
				start = now.Add(-30 * time.Minute)
				_, err := store.pool.Exec(b.Context(), `UPDATE contracts SET state = 0, formation = $1::timestamptz + ((random() * 2 - 1) * (INTERVAL '30 minutes')) WHERE state = 4 AND id %2 = 0`, now)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StartTimer()
		}
	})
}

func BenchmarkContractsStats(b *testing.B) {
	store := initPostgres(b, zap.NewNop())

	hk := types.PublicKey{1}

	store.addTestHost(b, hk)

	const (
		generations  = 100 // about 10 years of renewals at a 6 week period
		numContracts = 100 // number of active contracts
	)

	fcids := make([]types.FileContractID, numContracts)
	for i := range numContracts {
		fcids[i] = types.FileContractID{byte(i + 1)}
		store.addTestContract(b, hk, fcids[i])
	}

	for range generations {
		for i := range numContracts {
			from := fcids[i]
			to := from.V2RenewalID()
			fcids[i] = to

			err := store.AddRenewedContract(from, to, newTestRevision(hk), types.ZeroCurrency, types.ZeroCurrency, proto.Usage{})
			if err != nil {
				b.Fatal(err)
			}
		}
	}

	// make sure only the last generation is active
	err := store.UpdateChainState(func(tx subscriber.UpdateTx) error {
		return tx.UpdateLastScannedIndex(types.ChainIndex{Height: 100})
	})
	if err != nil {
		b.Fatal(err)
	}
	_, err = store.pool.Exec(b.Context(), `
		UPDATE contracts
		SET proof_height = 99, state = $1
		WHERE renewed_to IS NOT NULL;
	`, contracts.ContractStateResolved)
	if err != nil {
		b.Fatal(err)
	}
	_, err = store.pool.Exec(b.Context(), `
		UPDATE contracts
		SET proof_height = 101, state = $1
		WHERE renewed_to IS NULL;
	`, contracts.ContractStateActive)
	if err != nil {
		b.Fatal(err)
	}

	for b.Loop() {
		stats, err := store.ContractsStats()
		if err != nil {
			b.Fatal(err)
		} else if stats.Contracts != numContracts {
			b.Fatalf("expected %d contracts, got %d", numContracts, stats.Contracts)
		}
	}
}

func BenchmarkPrunableContractRoots(b *testing.B) {
	store := initPostgres(b, zap.NewNop())

	// benchmark parameters
	const (
		oneTB    = 1 << 40 // 1TiB of sectors
		nHosts   = 100
		nSectors = oneTB / proto.SectorSize
	)

	// increase default quota to fit all sectors
	fundTarget := uint64(16 << 30)
	if err := store.PutQuota("default", accounts.PutQuotaRequest{
		Description:     "Default quota",
		MaxPinnedData:   oneTB,
		TotalUses:       5,
		FundTargetBytes: &fundTarget,
	}); err != nil {
		b.Fatal(err)
	}

	// add account
	account := proto.Account{1}
	store.addTestAccount(b, types.PublicKey(account))

	// add hosts and contracts
	var hks []types.PublicKey
	for range nHosts {
		hk := store.addTestHost(b)
		store.addTestContract(b, hk)
		hks = append(hks, hk)
	}

	// insert sectors in batches
	hostIdx := 0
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
			hostIdx = (hostIdx + 1) % len(hks)
		}

		// pin slab
		if _, err := store.PinSlabs(account, time.Time{}, slabs.SlabPinParams{
			MinShards:     1,
			EncryptionKey: frand.Entropy256(),
			Sectors:       sectors,
		}); err != nil {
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

	// extend roots to 1TB worth of sectors and random shuffle
	for contractID, roots := range rootsByContract {
		for range nSectors - len(roots) {
			rootsByContract[contractID] = append(rootsByContract[contractID], frand.Entropy256())
		}
		frand.Shuffle(len(rootsByContract[contractID]), func(i, j int) {
			rootsByContract[contractID][i], rootsByContract[contractID][j] = rootsByContract[contractID][j], rootsByContract[contractID][i]
		})
	}

	// run benchmarks with various batch sizes
	for _, batchSize := range []int64{1000, 5000, 10000, nSectors} {
		b.Run(fmt.Sprintf("prunable_roots_batch_%d", batchSize), func(b *testing.B) {
			b.ResetTimer()
			b.SetBytes(batchSize * proto.SectorSize)
			for b.Loop() {
				fcid := types.FileContractID(hks[frand.Intn(len(hks))])
				prunable, err := store.PrunableContractRoots(fcid, rootsByContract[fcid][:batchSize])
				if err != nil {
					b.Fatal(err)
				} else if len(prunable) == 0 || len(prunable) == int(batchSize) {
					b.Fatal("unexpected number of prunable roots", len(prunable)) // assert it's not empty or all
				}
			}
		})
	}
}

// BenchmarkMarkContractBad benchmarks the performance of marking contracts as
// bad.
func BenchmarkMarkContractBad(b *testing.B) {
	const (
		numHosts            = 1000
		numContractsPerHost = 10
	)

	// prepare database
	store := initPostgres(b, zap.NewNop())
	contractIDs := make([]types.FileContractID, 0, numHosts*numContractsPerHost)
	if err := store.transaction(func(ctx context.Context, tx *txn) error {
		for range numHosts {
			var hostID int64
			hk := types.GeneratePrivateKey().PublicKey()
			err := tx.QueryRow(ctx, `INSERT INTO hosts (public_key, last_announcement) VALUES ($1, NOW()) RETURNING id;`, sqlPublicKey(hk)).Scan(&hostID)
			if err != nil {
				return err
			}
			for range numContractsPerHost {
				contractIDs = append(contractIDs, insertRandomContract(b, tx, hostID, hk))
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}

	for b.Loop() {
		rIdx := frand.Intn(len(contractIDs))
		fcid := contractIDs[rIdx]
		contractIDs = append(contractIDs[:rIdx], contractIDs[rIdx+1:]...)
		if err := store.MarkContractBad(fcid); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMarkUnrenewableContractsBad(b *testing.B) {
	const (
		numHosts            = 1000
		numContractsPerHost = 100
		batchSize           = 10
	)

	store := initPostgres(b, zap.NewNop())
	if err := store.transaction(func(ctx context.Context, tx *txn) error {
		for range numHosts {
			var hostID int64
			hk := types.GeneratePrivateKey().PublicKey()
			err := tx.QueryRow(ctx, `INSERT INTO hosts (public_key, last_announcement) VALUES ($1, NOW()) RETURNING id;`, sqlPublicKey(hk)).Scan(&hostID)
			if err != nil {
				return err
			}
			for range numContractsPerHost {
				insertRandomContract(b, tx, hostID, hk)
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}

	// assign proof heights in ascending order so we can batch through them
	// and avoid having to reset the database between iterations
	if _, err := store.pool.Exec(b.Context(), `
		WITH candidates AS (SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM contracts WHERE state IN (0, 1) AND renewed_to IS NULL AND good)
		UPDATE contracts c SET proof_height = candidates.rn FROM candidates WHERE c.id = candidates.id`); err != nil {
		b.Fatal(err)
	}

	// analyze so the planner has fresh statistics
	if _, err := store.pool.Exec(b.Context(), `VACUUM (ANALYZE) contracts`); err != nil {
		b.Fatal(err)
	}

	var cutoff uint64
	for b.Loop() {
		cutoff += batchSize
		err := store.MarkUnrenewableContractsBad(cutoff)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func (s *Store) addTestContract(t testing.TB, hk types.PublicKey, fcids ...types.FileContractID) types.FileContractID {
	t.Helper()

	var fcid types.FileContractID
	switch len(fcids) {
	case 0:
		fcid = types.FileContractID(hk)
	case 1:
		fcid = fcids[0]
	default:
		panic("developer error")
	}

	err := s.AddFormedContract(hk, fcid, newTestRevision(hk), types.ZeroCurrency, types.ZeroCurrency, types.ZeroCurrency, proto.Usage{})
	if err != nil {
		t.Fatal(err)
	}
	return fcid
}

// contractTrash returns the contract's trash.
func (s *Store) contractTrash(t testing.TB, contractID types.FileContractID) map[types.Hash256]int64 {
	t.Helper()
	trash, err := s.ContractSectorTrash(contractID, math.MaxInt64, 100)
	if err != nil {
		t.Fatal(err)
	}
	return trash
}

func newTestRevision(hk types.PublicKey) types.V2FileContract {
	return types.V2FileContract{
		HostPublicKey:    hk,
		Capacity:         200,
		Filesize:         100,
		FileMerkleRoot:   types.Hash256{1},
		ProofHeight:      600,
		ExpirationHeight: 800,
		RevisionNumber:   1,
		TotalCollateral:  types.Siacoins(100),
	}
}

func insertRandomContract(b *testing.B, tx *txn, hostID int64, hostKey types.PublicKey) (fcid types.FileContractID) {
	frand.Read(fcid[:])

	randomTime := func() time.Time {
		maxOneHour := time.Duration(frand.Uint64n(60*60)) * time.Second
		return time.Now().Add(-30 * time.Minute).Add(maxOneHour)
	}

	// randomContractState returns a random contract state that somewhat resembles production
	// distribution.
	//
	//   -  5%   Pending
	//   - 10%   Active
	//   - 75%   Resolved
	//   -  5%   Expired
	//   -  5%   Rejected
	randomContractState := func() contracts.ContractState {
		r := frand.Uint64n(100) // 0–99
		switch {
		case r < 5:
			return contracts.ContractStatePending
		case r < 15:
			return contracts.ContractStateActive
		case r < 90:
			return contracts.ContractStateResolved
		case r < 95:
			return contracts.ContractStateExpired
		default:
			return contracts.ContractStateRejected
		}
	}

	revision := newTestRevision(hostKey)
	revision.Filesize = frand.Uint64n(1e9)                                                            // random size
	revision.Capacity = revision.Filesize + frand.Uint64n(1e3)                                        // random capacity
	revision.RenterOutput.Value = types.Siacoins(100).Add(types.Siacoins(uint32(frand.Uint64n(100)))) // random allowance
	revision.ExpirationHeight = revision.ProofHeight + 1 + frand.Uint64n(200)                         // random expiration height
	if _, err := tx.Exec(b.Context(), `
		INSERT INTO contracts (host_id, contract_id, raw_revision, proof_height, expiration_height, contract_price, initial_allowance, miner_fee, total_collateral, remaining_allowance, state, good, size, capacity, last_broadcast_attempt, next_prune, formation) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17);`,
		hostID,
		sqlHash256(fcid),
		sqlFileContract(revision),
		revision.ProofHeight,
		revision.ExpirationHeight,
		sqlCurrency(types.ZeroCurrency),
		sqlCurrency(types.ZeroCurrency),
		sqlCurrency(types.ZeroCurrency),
		sqlCurrency(revision.RemainingAllowance().Add(types.Siacoins(1))), // 1SC more than initial allowance
		sqlCurrency(revision.RemainingAllowance()),
		sqlContractState(randomContractState()),
		frand.Uint64n(10) < 7, // random good state (70% good - based on production data)
		revision.Filesize,
		revision.Capacity,
		randomTime(), // random last_broadcast_attempt
		randomTime(), // random next_prune
		randomTime(), // random formation
	); err != nil {
		b.Fatal(err)
	} else if _, err := tx.Exec(b.Context(), `INSERT INTO contract_sectors_map (contract_id) VALUES ($1)`, sqlHash256(fcid)); err != nil {
		b.Fatal(err)
	} else if _, err := tx.Exec(b.Context(), `INSERT INTO contract_elements (contract_id, contract, leaf_index, merkle_proof) VALUES ($1, $2, $3, $4)`, sqlHash256(fcid), sqlFileContract(revision), 1, sqlMerkleProof([]types.Hash256{{1}})); err != nil {
		b.Fatal(err)
	}

	return
}
