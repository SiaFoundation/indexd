package slabs_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/alerts"
	"go.sia.tech/indexd/contracts"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/slabs"
	"go.sia.tech/indexd/testutils"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"lukechampine.com/frand"
)

// resetNextRepair makes every slab due for repair again
func resetNextRepair(t testing.TB, db *testStore) {
	t.Helper()
	if _, err := db.Exec(context.Background(), "UPDATE slabs SET next_repair_attempt = NOW() - INTERVAL '1 minute'"); err != nil {
		t.Fatal(err)
	}
}

// collectUnhealthy walks the cursor to the end
func collectUnhealthy(t testing.TB, db *testStore) []slabs.SlabID {
	t.Helper()
	var all []slabs.SlabID
	var cursor int64
	for {
		batch, next, err := db.UnhealthySlabs(cursor, 10)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, batch...)
		if next == 0 {
			break
		}
		cursor = next
	}
	return all
}

func TestMigrateSlab(t *testing.T) {
	log := zaptest.NewLogger(t)
	db := newMockStore(t)
	contractsMgr := newMockContractManager()
	am := newMockAccountManager()
	hm := newMockHostManager()

	a1 := types.PublicKey{1}
	db.AddTestAccount(t, a1)

	client := newMockHostClient()

	// create 4 hosts for initial slab sectors
	hostsList := make([]hosts.Host, 4)
	for i := range hostsList {
		sk := types.GeneratePrivateKey()
		h := client.addTestHost(sk)
		h.Settings.Prices.EgressPrice = types.Siacoins(uint32(i + 1))
		if i == 2 {
			h.Longitude = hostsList[0].Longitude
			h.Latitude = hostsList[0].Latitude
		}
		db.AddTestHost(t, h)
		client.hostSettings[h.PublicKey] = h.Settings
		hostsList[i] = h
		db.addTestContract(t, h.PublicKey)
		if i != 1 { // host 1's contract not in manager (makes it "bad")
			contractsMgr.contracts = append(contractsMgr.contracts, newTestContract(h.PublicKey))
		}
	}

	encryptionKey, shards, roots := testutils.NewTestShards(t, 2, 2)
	for i, sector := range shards[:3] {
		result, err := client.WriteSector(t.Context(), types.GeneratePrivateKey(), hostsList[i].PublicKey, sector)
		if err != nil {
			t.Fatal(err)
		} else if result.Root != roots[i] {
			t.Fatalf("expected root %v, got %v", roots[i], result.Root)
		}
	}

	slabIDs, err := db.PinSlabs(proto.Account(a1), time.Now().Add(time.Hour), slabs.SlabPinParams{
		EncryptionKey: encryptionKey,
		MinShards:     2,
		Sectors: []slabs.PinnedSector{
			{Root: roots[0], HostKey: hostsList[0].PublicKey},
			{Root: roots[1], HostKey: hostsList[1].PublicKey},
			{Root: roots[2], HostKey: hostsList[2].PublicKey},
			{Root: roots[3], HostKey: hostsList[3].PublicKey},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	slabID := slabIDs[0]

	for i := range roots {
		db.pinSectorToContract(t, roots[i], types.FileContractID(hostsList[i].PublicKey))
	}

	// mark sector 3 as lost (makes host 3 available for migration)
	if err := db.MarkSectorsLost(hostsList[3].PublicKey, []types.Hash256{roots[3]}); err != nil {
		t.Fatal(err)
	}
	// mark contract 1 as bad in DB (makes sector 1 need migration)
	if _, err := db.Exec(context.Background(), "UPDATE contracts SET good = FALSE WHERE host_id = (SELECT id FROM hosts WHERE public_key = $1)", hostsList[1].PublicKey[:]); err != nil {
		t.Fatal(err)
	}

	msk := types.GeneratePrivateKey()
	ssk := types.GeneratePrivateKey()
	alerter := alerts.NewManager()
	mgr := slabs.NewSlabManager(am, contractsMgr, hm, db, client, alerter, msk, ssk, slabs.WithLogger(log.Named("slabs")), slabs.WithMinHostDistance(0))

	for _, h := range hostsList {
		if err := am.UpdateServiceAccountBalance(h.PublicKey, mgr.MigrationAccount(), types.Siacoins(10)); err != nil {
			t.Fatal(err)
		}
	}

	resetNextRepair(t, db)

	// assert it's unhealthy
	unhealthSlabIDs := collectUnhealthy(t, db)
	if len(unhealthSlabIDs) != 1 {
		t.Fatalf("expected 1 slab, got %d", len(unhealthSlabIDs))
	} else if unhealthSlabIDs[0] != slabID {
		t.Fatalf("expected slab ID %v, got %v", slabID, unhealthSlabIDs[0])
	}

	if err := mgr.MigrateSlabs(context.Background(), unhealthSlabIDs, log.Named("migrate")); err != nil {
		t.Fatal(err)
	}

	assertMigrated := func(host types.PublicKey, potential []types.Hash256, n int) {
		t.Helper()
		potentialMap := make(map[types.Hash256]struct{}, len(potential))
		for _, root := range potential {
			potentialMap[root] = struct{}{}
		}
		migrated := db.migratedSectors(t, host)
		var count int
		for root := range migrated {
			if _, ok := potentialMap[root]; !ok {
				t.Fatalf("unexpected migrated sector %v for host %v", root, host)
			}
			count++
		}
		if count != n {
			t.Fatalf("expected %d migrated sectors for host %v, got %d", n, host, count)
		}
	}

	// assert we migrated one of the two unhealthy sectors to hosts[3]
	assertMigrated(hostsList[3].PublicKey, []types.Hash256{roots[1], roots[3]}, 1)

	resetNextRepair(t, db)

	// assert the slab is still unhealthy
	unhealthSlabIDs = collectUnhealthy(t, db)
	if len(unhealthSlabIDs) != 1 {
		t.Fatalf("expected 1 slab, got %d", len(unhealthSlabIDs))
	} else if unhealthSlabIDs[0] != slabID {
		t.Fatalf("expected slab ID %v, got %v", slabID, unhealthSlabIDs[0])
	}

	// add another good host to migrate to
	sk := types.GeneratePrivateKey()
	h5 := client.addTestHost(sk)
	h5.Settings.Prices.EgressPrice = types.Siacoins(5)
	db.AddTestHost(t, h5)
	client.hostSettings[h5.PublicKey] = h5.Settings
	db.addTestContract(t, h5.PublicKey)
	contractsMgr.contracts = append(contractsMgr.contracts, newTestContract(h5.PublicKey))
	if err := am.UpdateServiceAccountBalance(h5.PublicKey, mgr.MigrationAccount(), types.Siacoins(10)); err != nil {
		t.Fatal(err)
	}

	// migrate the slab again
	if err := mgr.MigrateSlabs(context.Background(), unhealthSlabIDs, log.Named("migrate")); err != nil {
		t.Fatal(err)
	}
	assertMigrated(h5.PublicKey, []types.Hash256{roots[1], roots[3]}, 1)

	// assert it's now healthy
	unhealthSlabIDs = collectUnhealthy(t, db)
	if len(unhealthSlabIDs) != 0 {
		t.Fatal("expected no unhealthy slabs")
	}
}

func TestSectorsToMigrate(t *testing.T) {
	hostIndex := byte(0)
	newHost := func(usable, blocked bool) hosts.Host {
		hostIndex++
		h := hosts.Host{
			Blocked:   blocked,
			PublicKey: types.PublicKey{hostIndex},
			Settings:  goodSettings,
			Latitude:  frand.Float64()*180 - 90,
			Longitude: frand.Float64()*360 - 180,
		}
		if usable {
			h.Usability = hosts.GoodUsability
		}
		return h
	}

	contractIndex := byte(0)
	newContract := func(hk types.PublicKey, goodForUpload bool) contracts.Contract {
		contractIndex++
		c := contracts.Contract{
			ID:                 types.FileContractID{contractIndex},
			HostKey:            hk,
			Good:               goodForUpload,
			RemainingAllowance: types.MaxCurrency,
			TotalCollateral:    types.MaxCurrency,

			ProofHeight:      200,
			ExpirationHeight: 300,
		}
		if err := c.GoodForAppend(goodSettings, 0, 0, 100); (err == nil) != goodForUpload {
			// sanity check
			t.Fatalf("contract %d: expected goodForUpload %v, got %v (%s)", contractIndex, goodForUpload, err == nil, err)
		}
		return c
	}

	// good host with good contract
	goodHost := newHost(true, false)
	goodContract := newContract(goodHost.PublicKey, true)

	// good host with no contract
	goodHostNoContract := newHost(true, false)

	// good host with bad contract
	badContract := newContract(goodHost.PublicKey, false)

	// good host with identical location as the good host
	sameLocationHost := newHost(true, false)
	sameLocationHost.Latitude = goodHost.Latitude
	sameLocationHost.Longitude = goodHost.Longitude
	sameLocationContract := newContract(sameLocationHost.PublicKey, true)

	// prepare a slab that has one good sector and multiple bad sectors for
	// various reasons
	slab := slabs.Slab{
		Sectors: []slabs.Sector{
			// good sector -> don't migrate
			{
				Root:       types.Hash256{1},
				ContractID: &goodContract.ID,
				HostKey:    &goodContract.HostKey,
			},
			// lost sector -> migrate
			{
				Root:       types.Hash256{2},
				ContractID: nil,
				HostKey:    nil,
			},
			// bad contract -> migrate
			{
				Root:       types.Hash256{3},
				ContractID: &badContract.ID,
				HostKey:    &badContract.HostKey,
			},
			// good contract with host on same location -> don't migrate
			{
				Root:       types.Hash256{4},
				ContractID: &sameLocationContract.ID,
				HostKey:    &sameLocationContract.HostKey,
			},
			// unpinned sector -> don't migrate (pinning loop will take care of it)
			{
				Root:    types.Hash256{5},
				HostKey: &goodHostNoContract.PublicKey,
			},
		},
	}

	// helper to assert result of sectorsToMigrate
	state := slabs.MigrationState{
		MaintenanceSettings: contracts.MaintenanceSettings{Period: 100},
		MinHostDistanceKm:   10,
	}
	assertResult := func(availableHosts []hosts.Host, healthyContracts []contracts.Contract, expectedRoots []int, expectedHosts []hosts.Host) {
		t.Helper()
		state.Hosts = availableHosts
		state.HealthyContracts = healthyContracts
		toRepair, toUse := slabs.SectorsToMigrate(slab, state)
		if len(toRepair) != len(expectedRoots) {
			t.Fatalf("expected %d roots to repair, got %d: %v", len(expectedRoots), len(toRepair), toRepair)
		} else if len(toUse) != len(expectedHosts) {
			t.Fatalf("expected %d hosts to use, got %d: %v", len(expectedHosts), len(toUse), toUse)
		}
		for i := range toRepair {
			if toRepair[i] != expectedRoots[i] {
				t.Fatalf("expected root %d to repair, got %d", expectedRoots[i], toRepair[i])
			}
		}
		expectedHostsMap := make(map[types.PublicKey]struct{})
		for i := range expectedHosts {
			expectedHostsMap[expectedHosts[i].PublicKey] = struct{}{}
		}
		for i := range toUse {
			if _, ok := expectedHostsMap[toUse[i]]; !ok {
				t.Fatalf("host %v is unexpected", toUse[i])
			}
		}
	}

	// with no contracts or hosts, all sectors require migration but no
	// contracts are available
	assertResult(nil, nil, []int{0, 1, 2, 3, 4}, nil)

	// with just the hosts and contracts the slab is stored on, only the
	// missing sectors should require migration and no candidates are available
	allHosts := []hosts.Host{goodHost, goodHostNoContract, sameLocationHost}
	allContracts := []contracts.Contract{goodContract, badContract, sameLocationContract}
	assertResult(allHosts, allContracts, []int{1, 2}, nil)

	// a host that doesn't accept contracts is migrated away from, even if it
	// is usable
	notAccepting := goodHost
	notAccepting.Settings.AcceptingContracts = false
	assertResult([]hosts.Host{notAccepting, goodHostNoContract, sameLocationHost}, allContracts, []int{0, 1, 2}, nil)

	// prepare a bunch of hosts and contracts which can't be used for repairs
	badHost2 := newHost(false, false)
	cBadHost2 := newContract(badHost2.PublicKey, true)

	blockedHost := newHost(true, true)
	cBlockedHost := newContract(blockedHost.PublicKey, true)

	sameLocationHost2 := newHost(true, false)
	sameLocationHost2.Latitude = goodHost.Latitude
	sameLocationHost2.Longitude = goodHost.Longitude
	cSameLocationHost2 := newContract(sameLocationHost2.PublicKey, true)

	// add the bad hosts+contracts and try again, expect same result
	allHosts = append(allHosts, badHost2, blockedHost, sameLocationHost2)
	allContracts = append(allContracts, cBadHost2, cBlockedHost, cSameLocationHost2)
	assertResult(allHosts, allContracts, []int{1, 2}, nil)

	// prepare 2 good hosts
	goodHost2 := newHost(true, false)
	cGoodHost2 := newContract(goodHost2.PublicKey, true)

	goodHost3 := newHost(true, false)
	cGoodHost3 := newContract(goodHost3.PublicKey, true)

	// should use them
	allHosts = append(allHosts, goodHost2, goodHost3)
	allContracts = append(allContracts, cGoodHost2, cGoodHost3)
	assertResult(allHosts, allContracts, []int{1, 2}, []hosts.Host{goodHost2, goodHost3})

	// add a host with a healthy contract that is not eligible for migration
	// uploads because it is in the renew window
	healthyOnlyHost := newHost(true, false)
	healthyOnlyContract := newContract(healthyOnlyHost.PublicKey, true)
	healthyOnlyContract.ProofHeight = 40 // within renew window

	slab.Sectors = append(slab.Sectors, slabs.Sector{
		Root:       types.Hash256{6},
		ContractID: &healthyOnlyContract.ID,
		HostKey:    &healthyOnlyContract.HostKey,
	})

	allHosts = append(allHosts, healthyOnlyHost)
	healthyAll := append(slices.Clone(allContracts), healthyOnlyContract)

	// sector 6 should not be migrated because its contract is healthy
	// the host should not be a candidate because it has no migration contract
	state.MaintenanceSettings.RenewWindow = 50
	assertResult(allHosts, healthyAll, []int{1, 2}, []hosts.Host{goodHost2, goodHost3})

	// when the healthy only contract is missing from the healthy list too,
	// the sector should be flagged for migration
	assertResult(allHosts, allContracts, []int{1, 2, 5}, []hosts.Host{goodHost2, goodHost3})
}

func newTestContract(hk types.PublicKey) contracts.Contract {
	return contracts.Contract{
		ID:                 types.FileContractID(hk),
		HostKey:            hk,
		Good:               true,
		RemainingAllowance: types.MaxCurrency,
		TotalCollateral:    types.MaxCurrency,
		ProofHeight:        200,
		ExpirationHeight:   300,
	}
}

func BenchmarkMigrateSlab(b *testing.B) {
	const (
		dataShards   = 10
		parityShards = 20
		totalShards  = dataShards + parityShards
		shardTimeout = 400 * time.Millisecond
	)

	benchMatrix := func(b *testing.B, badShards, nFailHosts, nBlockHosts int) {
		b.Helper()
		b.Run(fmt.Sprintf("bad %d fail %d block %d", badShards, nFailHosts, nBlockHosts), func(b *testing.B) {
			db := newMockStore(b, withStoreLogger(zap.NewNop()))
			am := newMockAccountManager()
			hm := newMockHostManager()
			client := newMockHostClient()
			contractsMgr := newMockContractManager()

			accountKey := types.PublicKey{1}
			db.AddTestAccount(b, accountKey)

			encryptionKey, shardData, roots := testutils.NewTestShards(b, dataShards, parityShards)

			// create slab hosts (one per sector)
			slabHosts := make([]hosts.Host, totalShards)
			for i := range slabHosts {
				sk := types.GeneratePrivateKey()
				h := client.addTestHost(sk)
				db.AddTestHost(b, h)
				client.hostSettings[h.PublicKey] = h.Settings
				slabHosts[i] = h
				db.addTestContract(b, h.PublicKey)
			}

			badParityHosts := slabHosts[dataShards : dataShards+badShards]
			badParityRoots := roots[dataShards : dataShards+badShards]
			failHosts := slabHosts[:nFailHosts]
			blockHosts := slabHosts[nFailHosts : nFailHosts+nBlockHosts]

			// write encrypted shards to their respective mock hosts
			for i, shard := range shardData {
				result, err := client.WriteSector(b.Context(), types.GeneratePrivateKey(), slabHosts[i].PublicKey, shard)
				if err != nil {
					b.Fatal(err)
				} else if result.Root != roots[i] {
					b.Fatalf("root mismatch at index %d", i)
				}
			}

			// pin the slab
			pinnedSectors := make([]slabs.PinnedSector, totalShards)
			for i := range pinnedSectors {
				pinnedSectors[i] = slabs.PinnedSector{
					Root:    roots[i],
					HostKey: slabHosts[i].PublicKey,
				}
			}
			slabIDs, err := db.PinSlabs(proto.Account(accountKey), time.Now().Add(time.Hour), slabs.SlabPinParams{
				EncryptionKey: encryptionKey,
				MinShards:     dataShards,
				Sectors:       pinnedSectors,
			})
			if err != nil {
				b.Fatal(err)
			}
			slabID := slabIDs[0]

			// pin each sector to its host's contract
			for i := range roots {
				db.pinSectorToContract(b, roots[i], types.FileContractID(slabHosts[i].PublicKey))
			}

			// all hosts get good contracts except parity hosts that need migration
			for _, h := range slabHosts[:dataShards] {
				contractsMgr.contracts = append(contractsMgr.contracts, newTestContract(h.PublicKey))
			}
			for _, h := range slabHosts[dataShards+badShards:] {
				contractsMgr.contracts = append(contractsMgr.contracts, newTestContract(h.PublicKey))
			}
			for _, h := range badParityHosts {
				if _, err := db.Exec(b.Context(),
					"UPDATE contracts SET good = FALSE WHERE host_id = (SELECT id FROM hosts WHERE public_key = $1)",
					h.PublicKey[:]); err != nil {
					b.Fatal(err)
				}
			}

			// configure failing and blocking hosts among the data shard
			// hosts to exercise overdrive behavior during download
			for _, h := range failHosts {
				client.failHosts[h.PublicKey] = errors.New("benchmark: host unavailable")
			}
			for _, h := range blockHosts {
				client.slowHosts[h.PublicKey] = time.Hour
			}

			// create upload-candidate hosts (separate from slab hosts)
			uploadCandidateKeys := make([]types.PublicKey, parityShards)
			for i := range uploadCandidateKeys {
				sk := types.GeneratePrivateKey()
				h := client.addTestHost(sk)
				db.AddTestHost(b, h)
				client.hostSettings[h.PublicKey] = h.Settings
				db.addTestContract(b, h.PublicKey)
				contractsMgr.contracts = append(contractsMgr.contracts, newTestContract(h.PublicKey))
				uploadCandidateKeys[i] = h.PublicKey
			}

			// create slab manager
			alerter := alerts.NewManager()
			mgr := slabs.NewSlabManager(am, contractsMgr, hm, db, client, alerter,
				types.GeneratePrivateKey(), types.GeneratePrivateKey(),
				slabs.WithLogger(zap.NewNop()),
				slabs.WithMinHostDistance(0),
			)
			mgr.SetShardTimeout(shardTimeout)

			// fund service accounts for migration operations
			for _, h := range slabHosts {
				if err := am.UpdateServiceAccountBalance(h.PublicKey, mgr.MigrationAccount(), types.Siacoins(100)); err != nil {
					b.Fatal(err)
				}
			}
			for _, hk := range uploadCandidateKeys {
				if err := am.UpdateServiceAccountBalance(hk, mgr.MigrationAccount(), types.Siacoins(100)); err != nil {
					b.Fatal(err)
				}
			}

			// reset restores DB state between benchmark iterations
			reset := func() {
				ctx := b.Context()
				for i, h := range badParityHosts {
					hk := h.PublicKey
					fcid := types.FileContractID(hk)
					if _, err := db.Exec(ctx, `
						UPDATE sectors
						SET host_id = (SELECT id FROM hosts WHERE public_key = $2),
							contract_sectors_map_id = (SELECT id FROM contract_sectors_map WHERE contract_id = $3),
							num_migrated = 0
						WHERE sector_root = $1`,
						badParityRoots[i][:], hk[:], fcid[:]); err != nil {
						b.Fatal(err)
					}
				}
				for _, h := range badParityHosts {
					if _, err := db.Exec(ctx,
						"UPDATE contracts SET good = FALSE WHERE host_id = (SELECT id FROM hosts WHERE public_key = $1)",
						h.PublicKey[:]); err != nil {
						b.Fatal(err)
					}
				}
				// restore stats counters modified by MigrateSector
				if _, err := db.Exec(ctx,
					"INSERT INTO stats_deltas (stat_name, stat_delta) VALUES ('num_pinned_sectors', $1)",
					badShards); err != nil {
					b.Fatal(err)
				}
				if _, err := db.Exec(ctx,
					"INSERT INTO stats_deltas (stat_name, stat_delta) VALUES ('num_unpinned_sectors', $1)",
					-badShards); err != nil {
					b.Fatal(err)
				}
				if _, err := db.Exec(ctx,
					"INSERT INTO stats_deltas (stat_name, stat_delta) VALUES ('num_migrated_sectors', $1)",
					-badShards); err != nil {
					b.Fatal(err)
				}
				// restore host unpinned_sectors for upload candidates
				for _, hk := range uploadCandidateKeys {
					if _, err := db.Exec(ctx,
						"UPDATE hosts SET unpinned_sectors = GREATEST(unpinned_sectors - 1, 0) WHERE public_key = $1",
						hk[:]); err != nil {
						b.Fatal(err)
					}
				}
				// clear uploaded sectors from upload candidates
				client.mu.Lock()
				for _, hk := range uploadCandidateKeys {
					delete(client.hostSectors, hk)
				}
				client.mu.Unlock()
				// replenish service account balances
				for _, h := range slabHosts {
					if err := am.UpdateServiceAccountBalance(h.PublicKey, mgr.MigrationAccount(), types.Siacoins(100)); err != nil {
						b.Fatal(err)
					}
				}
				for _, hk := range uploadCandidateKeys {
					if err := am.UpdateServiceAccountBalance(hk, mgr.MigrationAccount(), types.Siacoins(100)); err != nil {
						b.Fatal(err)
					}
				}
			}

			log := zap.NewNop()
			b.SetBytes(int64(badShards) * proto.SectorSize)
			b.ResetTimer()
			for b.Loop() {
				if err := mgr.MigrateSlabs(b.Context(), []slabs.SlabID{slabID}, log); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				// verify all bad shards were actually migrated
				for _, root := range badParityRoots {
					var numMigrated int
					if err := db.QueryRow(b.Context(), "SELECT num_migrated FROM sectors WHERE sector_root = $1", root[:]).Scan(&numMigrated); err != nil {
						b.Fatal(err)
					} else if numMigrated == 0 {
						b.Fatalf("sector %v was not migrated", root)
					}
				}
				reset()
				b.StartTimer()
			}
		})
	}

	// ideal: all hosts respond, only bad shards need migration
	for _, bad := range []int{1, 5, 10, 20} {
		benchMatrix(b, bad, 0, 0)
	}
	// failing: some good-shard hosts fail immediately
	for _, bad := range []int{5, 10} {
		benchMatrix(b, bad, bad, 0)
	}
	// blocking: some good-shard hosts block long enough to trigger overdrive
	for _, bad := range []int{5, 10} {
		benchMatrix(b, bad, 0, 5)
	}
}

// TestApplyMigrationResults exercises the persistence choke-point for remote
// migration results: lost-sector persistence, the Recovered=false gating that
// leaves repair state untouched, and recording a successful migration.
func TestApplyMigrationResults(t *testing.T) {
	log := zaptest.NewLogger(t)
	db := newMockStore(t)
	am := newMockAccountManager()
	hm := newMockHostManager()
	client := newMockHostClient()

	a1 := types.PublicKey{1}
	db.AddTestAccount(t, a1)

	// hosts 0-3 hold the slab's sectors; host 4 is a migration destination.
	hostsList := make([]hosts.Host, 5)
	for i := range hostsList {
		h := client.addTestHost(types.GeneratePrivateKey())
		db.AddTestHost(t, h)
		db.addTestContract(t, h.PublicKey)
		hostsList[i] = h
	}
	dest := hostsList[4]

	encryptionKey, _, roots := testutils.NewTestShards(t, 2, 2)
	slabIDs, err := db.PinSlabs(proto.Account(a1), time.Now().Add(time.Hour), slabs.SlabPinParams{
		EncryptionKey: encryptionKey,
		MinShards:     2,
		Sectors: []slabs.PinnedSector{
			{Root: roots[0], HostKey: hostsList[0].PublicKey},
			{Root: roots[1], HostKey: hostsList[1].PublicKey},
			{Root: roots[2], HostKey: hostsList[2].PublicKey},
			{Root: roots[3], HostKey: hostsList[3].PublicKey},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	slabID := slabIDs[0]

	mgr := slabs.NewSlabManager(am, newMockContractManager(), hm, db, client, alerts.NewManager(), types.GeneratePrivateKey(), types.GeneratePrivateKey(), slabs.WithLogger(log.Named("slabs")))

	failedRepairs := func() int {
		t.Helper()
		var n int
		if err := db.QueryRow(context.Background(), "SELECT consecutive_failed_repairs FROM slabs WHERE digest = $1", sqlHash256(slabID)).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// a failed recovery persists the discovered lost sectors but leaves the
	// repair state untouched so the slab is retried without backoff
	mgr.ApplyMigrationResults([]slabs.MigrationResult{{
		SlabID: slabID,
		Lost:   []slabs.Shard{{Root: roots[0], HostKey: hostsList[0].PublicKey}},
	}})
	if _, ok := db.lostSectors(t)[roots[0]]; !ok {
		t.Fatal("expected lost sector to be persisted")
	} else if n := failedRepairs(); n != 0 {
		t.Fatalf("expected repair state to be untouched, got %d failed repairs", n)
	}

	// a successful result records the new location and resets the repair state
	mgr.ApplyMigrationResults([]slabs.MigrationResult{{
		SlabID:    slabID,
		Migrated:  []slabs.Shard{{Root: roots[1], HostKey: dest.PublicKey}},
		Recovered: true,
		Success:   true,
	}})
	if _, ok := db.migratedSectors(t, dest.PublicKey)[roots[1]]; !ok {
		t.Fatal("expected sector to be migrated to the destination host")
	} else if n := failedRepairs(); n != 0 {
		t.Fatalf("expected successful repair, got %d failed repairs", n)
	}

	// an unrecoverable result still persists the shards that did migrate and
	// leaves the repair state alone
	const reason = "shard root mismatch"
	mgr.ApplyMigrationResults([]slabs.MigrationResult{{
		SlabID:              slabID,
		Migrated:            []slabs.Shard{{Root: roots[2], HostKey: dest.PublicKey}},
		Recovered:           true,
		UnrecoverableReason: reason,
	}})
	if _, ok := db.migratedSectors(t, dest.PublicKey)[roots[2]]; !ok {
		t.Fatal("expected sector to be migrated to the destination host")
	} else if n := failedRepairs(); n != 0 {
		t.Fatalf("expected repair state to be untouched, got %d failed repairs", n)
	}

	var neverRepairable bool
	var gotReason sql.NullString
	if err := db.QueryRow(context.Background(), "SELECT unrecoverable_since IS NOT DISTINCT FROM 'epoch', unrecoverable_reason FROM slabs WHERE digest = $1", sqlHash256(slabID)).Scan(&neverRepairable, &gotReason); err != nil {
		t.Fatal(err)
	} else if !neverRepairable {
		t.Fatal("expected slab to be marked unrecoverable")
	} else if gotReason.String != reason {
		t.Fatalf("expected reason %q, got %q", reason, gotReason.String)
	}
}

// TestMigrateSlabUnrecoverable covers the full path from a reconstructed shard
// failing its root check to the slab leaving the repair rotation.
func TestMigrateSlabUnrecoverable(t *testing.T) {
	log := zaptest.NewLogger(t)
	db := newMockStore(t)
	contractsMgr := newMockContractManager()
	am := newMockAccountManager()
	hm := newMockHostManager()
	client := newMockHostClient()

	a1 := types.PublicKey{1}
	db.AddTestAccount(t, a1)

	// four good hosts; the fourth doubles as the migration destination
	hostsList := make([]hosts.Host, 4)
	for i := range hostsList {
		h := client.addTestHost(types.GeneratePrivateKey())
		db.AddTestHost(t, h)
		client.hostSettings[h.PublicKey] = h.Settings
		hostsList[i] = h
		db.addTestContract(t, h.PublicKey)
		contractsMgr.contracts = append(contractsMgr.contracts, newTestContract(h.PublicKey))
	}

	// upload 3 shards of a 2-of-4 slab so the fourth can be reconstructed
	encryptionKey, shards, roots := testutils.NewTestShards(t, 2, 2)
	for i, sector := range shards[:3] {
		if _, err := client.WriteSector(t.Context(), types.GeneratePrivateKey(), hostsList[i].PublicKey, sector); err != nil {
			t.Fatal(err)
		}
	}

	// pin the last sector with a root no data will ever hash to
	badRoot := frand.Entropy256()
	slabIDs, err := db.PinSlabs(proto.Account(a1), time.Now().Add(time.Hour), slabs.SlabPinParams{
		EncryptionKey: encryptionKey,
		MinShards:     2,
		Sectors: []slabs.PinnedSector{
			{Root: roots[0], HostKey: hostsList[0].PublicKey},
			{Root: roots[1], HostKey: hostsList[1].PublicKey},
			{Root: roots[2], HostKey: hostsList[2].PublicKey},
			{Root: badRoot, HostKey: hostsList[3].PublicKey},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	slabID := slabIDs[0]
	for i := range 3 {
		db.pinSectorToContract(t, roots[i], types.FileContractID(hostsList[i].PublicKey))
	}

	// lose the bad sector so it needs migration
	if err := db.MarkSectorsLost(hostsList[3].PublicKey, []types.Hash256{badRoot}); err != nil {
		t.Fatal(err)
	}

	mgr := slabs.NewSlabManager(am, contractsMgr, hm, db, client, alerts.NewManager(), types.GeneratePrivateKey(), types.GeneratePrivateKey(), slabs.WithLogger(log.Named("slabs")), slabs.WithMinHostDistance(0))
	for _, h := range hostsList {
		if err := am.UpdateServiceAccountBalance(h.PublicKey, mgr.MigrationAccount(), types.Siacoins(10)); err != nil {
			t.Fatal(err)
		}
	}

	if unhealthy := collectUnhealthy(t, db); len(unhealthy) != 1 || unhealthy[0] != slabID {
		t.Fatalf("expected the slab to need repair, got %v", unhealthy)
	}

	if err := mgr.MigrateSlabs(context.Background(), []slabs.SlabID{slabID}, log.Named("migrate")); err != nil {
		t.Fatal(err)
	}

	// unrecoverable, with the reason recorded and the repair state untouched
	var neverRepairable bool
	var reason sql.NullString
	var failedRepairs int
	if err := db.QueryRow(context.Background(), `
		SELECT unrecoverable_since IS NOT DISTINCT FROM 'epoch', unrecoverable_reason, consecutive_failed_repairs
		FROM slabs WHERE digest = $1`, sqlHash256(slabID)).Scan(&neverRepairable, &reason, &failedRepairs); err != nil {
		t.Fatal(err)
	} else if !neverRepairable {
		t.Fatal("expected the slab to be marked unrecoverable")
	} else if !strings.Contains(reason.String, "1 shard(s) did not hash") {
		t.Fatalf("unexpected reason %q", reason.String)
	} else if failedRepairs != 0 {
		t.Fatalf("expected repair state to be untouched, got %d failed repairs", failedRepairs)
	}

	// and never handed out for repair again
	resetNextRepair(t, db)
	if unhealthy := collectUnhealthy(t, db); len(unhealthy) != 0 {
		t.Fatalf("expected no slabs to need repair, got %v", unhealthy)
	}
}

// TestApplyMigrationResultsRecoveryFailures tests how migration results update
// the slab's recovery window.
func TestApplyMigrationResultsRecoveryFailures(t *testing.T) {
	log := zaptest.NewLogger(t)
	db := newMockStore(t)
	client := newMockHostClient()

	a1 := types.PublicKey{1}
	db.AddTestAccount(t, a1)

	host := client.addTestHost(types.GeneratePrivateKey())
	db.AddTestHost(t, host)
	db.addTestContract(t, host.PublicKey)

	pin := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: frand.Entropy256(), HostKey: host.PublicKey}},
	}
	slabIDs, err := db.PinSlabs(proto.Account(a1), time.Now(), pin)
	if err != nil {
		t.Fatal(err)
	}
	slabID := slabIDs[0]

	mgr := slabs.NewSlabManager(newMockAccountManager(), newMockContractManager(), newMockHostManager(), db, client, alerts.NewManager(), types.GeneratePrivateKey(), types.GeneratePrivateKey(), slabs.WithLogger(log.Named("slabs")))

	failed := slabs.MigrationResult{SlabID: slabID}
	apply := func(res slabs.MigrationResult) {
		t.Helper()
		if err := mgr.ApplyMigrationResults([]slabs.MigrationResult{res}); err != nil {
			t.Fatal(err)
		}
	}
	recoveryState := func() (since sql.NullTime, reason sql.NullString) {
		t.Helper()
		if err := db.QueryRow(context.Background(), `
			SELECT unrecoverable_since, unrecoverable_reason
			FROM slabs WHERE digest = $1`, sqlHash256(slabID)).Scan(&since, &reason); err != nil {
			t.Fatal(err)
		}
		return
	}
	assertRecoveryState := func(expected sql.NullTime, expectedReason string) {
		t.Helper()
		if since, reason := recoveryState(); since.Valid != expected.Valid || !since.Time.Equal(expected.Time) {
			t.Fatalf("expected unrecoverable since %v, got %v", expected, since)
		} else if reason.Valid != (expectedReason != "") || reason.String != expectedReason {
			t.Fatalf("expected reason %q, got %v", expectedReason, reason)
		}
	}
	// backdateRecoveryWindow starts the slab's recovery window age ago and
	// returns its start
	backdateRecoveryWindow := func(age time.Duration) sql.NullTime {
		t.Helper()
		since := sql.NullTime{Time: time.Now().Add(-age).UTC().Truncate(time.Microsecond), Valid: true}
		if _, err := db.Exec(context.Background(), `UPDATE slabs SET unrecoverable_since = $2 WHERE digest = $1`, sqlHash256(slabID), since.Time); err != nil {
			t.Fatal(err)
		}
		return since
	}
	assertUnhealthySlabs := func(expected ...slabs.SlabID) {
		t.Helper()
		resetNextRepair(t, db)
		if unhealthy := collectUnhealthy(t, db); !slices.Equal(unhealthy, expected) {
			t.Fatalf("expected unhealthy slabs %v, got %v", expected, unhealthy)
		}
	}

	// a failed recovery while the slab's sector is still stored on a host,
	// e.g. because the host was unreachable, doesn't count
	assertRecoveryState(sql.NullTime{}, "")
	apply(failed)
	assertRecoveryState(sql.NullTime{}, "")

	// a failed recovery that finds the sector lost starts the recovery window,
	// since the sector is marked lost first, and further failures continue it
	// without marking the slab unrecoverable
	started := time.Now().Add(-time.Second)
	lost := []slabs.Shard{{Root: pin.Sectors[0].Root, HostKey: host.PublicKey}}
	apply(slabs.MigrationResult{SlabID: slabID, Lost: lost})
	first, _ := recoveryState()
	if !first.Valid || first.Time.Before(started) || first.Time.After(time.Now()) {
		t.Fatalf("expected recovery window to start now, got %v", first)
	}
	apply(failed)
	assertRecoveryState(first, "")

	// failures within the recovery window leave the slab unhealthy
	within := backdateRecoveryWindow(24 * time.Hour)
	for range 3 {
		apply(failed)
	}
	assertRecoveryState(within, "")
	assertUnhealthySlabs(slabID)

	// a recovery resets the recovery window, even if uploading failed or the
	// slab was already marked unrecoverable
	for _, success := range []bool{false, true} {
		apply(failed)
		expired := backdateRecoveryWindow(slabs.RecoveryWindow + 24*time.Hour)
		assertUnhealthySlabs(slabID)
		apply(failed)
		assertRecoveryState(expired, slabs.RecoveryFailedReason)
		assertUnhealthySlabs()
		apply(slabs.MigrationResult{SlabID: slabID, Recovered: true, Success: success})
		assertRecoveryState(sql.NullTime{}, "")
		assertUnhealthySlabs(slabID)
	}

	// a slab that can never be fully repaired leaves the repair rotation
	// whether or not it was recovered
	neverRepairable := sql.NullTime{Time: time.Unix(0, 0), Valid: true}
	for _, recovered := range []bool{false, true} {
		apply(failed)
		apply(slabs.MigrationResult{SlabID: slabID, Recovered: recovered, UnrecoverableReason: "shard root mismatch"})
		assertRecoveryState(neverRepairable, "shard root mismatch")
		assertUnhealthySlabs()

		// later results don't revive it
		apply(failed)
		apply(slabs.MigrationResult{SlabID: slabID, Recovered: true})
		assertRecoveryState(neverRepairable, "shard root mismatch")
		assertUnhealthySlabs()

		// re-pinning revives it and resets the recovery window
		if _, err := db.PinSlabs(proto.Account(a1), time.Now(), pin); err != nil {
			t.Fatal(err)
		}
		assertRecoveryState(sql.NullTime{}, "")
		if err := db.MarkSectorsLost(host.PublicKey, []types.Hash256{pin.Sectors[0].Root}); err != nil {
			t.Fatal(err)
		}
		assertUnhealthySlabs(slabID)
	}

	// a stale result for a slab that no longer exists is not an error
	if err := mgr.ApplyMigrationResults([]slabs.MigrationResult{{SlabID: slabs.SlabID(frand.Entropy256())}}); err != nil {
		t.Fatal(err)
	}
}

// TestMigrateSlabRecoveryCanceled asserts a canceled recovery still reports
// the sectors it found lost.
func TestMigrateSlabRecoveryCanceled(t *testing.T) {
	client := newMockHostClient()
	source := client.addTestHost(types.GeneratePrivateKey())
	dest := client.addTestHost(types.GeneratePrivateKey())

	key, shards, roots := testutils.NewTestShards(t, 1, 0)
	if _, err := client.WriteSector(t.Context(), types.GeneratePrivateKey(), source.PublicKey, shards[0]); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// the host reports the sector lost as the migration is shut down
	client.readHooks[roots[0]] = cancel
	client.integrityErrors[roots[0]] = deserializeRPCErr(proto.ErrSectorNotFound)
	migrator := slabs.NewMigrator(client, types.GeneratePrivateKey(), zaptest.NewLogger(t))

	slab := slabs.Slab{
		EncryptionKey: key,
		MinShards:     1,
		Sectors:       []slabs.Sector{{Root: roots[0], HostKey: &source.PublicKey}},
	}
	state := slabs.MigrationState{
		Hosts:            []hosts.Host{dest},
		HealthyContracts: []contracts.Contract{newTestContract(dest.PublicKey)},
	}

	res, attempted := migrator.MigrateSlab(ctx, slab, state)
	if ctx.Err() == nil {
		t.Fatal("expected cancellation during recovery")
	} else if !attempted {
		t.Fatal("expected the canceled recovery to be reported")
	} else if res.Recovered {
		t.Fatal("expected the slab not to be recovered")
	} else if len(res.Lost) != 1 || res.Lost[0].Root != roots[0] || res.Lost[0].HostKey != source.PublicKey {
		t.Fatalf("expected the lost sector to be reported, got %v", res.Lost)
	}
}
