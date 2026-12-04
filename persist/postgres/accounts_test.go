package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/slabs"
	"go.sia.tech/indexd/spaces"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"lukechampine.com/frand"
)

func (s *Store) addTestAccount(t testing.TB, ak types.PublicKey, opts ...accounts.AddAccountOption) {
	connectKey := fmt.Sprintf("test-connect-key-%x", frand.Bytes(8))
	_, err := s.AddAppConnectKey(accounts.AppConnectKeyRequest{
		Key:         connectKey,
		Description: "test connect key",
		Quota:       "default",
	})
	if err != nil {
		t.Fatalf("failed to add app connect key: %v", err)
	}

	err = s.transaction(func(ctx context.Context, tx *txn) error {
		if err := addAccount(ctx, tx, connectKey, ak, accounts.AppMeta{}, opts...); err != nil {
			return fmt.Errorf("failed to add account: %w", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("failed to add account: %v", err)
	}
}

func TestAccounts(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	assertAccount := func(t *testing.T, acc accounts.Account, expectedKey types.PublicKey, maxData uint64) {
		t.Helper()
		switch {
		case types.PublicKey(acc.AccountKey) != expectedKey:
			t.Fatalf("expected account key %s, got %s", expectedKey, acc.AccountKey)
		case uint64(acc.MaxPinnedData) != maxData:
			t.Fatalf("expected max data %d, got %d", maxData, acc.MaxPinnedData)
		case acc.Ready:
			t.Fatal("expected account to be not ready")
		}
	}

	pk1 := types.GeneratePrivateKey().PublicKey()
	store.addTestAccount(t, pk1)

	pk3 := types.GeneratePrivateKey().PublicKey()
	store.addTestAccount(t, pk3, accounts.WithMaxPinnedData(100))

	// fetch only user accounts
	accs, err := store.Accounts(0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 2 {
		t.Fatal("unexpected accounts", accs)
	}
	assertAccount(t, accs[0], pk1, math.MaxInt64)
	assertAccount(t, accs[1], pk3, 100)

	// add accounts associated with connect key
	// create a test quota with specific limits
	store.addTestQuota(t, "test-100", 100, 10)

	const connectKey = "foobar"
	if _, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
		Key:         connectKey,
		Description: "test connect key",
		Quota:       "test-100",
	}); err != nil {
		t.Fatal("failed to add app connect key:", err)
	}

	pk4 := types.GeneratePrivateKey().PublicKey()
	if err := store.RegisterAppKey(connectKey, pk4, accounts.AppMeta{}); err != nil {
		t.Fatal("failed to use app connect key:", err)
	}
	pk5 := types.GeneratePrivateKey().PublicKey()
	if err := store.RegisterAppKey(connectKey, pk5, accounts.AppMeta{}); err != nil {
		t.Fatal("failed to use app connect key:", err)
	}

	accs, err = store.Accounts(0, 10, accounts.WithConnectKey(connectKey))
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 2 {
		t.Fatal("unexpected accounts", accs)
	}
	assertAccount(t, accs[0], pk4, math.MaxInt64)
	assertAccount(t, accs[1], pk5, math.MaxInt64)

	_, err = store.Accounts(0, 10, accounts.WithConnectKey("invalidkey"))
	if !errors.Is(err, accounts.ErrKeyNotFound) {
		t.Fatalf("expected %q, got %q", accounts.ErrKeyNotFound, err)
	}
}

func TestAccountReady(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	apk, _ := store.addTestAppConnectKey(t)
	ak := types.GeneratePrivateKey().PublicKey()
	store.addTestAccountForKey(t, apk, ak)

	assertReady := func(t *testing.T, expected bool) {
		t.Helper()

		acc, err := store.Account(ak)
		if err != nil {
			t.Fatal(err)
		} else if acc.Ready != expected {
			t.Fatalf("expected account ready=%v, got %v", expected, acc.Ready)
		}

		accs, err := store.Accounts(0, 10)
		if err != nil {
			t.Fatal(err)
		} else if len(accs) != 1 {
			t.Fatalf("expected 1 account, got %d", len(accs))
		} else if accs[0].Ready != expected {
			t.Fatalf("expected listed account ready=%v, got %v", expected, accs[0].Ready)
		}
	}

	assertReady(t, false)

	// fund the pool on ReadyHostThreshold hosts and attach the account
	var hosts []types.PublicKey
	var pools []accounts.HostPool
	for range accounts.ReadyHostThreshold {
		hk := store.addTestHost(t)
		p, err := store.HostPoolsForFunding(hk, "default", time.Time{}, 1)
		if err != nil {
			t.Fatal(err)
		} else if len(p) != 1 {
			t.Fatal("expected one pool", len(p))
		}
		p[0].NextFund = time.Now().Add(time.Hour)
		hosts = append(hosts, hk)
		pools = append(pools, p[0])
	}

	// mark the last pool as failed
	pools[len(pools)-1].ConsecutiveFailedFunds = 1
	if err := store.UpdateHostPools(pools); err != nil {
		t.Fatal(err)
	}

	// attach the account on every host
	for i, p := range pools {
		if err := store.InsertPoolAttachments(hosts[i], []accounts.PendingAttachment{
			{AccountKey: proto.Account(ak), PoolKey: p.PoolKey},
		}); err != nil {
			t.Fatal(err)
		}
	}

	// last host has consecutive_failed_funds = 1, so only 29 ready
	assertReady(t, false)

	// fix the last host
	pools[len(pools)-1].ConsecutiveFailedFunds = 0
	if err := store.UpdateHostPools(pools[len(pools)-1:]); err != nil {
		t.Fatal(err)
	}
	assertReady(t, true)
}

func TestAccountQuotaFields(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	const connectKey = "quota-aware-account"

	// helper to set pinned_data for an account and the connect key
	setUsage := func(t *testing.T, ak types.PublicKey, accountUsage, connectKeyUsage uint64) {
		t.Helper()
		if err := store.transaction(func(ctx context.Context, tx *txn) error {
			if _, err := tx.Exec(ctx, `UPDATE accounts SET pinned_data = $2, pinned_size = $2 WHERE public_key = $1`, sqlPublicKey(ak), accountUsage); err != nil {
				return err
			} else if _, err := tx.Exec(ctx, `UPDATE app_connect_keys SET pinned_data = $2, pinned_size = $2 WHERE app_key = $1`, connectKey, connectKeyUsage); err != nil {
				return err
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// helper that asserts account fields via both Account() and Accounts()
	assertAccount := func(t *testing.T, ak types.PublicKey, maxPinned, quotaMaxPinned, pinned, connectKeyPinned uint64) {
		t.Helper()

		check := func(t *testing.T, acc accounts.Account) {
			t.Helper()
			switch {
			case acc.MaxPinnedData != maxPinned:
				t.Fatalf("expected max pinned data %d, got %d", maxPinned, acc.MaxPinnedData)
			case acc.QuotaMaxPinnedData != quotaMaxPinned:
				t.Fatalf("expected quota max pinned data %d, got %d", quotaMaxPinned, acc.QuotaMaxPinnedData)
			case acc.PinnedData != pinned:
				t.Fatalf("expected pinned data %d, got %d", pinned, acc.PinnedData)
			case acc.ConnectKeyPinnedData != connectKeyPinned:
				t.Fatalf("expected connect key pinned data %d, got %d", connectKeyPinned, acc.ConnectKeyPinnedData)
			}
		}

		acc, err := store.Account(ak)
		if err != nil {
			t.Fatal(err)
		}
		check(t, acc)

		accs, err := store.Accounts(0, 100, accounts.WithConnectKey(connectKey))
		if err != nil {
			t.Fatal(err)
		}
		for _, acc := range accs {
			if types.PublicKey(acc.AccountKey) == ak {
				check(t, acc)
				return
			}
		}
		t.Fatal("expected to find account in list")
	}

	store.addTestQuota(t, "test-quota", 1000, 10)
	if _, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
		Key:         connectKey,
		Description: "test connect key",
		Quota:       "test-quota",
	}); err != nil {
		t.Fatal(err)
	}

	acc1 := types.GeneratePrivateKey().PublicKey()
	if err := store.RegisterAppKey(connectKey, acc1, accounts.AppMeta{}); err != nil {
		t.Fatal(err)
	}

	appLimit := uint64(500)
	if err := store.UpdateAccount(acc1, accounts.UpdateAccountRequest{
		MaxPinnedData: &appLimit,
	}); err != nil {
		t.Fatal(err)
	}

	// quota is the bottleneck: app has 100 left but quota only has 50
	setUsage(t, acc1, 400, 950)
	assertAccount(t, acc1, 500, 1000, 400, 950)

	// app limit is the bottleneck: app has 50 left but quota has 500
	setUsage(t, acc1, 450, 500)
	assertAccount(t, acc1, 500, 1000, 450, 500)

	// quota fully exhausted
	setUsage(t, acc1, 400, 1000)
	assertAccount(t, acc1, 500, 1000, 400, 1000)

	// app limit fully exhausted
	setUsage(t, acc1, 500, 800)
	assertAccount(t, acc1, 500, 1000, 500, 800)

	// no usage
	setUsage(t, acc1, 0, 0)
	assertAccount(t, acc1, 500, 1000, 0, 0)
}

func TestUpdateAccount(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	pk := types.GeneratePrivateKey().PublicKey()
	store.addTestAccount(t, pk)

	assertAccount := func(t *testing.T, acc accounts.Account, maxPinned uint64, name, description string) {
		t.Helper()
		switch {
		case acc.MaxPinnedData != maxPinned:
			t.Fatalf("expected max pinned data %d, got %d", maxPinned, acc.MaxPinnedData)
		case acc.FriendlyName != name:
			t.Fatalf("expected friendly name %q, got %q", name, acc.FriendlyName)
		case acc.FriendlyDescription != description:
			t.Fatalf("expected friendly description %q, got %q", description, acc.FriendlyDescription)
		}
	}

	// assertUpdated checks both Account and Accounts
	assertUpdated := func(t *testing.T, maxPinned uint64, name, description string) {
		t.Helper()
		acc, err := store.Account(pk)
		if err != nil {
			t.Fatal(err)
		}
		assertAccount(t, acc, maxPinned, name, description)

		accs, err := store.Accounts(0, 10)
		if err != nil {
			t.Fatal(err)
		} else if len(accs) != 1 {
			t.Fatalf("expected 1 account, got %d", len(accs))
		}
		assertAccount(t, accs[0], maxPinned, name, description)
	}

	assertUpdated(t, math.MaxInt64, "", "")

	// steps run in order, unset fields keep the previous step's value
	steps := []struct {
		label       string
		req         accounts.UpdateAccountRequest
		maxPinned   uint64
		name        string
		description string
	}{
		{"no fields set is a no-op", accounts.UpdateAccountRequest{}, math.MaxInt64, "", ""},
		{"set only the friendly name", accounts.UpdateAccountRequest{FriendlyName: new("laptop")}, math.MaxInt64, "laptop", ""},
		{"set only the friendly description", accounts.UpdateAccountRequest{FriendlyDescription: new("work laptop")}, math.MaxInt64, "laptop", "work laptop"},
		{"set only the max pinned data", accounts.UpdateAccountRequest{MaxPinnedData: new(uint64(1000))}, 1000, "laptop", "work laptop"},
		{"set all fields at once", accounts.UpdateAccountRequest{MaxPinnedData: new(uint64(2000)), FriendlyName: new("desktop"), FriendlyDescription: new("home desktop")}, 2000, "desktop", "home desktop"},
		{"empty strings clear the friendly fields", accounts.UpdateAccountRequest{FriendlyName: new(""), FriendlyDescription: new("")}, 2000, "", ""},
	}
	for _, step := range steps {
		t.Run(step.label, func(t *testing.T) {
			if err := store.UpdateAccount(pk, step.req); err != nil {
				t.Fatal(err)
			}
			assertUpdated(t, step.maxPinned, step.name, step.description)
		})
	}

	// unknown account
	if err := store.UpdateAccount(types.GeneratePrivateKey().PublicKey(), accounts.UpdateAccountRequest{FriendlyName: new("foo")}); !errors.Is(err, accounts.ErrNotFound) {
		t.Fatalf("expected %v, got %v", accounts.ErrNotFound, err)
	}

	// soft-deleted account
	if err := store.DeleteAccount(proto.Account(pk)); err != nil {
		t.Fatal(err)
	} else if err := store.UpdateAccount(pk, accounts.UpdateAccountRequest{FriendlyName: new("foo")}); !errors.Is(err, accounts.ErrNotFound) {
		t.Fatalf("expected %v, got %v", accounts.ErrNotFound, err)
	}
}

func TestAccountsSorting(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	setLastUsed := func(t *testing.T, pk types.PublicKey, lastUsed time.Time) {
		t.Helper()
		if _, err := store.pool.Exec(t.Context(), `UPDATE accounts SET last_used = $1 WHERE public_key = $2`, lastUsed, sqlPublicKey(pk)); err != nil {
			t.Fatal(err)
		}
	}

	assertPage := func(t *testing.T, offset, limit int, expected []types.PublicKey, opts ...accounts.QueryAccountsOpt) {
		t.Helper()
		accs, err := store.Accounts(offset, limit, opts...)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]types.PublicKey, 0, len(accs))
		for _, acc := range accs {
			got = append(got, types.PublicKey(acc.AccountKey))
		}
		if !slices.Equal(got, expected) {
			t.Fatalf("expected %v, got %v", expected, got)
		}
	}

	pks := make([]types.PublicKey, 4)
	for i := range pks {
		pks[i] = types.GeneratePrivateKey().PublicKey()
		store.addTestAccount(t, pks[i])
	}

	// pks[1] and pks[3] tie on last_used
	now := time.Now().Truncate(time.Microsecond)
	setLastUsed(t, pks[0], now.Add(-time.Hour))
	setLastUsed(t, pks[1], now.Add(-3*time.Hour))
	setLastUsed(t, pks[2], now)
	setLastUsed(t, pks[3], now.Add(-3*time.Hour))

	// without sorting, accounts are returned in creation order
	assertPage(t, 0, 10, pks)

	// ascending, ties broken by creation order
	assertPage(t, 0, 10, []types.PublicKey{pks[1], pks[3], pks[0], pks[2]}, accounts.WithSorting("lastUsed", false))

	// descending, ties still broken by creation order
	assertPage(t, 0, 10, []types.PublicKey{pks[2], pks[0], pks[1], pks[3]}, accounts.WithSorting("lastUsed", true))

	// pagination respects the sort order
	assertPage(t, 1, 2, []types.PublicKey{pks[0], pks[1]}, accounts.WithSorting("lastUsed", true))

	// invalid sort field
	if _, err := store.Accounts(0, 10, accounts.WithSorting("foo", false)); !errors.Is(err, accounts.ErrInvalidSortField) {
		t.Fatalf("expected %v, got %v", accounts.ErrInvalidSortField, err)
	}
}

func TestAddAccount(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	test := func(t *testing.T, addAccount func(types.PublicKey, accounts.AppMeta, ...accounts.AddAccountOption) error) {
		pk := types.GeneratePrivateKey().PublicKey()
		appID := frand.Entropy256()
		err := addAccount(pk, accounts.AppMeta{
			ID:          appID,
			Name:        "name",
			Description: "description",
			LogoURL:     "logoURL",
			ServiceURL:  "serviceURL",
		},
			accounts.WithMaxPinnedData(1000),
		)
		if err != nil {
			t.Fatal(err)
		}
		err = addAccount(pk, accounts.AppMeta{})
		if !errors.Is(err, accounts.ErrExists) {
			t.Fatal("expected ErrExists, got", err)
		}
		accs, err := store.Accounts(0, 1)
		if err != nil {
			t.Fatal(err)
		} else if len(accs) != 1 || types.PublicKey(accs[0].AccountKey) != pk {
			t.Fatal("unexpected accounts", accs)
		}
		acc, err := store.Account(pk)
		if err != nil {
			t.Fatal(err)
		} else if acc.App.ID != appID {
			t.Fatalf("expected app ID %s, got %s", appID, acc.App.ID)
		} else if acc.App.Name != "name" {
			t.Fatalf("expected name %q, got %q", "name", acc.App.Name)
		} else if acc.App.Description != "description" {
			t.Fatalf("expected description %q, got %q", "description", acc.App.Description)
		} else if acc.App.LogoURL != "logoURL" {
			t.Fatalf("expected logo URL %q, got %q", "logoURL", acc.App.LogoURL)
		} else if acc.App.ServiceURL != "serviceURL" {
			t.Fatalf("expected service URL %q, got %q", "serviceURL", acc.App.ServiceURL)
		} else if acc.MaxPinnedData != 1000 {
			t.Fatalf("expected max pinned data %d, got %d", 1000, acc.MaxPinnedData)
		}
	}

	t.Run("user account", func(t *testing.T) {
		connectKey := fmt.Sprintf("test-connect-key-%x", frand.Bytes(8))
		_, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
			Key:         connectKey,
			Description: "test connect key",
			Quota:       "default",
		})
		if err != nil {
			t.Fatal("failed to add app connect key:", err)
		}
		test(t, func(pk types.PublicKey, meta accounts.AppMeta, opts ...accounts.AddAccountOption) error {
			return store.transaction(func(ctx context.Context, tx *txn) error {
				if err := addAccount(ctx, tx, connectKey, pk, meta, opts...); err != nil {
					return fmt.Errorf("failed to add account: %w", err)
				}
				return nil
			})
		})
	})
}

func TestDeleteAccount(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	pk := types.GeneratePrivateKey().PublicKey()
	err := store.DeleteAccount(proto.Account(pk))
	if !errors.Is(err, accounts.ErrNotFound) {
		t.Fatal("expected [accounts.ErrNotFound]")
	}

	store.addTestAccount(t, pk)

	found, err := store.HasAccount(pk)
	if err != nil {
		t.Fatal(err)
	} else if !found {
		t.Fatal("expected account to exist")
	}

	accs, err := store.Accounts(0, 1)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 1 || types.PublicKey(accs[0].AccountKey) != pk {
		t.Fatal("unexpected accounts", accs)
	}

	err = store.DeleteAccount(proto.Account(pk))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PruneAccounts(1); err != nil {
		t.Fatal(err)
	}

	accs, err = store.Accounts(0, 1)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 0 {
		t.Fatal("unexpected accounts", accs)
	}
}

func TestHasAccount(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	getLastUsed := func(pk types.PublicKey) time.Time {
		t.Helper()
		var lastUsed time.Time
		if err := store.pool.QueryRow(t.Context(), `SELECT last_used FROM accounts WHERE public_key = $1`, sqlPublicKey(pk)).Scan(&lastUsed); err != nil {
			t.Fatalf("failed to read last_used: %v", err)
		}
		return lastUsed
	}

	pk := types.GeneratePrivateKey().PublicKey()
	found, err := store.HasAccount(pk)
	if err != nil {
		t.Fatal(err)
	} else if found {
		t.Fatal("unexpected")
	}
	store.addTestAccount(t, pk)

	// pin last_used to a known past value so we can verify HasAccount bumps it
	// truncate to microseconds since timestamptz drops sub-µs precision and we
	// later compare for exact equality.
	pastTime := time.Now().Add(-time.Hour).Truncate(time.Microsecond).UTC()
	if _, err := store.pool.Exec(t.Context(), `UPDATE accounts SET last_used = $1 WHERE public_key = $2`, pastTime, sqlPublicKey(pk)); err != nil {
		t.Fatal(err)
	}

	found, err = store.HasAccount(pk)
	if err != nil {
		t.Fatal(err)
	} else if !found {
		t.Fatal("expected account to exist")
	}

	// HasAccount should have bumped last_used to ~now
	if lu := getLastUsed(pk); !lu.After(pastTime) {
		t.Fatalf("expected last_used to be bumped past %s, got %s", pastTime, lu)
	}

	// soft delete the account
	if err := store.DeleteAccount(proto.Account(pk)); err != nil {
		t.Fatal(err)
	}

	// pin last_used again to verify HasAccount does NOT bump it for deleted accounts
	if _, err := store.pool.Exec(t.Context(), `UPDATE accounts SET last_used = $1 WHERE public_key = $2`, pastTime, sqlPublicKey(pk)); err != nil {
		t.Fatal(err)
	}

	// HasAccount should return false for soft deleted accounts
	found, err = store.HasAccount(pk)
	if err != nil {
		t.Fatal(err)
	} else if found {
		t.Fatal("expected soft deleted account to not be found")
	}

	// last_used should remain untouched for soft-deleted accounts
	if lu := getLastUsed(pk); !lu.Equal(pastTime) {
		t.Fatalf("expected last_used to remain %s for soft-deleted account, got %s", pastTime, lu)
	}
}

func TestHostAccountsForFunding(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// define helper to count join table entries
	numEAs := func() (cnt int64) {
		t.Helper()
		if err := store.transaction(func(ctx context.Context, tx *txn) error {
			err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM account_hosts`).Scan(&cnt)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return
	}

	// add two host
	hk1 := store.addTestHost(t)
	hk2 := store.addTestHost(t)

	// assert there are no accounts to fund
	threshold := time.Now().Add(-time.Hour)
	accs, err := store.HostAccountsForFunding(hk1, "default", threshold, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 0 {
		t.Fatal("expected no accounts")
	}

	// add an account
	ak1 := types.PublicKey{1, 1}
	store.addTestAccount(t, ak1)

	// assert there's now one account to fund
	accs, err = store.HostAccountsForFunding(hk1, "default", threshold, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 1 {
		t.Fatal("expected one account")
	} else if accs[0].AccountKey != proto.Account(ak1) {
		t.Fatal("unexpected account key")
	} else if accs[0].HostKey != hk1 {
		t.Fatal("unexpected host key")
	} else if accs[0].ConsecutiveFailedFunds != 0 {
		t.Fatal("unexpected consecutive failed funds")
	} else if accs[0].NextFund.IsZero() {
		t.Fatal("unexpected next fund")
	} else if accs[0].FullStorage {
		t.Fatal("expected FullStorage to be false")
	}

	// assert there's no EAs
	if n := numEAs(); n != 0 {
		t.Fatal("expected no account-host entries", n)
	}

	// update next fund
	accs[0].NextFund = time.Now().Add(time.Hour)
	if err := store.UpdateHostAccounts(accs); err != nil {
		t.Fatal(err)
	}

	// assert the update inserted the account
	if n := numEAs(); n != 1 {
		t.Fatal("expected one account-host entry", n)
	}

	// assert there are no accounts to fund
	accs, err = store.HostAccountsForFunding(hk1, "default", threshold, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 0 {
		t.Fatal("expected no accounts")
	}

	// add another account
	ak2 := types.PublicKey{2, 2}
	store.addTestAccount(t, ak2)

	// assert h1 has one account to fund
	accs, err = store.HostAccountsForFunding(hk1, "default", threshold, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 1 {
		t.Fatal("expected one account")
	} else if accs[0].AccountKey != proto.Account(ak2) {
		t.Fatal("unexpected account key")
	} else if err := store.UpdateHostAccounts(accs); err != nil {
		t.Fatal(err)
	}

	// assert h2 has two accounts to fund
	accs, err = store.HostAccountsForFunding(hk2, "default", threshold, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 2 {
		t.Fatal("expected two accounts")
	} else if err := store.UpdateHostAccounts(accs); err != nil {
		t.Fatal(err)
	}

	// assert limit is applied
	accs, err = store.HostAccountsForFunding(hk2, "default", threshold, 1)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 1 {
		t.Fatal("expected one accounts")
	}

	// assert the updates inserted all accounts
	if n := numEAs(); n != 4 {
		t.Fatal("expected 4 account-host entries, got", n)
	}

	// schedule h1 accounts for funding
	if _, err := store.pool.Exec(t.Context(), `UPDATE account_hosts SET next_fund = NOW() WHERE host_id = (SELECT id FROM hosts WHERE public_key = $1)`, sqlPublicKey(hk1)); err != nil {
		t.Fatal(err)
	}

	// if we raise threshold neither account should be returned
	accs, err = store.HostAccountsForFunding(hk1, "default", threshold.Add(2*time.Hour), 10)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 0 {
		t.Fatal("expected zero accounts")
	}

	// assert both accounts are returned
	accs, err = store.HostAccountsForFunding(hk1, "default", threshold, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 2 {
		t.Fatal("expected two accounts")
	}

	// set the next funding time for all accounts of hk1 into the future and
	// schedule a refill for ak1
	for i := range accs {
		accs[i].NextFund = time.Now().Add(time.Hour)
	}
	if err := store.UpdateHostAccounts(accs); err != nil {
		t.Fatal(err)
	} else if err := store.ScheduleAccountForFunding(hk1, proto.Account(ak1)); err != nil {
		t.Fatal(err)
	}

	// only ak1 should be returned
	accs, err = store.HostAccountsForFunding(hk1, "default", threshold, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(accs) != 1 {
		t.Fatal("expected one account")
	} else if accs[0].AccountKey != proto.Account(ak1) {
		t.Fatal("unexpected account")
	} else if accs[0].FullStorage {
		t.Fatal("expected FullStorage to be false")
	}

	// add an account with pinned data at limit
	ak3 := types.PublicKey{3, 3}
	store.addTestAccount(t, ak3, accounts.WithMaxPinnedData(100))
	if _, err := store.pool.Exec(t.Context(), `UPDATE accounts SET pinned_data = max_pinned_data WHERE public_key = $1`, sqlPublicKey(ak3)); err != nil {
		t.Fatal(err)
	}

	// schedule all hk1 accounts for funding so existing accounts are eligible
	if _, err := store.pool.Exec(t.Context(), `UPDATE account_hosts SET next_fund = NOW() WHERE host_id = (SELECT id FROM hosts WHERE public_key = $1)`, sqlPublicKey(hk1)); err != nil {
		t.Fatal(err)
	}

	// assert ak3 is marked as having full storage
	accs, err = store.HostAccountsForFunding(hk1, "default", threshold, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, acc := range accs {
		if acc.AccountKey == proto.Account(ak3) {
			if !acc.FullStorage {
				t.Fatal("expected FullStorage to be true")
			}
		}
	}
}

func TestUpdateHostAccounts(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// add a host and an account
	hk := store.addTestHost(t)
	ak := types.GeneratePrivateKey().PublicKey()
	store.addTestAccount(t, ak)

	// fetch accounts for funding
	threshold := time.Now().Add(-time.Hour)
	accounts, err := store.HostAccountsForFunding(hk, "default", threshold, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(accounts) != 1 {
		t.Fatal("expected one account")
	}
	accounts[0].ConsecutiveFailedFunds = frand.Intn(1e3)
	accounts[0].NextFund = time.Now().Add(time.Duration(frand.Uint64n(1e6))).Round(time.Microsecond)

	// update the account
	err = store.UpdateHostAccounts(accounts)
	if err != nil {
		t.Fatal(err)
	}

	// assert the account was upserted
	var updatedFailures int
	var updatedNextFund time.Time
	if err := store.transaction(func(ctx context.Context, tx *txn) error {
		err := tx.QueryRow(ctx, `SELECT consecutive_failed_funds, next_fund FROM account_hosts`).Scan(&updatedFailures, &updatedNextFund)
		return err
	}); err != nil {
		t.Fatal(err)
	} else if updatedFailures != accounts[0].ConsecutiveFailedFunds {
		t.Fatal("unexpected consecutive failed funds")
	} else if updatedNextFund != accounts[0].NextFund {
		t.Fatal("unexpected next fund", updatedNextFund, accounts[0].NextFund)
	}
}

// BenchmarkHostAccountsForFunding is a benchmark to ensure the performance of
// HostAccountsForFunding, we prepare the database with a (fixed) number of
// hosts and accounts once. Every iteration fetches two batches of accounts for
// funding, the first one only includes accounts for which there's no account
// host entry yet, the second one selects from the account_hosts table.
func BenchmarkHostAccountsForFunding(b *testing.B) {
	// define parameters
	const (
		batchSize = 1000 // equals max batch size in replenish RPC
		numHosts  = 1000
	)

	// initialize database
	store := initPostgres(b, zap.NewNop())

	// prune is a helper function to delete all rows from a table
	prune := func(table ...string) {
		b.Helper()

		for _, t := range table {
			if _, err := store.pool.Exec(b.Context(), fmt.Sprintf(`DELETE FROM %s;`, t)); err != nil {
				b.Fatal(err)
			}
		}
	}

	// insert hosts
	hosts := make([]types.PublicKey, 0, numHosts)
	hostIDs := make(map[types.PublicKey]int64, numHosts)
	if err := store.transaction(func(ctx context.Context, tx *txn) error {
		hosts = hosts[:0] // reuse same slice if transaction retries
		for range numHosts {
			var hostID int64
			hk := types.GeneratePrivateKey().PublicKey()
			err := tx.QueryRow(ctx, `INSERT INTO hosts (public_key, last_announcement) VALUES ($1, NOW()) RETURNING id;`, sqlPublicKey(hk)).Scan(&hostID)
			if err != nil {
				return err
			}
			hosts = append(hosts, hk)
			hostIDs[hk] = hostID
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}

	// create a connect key for benchmark accounts
	connectKey, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
		Key:         "benchmark-connect-key",
		Description: "benchmark connect key",
		Quota:       "default",
	})
	if err != nil {
		b.Fatal(err)
	}

	// run benchmark for different number of accounts
	threshold := time.Now().Add(-time.Hour)
	for _, numAccounts := range []int{10_000, 100_000, 1_000_000} {
		// prepare accounts
		prune("account_slabs", "accounts")
		if err := store.transaction(func(ctx context.Context, tx *txn) error {
			var connectKeyID int64
			if err := tx.QueryRow(ctx, `SELECT id FROM app_connect_keys WHERE app_key = $1`, connectKey.Key).Scan(&connectKeyID); err != nil {
				return err
			}
			batch := &pgx.Batch{}
			for range numAccounts {
				pk := types.GeneratePrivateKey().PublicKey()
				batch.Queue(`INSERT INTO accounts (public_key, connect_key_id, max_pinned_data) VALUES ($1, $2, 1000000);`, sqlPublicKey(pk), connectKeyID)
			}
			return tx.SendBatch(ctx, batch).Close()
		}); err != nil {
			b.Fatal(err)
		}

		// prepare account hosts, ensure we have one batch per host
		prune("account_hosts")
		for _, hk := range hosts {
			var accs []accounts.HostAccount
			if err := store.transaction(func(ctx context.Context, tx *txn) (err error) {
				accs, err = newHostAccountsForFunding(ctx, tx, hk, hostIDs[hk], "default", threshold, batchSize)
				return
			}); err != nil {
				b.Fatal(err)
			} else if err := store.UpdateHostAccounts(accs); err != nil {
				b.Fatal(err)
			}
		}

		b.Run(fmt.Sprintf("%d_accounts", numAccounts), func(b *testing.B) {
			// sanity check b.N is never greater than the amount of hosts,
			// because in that case the benchmark results would be skewed
			if b.N > numHosts {
				b.Fatalf("too many iterations, %d > %d", b.N, numHosts)
			}
			for b.Loop() {
				hk := hosts[frand.Intn(numHosts)]
				hostID := hostIDs[hk]

				if err := store.transaction(func(ctx context.Context, tx *txn) error {
					// fetch accounts without account_host entry
					if accounts, err := newHostAccountsForFunding(ctx, tx, hk, hostID, "default", threshold, batchSize); err != nil {
						return err
					} else if len(accounts) != batchSize {
						return fmt.Errorf("expected %d new accounts, got %d", batchSize, len(accounts))
					}

					// fetch accounts with account_host entry
					if accounts, err := existingHostAccountsForFunding(ctx, tx, hk, hostID, "default", threshold, batchSize); err != nil {
						return err
					} else if len(accounts) != batchSize {
						return fmt.Errorf("expected %d new accounts, got %d", batchSize, len(accounts))
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkUpdateHostAccounts is a benchmark to ensure the performance of
// UpdateAccounts, every iteration performs the worst case update where every
// account gets inserted.
func BenchmarkUpdateHostAccounts(b *testing.B) {
	// define parameters
	const (
		batchSize   = 1000 // equals max batch size in replenish RPC
		numAccounts = 1000
		numHosts    = 1000
	)

	// prepare database
	store := initPostgres(b, zap.NewNop())

	// create a connect key for benchmark accounts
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

	for range numAccounts {
		_, err := store.pool.Exec(b.Context(), `INSERT INTO accounts (public_key, connect_key_id, max_pinned_data) VALUES ($1, $2, 1000000);`, sqlPublicKey(types.GeneratePrivateKey().PublicKey()), connectKeyID)
		if err != nil {
			b.Fatal(err)
		}
	}
	var hosts []types.PublicKey
	for range numHosts {
		hosts = append(hosts, types.GeneratePrivateKey().PublicKey())
		_, err := store.pool.Exec(b.Context(), `INSERT INTO hosts (public_key, last_announcement) VALUES ($1, NOW());`, sqlPublicKey(hosts[len(hosts)-1]))
		if err != nil {
			b.Fatal(err)
		}
	}

	threshold := time.Now().Add(-time.Hour)
	b.ResetTimer()
	for i := range b.N {
		b.StopTimer()
		accounts, err := store.HostAccountsForFunding(hosts[i%numHosts], "default", threshold, batchSize)
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()

		err = store.UpdateHostAccounts(accounts)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestPruneAccount(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// setup
	acc1 := proto.Account(types.GeneratePrivateKey().PublicKey())
	acc2 := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc1))
	store.addTestAccount(t, types.PublicKey(acc2))

	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	// add objects for both accounts
	randomSlabs := func(n int) []slabs.SlabPinParams {
		s := make([]slabs.SlabPinParams, n)
		for i := range s {
			s[i] = slabs.SlabPinParams{
				EncryptionKey: frand.Entropy256(),
				MinShards:     1,
				Sectors: []slabs.PinnedSector{
					{
						Root:    frand.Entropy256(),
						HostKey: hk,
					},
				},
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

	// pin two objects to each account
	obj1Slabs := randomSlabs(3)
	pinSlabs(acc1, obj1Slabs)
	pinSlabs(acc2, obj1Slabs)
	obj1Acc1 := store.pinRandomObject(t, acc1, pinSlabs(acc1, obj1Slabs))

	obj1Acc2 := obj1Acc1
	obj1Acc2.EncryptedDataKey = frand.Bytes(72)
	obj1Acc2.DataSignature = (types.Signature)(frand.Bytes(64))
	obj1Acc2.EncryptedMetadataKey = frand.Bytes(72)
	obj1Acc2.MetadataSignature = (types.Signature)(frand.Bytes(64))
	if err := store.PinObject(acc2, obj1Acc2.PinRequest()); err != nil {
		t.Fatal(err)
	}

	obj2Slabs := randomSlabs(3)
	pinSlabs(acc1, obj2Slabs)
	pinSlabs(acc2, obj2Slabs)
	obj2Acc1 := store.pinRandomObject(t, acc1, pinSlabs(acc1, obj2Slabs))

	obj2Acc2 := obj2Acc1
	obj2Acc2.EncryptedDataKey = frand.Bytes(72)
	obj2Acc2.DataSignature = (types.Signature)(frand.Bytes(64))
	obj2Acc2.EncryptedMetadataKey = frand.Bytes(72)
	obj2Acc2.MetadataSignature = (types.Signature)(frand.Bytes(64))
	if err := store.PinObject(acc2, obj2Acc2.PinRequest()); err != nil {
		t.Fatal(err)
	}
	tombstone := store.pinRandomObject(t, acc1, pinSlabs(acc1, obj1Slabs[:1]))
	if err := store.DeleteObject(acc1, tombstone.ID()); err != nil {
		t.Fatal(err)
	}

	assertObjects := func(acc proto.Account, expected int) {
		t.Helper()

		var got int
		err := store.pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM objects WHERE account_id = (SELECT id FROM accounts WHERE public_key = $1)`, sqlPublicKey(acc)).Scan(&got)
		if err != nil {
			t.Fatal(err)
		}
		if expected != got {
			t.Fatalf("expected %d objects, got %d", expected, got)
		}
	}

	countRows := func(table string) int {
		t.Helper()
		var got int
		if err := store.pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM `+table).Scan(&got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	assertCount := func(table string, expected int) {
		t.Helper()
		if got := countRows(table); got != expected {
			t.Fatalf("expected %d rows in %s, got %d", expected, table, got)
		}
	}
	assertObjects(acc1, 2)
	assertObjects(acc2, 2)

	// the accounts share 6 distinct slabs (and sectors)
	assertCount("slabs", 6)
	assertCount("sectors", 6)

	if err := store.DeleteAccount(acc1); err != nil {
		t.Fatal(err)
	}

	assertObjects(acc1, 2)
	assertObjects(acc2, 2)

	// should delete 1 object on acc1
	if err := store.PruneAccounts(1); err != nil {
		t.Fatal(err)
	}

	assertObjects(acc1, 1)
	assertObjects(acc2, 2)

	// should delete last object on acc1
	if err := store.PruneAccounts(1); err != nil {
		t.Fatal(err)
	}
	assertObjects(acc1, 0)

	for want := 2; want >= 0; want-- {
		if err := store.PruneAccounts(1); err != nil {
			t.Fatal(err)
		}
		var events1, events2 int
		if err := store.pool.QueryRow(t.Context(), `SELECT COUNT(*) FILTER (WHERE a.public_key = $1), COUNT(*) FILTER (WHERE a.public_key = $2)
FROM object_events e JOIN accounts a ON a.id = e.account_id`, sqlPublicKey(acc1), sqlPublicKey(acc2)).Scan(&events1, &events2); err != nil {
			t.Fatal(err)
		} else if events1 != want || events2 != 2 {
			t.Fatalf("pruning events: got %d and %d events, want %d and 2", events1, events2, want)
		}
		assertCount("accounts", 2)
		assertCount("slab_deletion_queue", 0)
	}

	// acc1 has no objects left; this pass queues its slabs and, because fewer
	// than the batch limit remained, hard deletes the account in the same pass
	if err := store.PruneAccounts(10); err != nil {
		t.Fatal(err)
	}

	// acc1 should be deleted now so calling again will result in error
	if err := store.PruneAccounts(1); !errors.Is(err, accounts.ErrNotFound) {
		t.Fatalf("expected %v, got %v", accounts.ErrNotFound, err)
	}
	assertObjects(acc2, 2)

	// pruning the queued slabs must not remove anything still pinned by acc2
	store.pruneAllDeletedSlabs(t)
	assertObjects(acc2, 2)
	assertCount("slabs", 6)
	assertCount("sectors", 6)

	if err := store.DeleteAccount(acc2); err != nil {
		t.Fatal(err)
	}

	// prune acc2's objects, queue its slabs and delete the account
	for {
		if err := store.PruneAccounts(10); errors.Is(err, accounts.ErrNotFound) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
	}

	// acc2 should be deleted now so calling again will result in error
	if err := store.PruneAccounts(1); !errors.Is(err, accounts.ErrNotFound) {
		t.Fatalf("expected %v, got %v", accounts.ErrNotFound, err)
	}

	// pruning now removes the orphaned slabs and sectors
	store.pruneAllDeletedSlabs(t)
	assertCount("slabs", 0)
	assertCount("sectors", 0)
	assertCount("object_events", 0)
}

func TestAccountFundingInfo(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t).Named("postgres"))

	// create a connect key for test accounts
	connectKey, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
		Key:         "test-connect-key",
		Description: "test connect key",
		Quota:       "default",
	})
	if err != nil {
		t.Fatal(err)
	}

	var connectKeyID int64
	if err := store.pool.QueryRow(t.Context(), `SELECT id FROM app_connect_keys WHERE app_key = $1`, connectKey.Key).Scan(&connectKeyID); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	insert := func(d time.Duration) {
		lastUsed := now.Add(-d)
		if _, err := store.pool.Exec(
			t.Context(),
			`INSERT INTO accounts (public_key, connect_key_id, last_used, max_pinned_data) VALUES ($1, $2, $3, 1000000);`,
			sqlPublicKey(types.GeneratePrivateKey().PublicKey()),
			connectKeyID,
			lastUsed,
		); err != nil {
			t.Fatal(err)
		}
	}

	totalActive := func(infos []accounts.QuotaFundInfo) uint64 {
		var total uint64
		for _, info := range infos {
			total += info.Active
		}
		return total
	}

	// only 3 accounts
	const day = 24 * time.Hour
	insert(1 * day)
	insert(7 * day)

	assertActive := func(n uint64, threshold time.Time) {
		t.Helper()
		active, err := store.AccountFundingInfo(threshold)
		if err != nil {
			t.Fatal(err)
		}
		if totalActive(active) != n {
			t.Fatalf("expected %d active accounts, got %d", n, totalActive(active))
		}
	}

	// 0 days
	threshold := now
	assertActive(0, threshold.Add(-time.Second))
	assertActive(0, threshold.Add(time.Second))

	// 1 day
	threshold = now.Add(-1 * day)
	assertActive(0, threshold.Add(time.Second))
	assertActive(1, threshold.Add(-time.Second))

	// 7 days
	threshold = now.Add(-7 * day)
	assertActive(2, threshold.Add(-time.Second))
	assertActive(1, threshold.Add(time.Second))

	// create a second quota with a different fund target
	var premiumFundTarget = uint64(32 << 30) // 32 GiB
	if err := store.PutQuota("premium", accounts.PutQuotaRequest{
		Description:     "premium quota",
		MaxPinnedData:   1000,
		TotalUses:       10,
		FundTargetBytes: &premiumFundTarget,
	}); err != nil {
		t.Fatal(err)
	}

	// create a connect key for the premium quota
	premiumKey, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
		Key:         "premium-connect-key",
		Description: "premium connect key",
		Quota:       "premium",
	})
	if err != nil {
		t.Fatal(err)
	}

	var premiumKeyID int64
	if err := store.pool.QueryRow(t.Context(), `SELECT id FROM app_connect_keys WHERE app_key = $1`, premiumKey.Key).Scan(&premiumKeyID); err != nil {
		t.Fatal(err)
	}

	// insert accounts under the premium quota
	insertPremium := func(d time.Duration) {
		lastUsed := now.Add(-d)
		if _, err := store.pool.Exec(
			t.Context(),
			`INSERT INTO accounts (public_key, connect_key_id, last_used, max_pinned_data) VALUES ($1, $2, $3, 1000000);`,
			sqlPublicKey(types.GeneratePrivateKey().PublicKey()),
			premiumKeyID,
			lastUsed,
		); err != nil {
			t.Fatal(err)
		}
	}

	insertPremium(1 * day)
	insertPremium(3 * day)
	insertPremium(10 * day) // older than 7 days, won't be active at 7-day threshold

	// assert funding info includes both quotas
	threshold = now.Add(-7 * day)
	infos, err := store.AccountFundingInfo(threshold.Add(-time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) != 2 {
		t.Fatalf("expected 2 quota infos, got %d", len(infos))
	}

	// find each quota's info
	var defaultInfo, premiumInfo accounts.QuotaFundInfo
	for _, info := range infos {
		switch info.QuotaName {
		case "default":
			defaultInfo = info
		case "premium":
			premiumInfo = info
		default:
			t.Fatalf("unexpected quota name: %s", info.QuotaName)
		}
	}

	const defaultFundTarget = uint64(4e9) // 4 GB, matches init.sql default
	if defaultInfo.Active != 2 {
		t.Fatalf("expected 2 default active accounts, got %d", defaultInfo.Active)
	} else if defaultInfo.FundTargetBytes != defaultFundTarget {
		t.Fatalf("expected default fund target %d, got %d", defaultFundTarget, defaultInfo.FundTargetBytes)
	}

	if premiumInfo.Active != 2 {
		t.Fatalf("expected 2 premium active accounts, got %d", premiumInfo.Active)
	} else if premiumInfo.FundTargetBytes != premiumFundTarget {
		t.Fatalf("expected premium fund target %d, got %d", premiumFundTarget, premiumInfo.FundTargetBytes)
	}

	// at a tighter threshold, only 1 premium account should be active
	infos, err = store.AccountFundingInfo(now.Add(-2 * day))
	if err != nil {
		t.Fatal(err)
	}

	var found bool
	for _, info := range infos {
		if info.QuotaName == "premium" {
			found = true
			if info.Active != 1 {
				t.Fatalf("expected 1 premium active account, got %d", info.Active)
			}
		}
	}
	if !found {
		t.Fatal("expected premium quota in funding info")
	}
}

// BenchmarkAccountFundingInfo benchmarks the AccountFundingInfo function on the store.
func BenchmarkAccountFundingInfo(b *testing.B) {
	// define parameters
	const numAccounts = 100000

	// prepare database
	store := initPostgres(b, zap.NewNop())

	// create a connect key for benchmark accounts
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

	batch := &pgx.Batch{}
	for range numAccounts {
		lastUsed := time.Now().Add(-24 * 7 * time.Hour * time.Duration(frand.Intn(30)))
		batch.Queue(`INSERT INTO accounts (public_key, connect_key_id, last_used, max_pinned_data) VALUES ($1, $2, $3, 1000000);`, sqlPublicKey(types.GeneratePrivateKey().PublicKey()), connectKeyID, lastUsed)
	}
	if err := store.pool.SendBatch(b.Context(), batch).Close(); err != nil {
		b.Fatal(err)
	}

	threshold := time.Now().Add(-24 * 7 * time.Hour)
	for b.Loop() {
		if _, err := store.AccountFundingInfo(threshold); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPruneAccounts(b *testing.B) {
	const (
		numAccounts       = 1000
		objectsPerAccount = 500
		slabsPerObject    = 5
	)

	store := initPostgres(b, zap.NewNop())

	// create a connect key for benchmark accounts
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

	batch := &pgx.Batch{}
	accountID, objectID, slabID := 0, 0, 0
	pinnedDataPerAccount := int64(objectsPerAccount*slabsPerObject) * int64(proto.SectorSize)
	for range numAccounts {
		ak := types.GeneratePrivateKey().PublicKey()

		batch.Queue(`INSERT INTO accounts(public_key, connect_key_id, max_pinned_data, pinned_data) VALUES ($1, $2, 1000000, $3);`, sqlPublicKey(ak), connectKeyID, pinnedDataPerAccount)
		accountID++

		for range objectsPerAccount {
			var encryptionKey [32]byte
			frand.Read(encryptionKey[:])

			batch.Queue(`INSERT INTO objects(object_key, account_id, encrypted_data_key, encrypted_meta_key, data_signature, meta_signature, size) VALUES ($1, $2, $3, $4, $5, $6, 0)`, sqlHash256(frand.Entropy256()), accountID, frand.Bytes(72), frand.Bytes(72), frand.Bytes(64), frand.Bytes(64))
			objectID++
			for k := range slabsPerObject {
				slabDigest := sqlHash256(frand.Entropy256())

				batch.Queue(`INSERT INTO slabs(digest, encryption_key, min_shards) VALUES ($1, $2, 1);`, slabDigest, sqlHash256(encryptionKey))
				slabID++

				batch.Queue(`INSERT INTO account_slabs(account_id, slab_id) VALUES ($1, $2)`, accountID, slabID)
				batch.Queue(`INSERT INTO object_slabs(object_id, slab_digest, slab_index, slab_offset, slab_length) VALUES ($1, $2, $3, 0, 0)`, objectID, slabDigest, k)
			}
		}

		// delete 1/10 accounts
		if accountID%10 == 0 {
			batch.Queue("UPDATE accounts SET deleted_at = NOW() WHERE public_key = $1", sqlPublicKey(ak))
		}
	}
	batch.Queue(`UPDATE app_connect_keys ack SET pinned_data = (
		SELECT COALESCE(SUM(a.pinned_data), 0)
		FROM accounts a
		WHERE a.connect_key_id = ack.id
	) WHERE ack.id = $1`, connectKeyID)
	batch.Queue(`UPDATE stats SET stat_value = $1 WHERE stat_name = $2`, numAccounts*objectsPerAccount*slabsPerObject, statSlabs)
	batch.Queue(`UPDATE stats SET stat_value = $1 WHERE stat_name = $2`, numAccounts, statAccountsRegistered)
	if err := store.pool.SendBatch(b.Context(), batch).Close(); err != nil {
		b.Fatal(err)
	}

	if _, err := store.pool.Exec(b.Context(), `VACUUM FULL ANALYZE;`); err != nil {
		b.Fatal(err)
	}

	for _, limit := range []int{100, 250, 500} {
		b.Run(fmt.Sprint(limit), func(b *testing.B) {
			for b.Loop() {
				if err := store.PruneAccounts(limit); errors.Is(err, accounts.ErrNotFound) {
					b.Logf("pruning error: %v", err)
				} else if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkAccountReady(b *testing.B) {
	const (
		numAccounts     = 10_000
		hostsPerAccount = 100
	)

	store := initPostgres(b, zap.NewNop())

	// create a connect key
	connectKey, err := store.AddAppConnectKey(accounts.AppConnectKeyRequest{
		Key:         fmt.Sprintf("bench-connect-key-%x", frand.Bytes(8)),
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

	// insert accounts
	accountKeys := make([]types.PublicKey, numAccounts)
	batch := &pgx.Batch{}
	for i := range numAccounts {
		accountKeys[i] = types.GeneratePrivateKey().PublicKey()
		batch.Queue(`INSERT INTO accounts (public_key, connect_key_id, max_pinned_data) VALUES ($1, $2, 1000000);`, sqlPublicKey(accountKeys[i]), connectKeyID)
	}
	if err := store.pool.SendBatch(b.Context(), batch).Close(); err != nil {
		b.Fatal(err)
	}

	// get pool id
	var poolID int64
	if err := store.pool.QueryRow(b.Context(), `SELECT id FROM pools WHERE connect_key_id = $1`, connectKeyID).Scan(&poolID); err != nil {
		b.Fatal(err)
	}

	// insert hosts
	hostIDs := make([]int64, hostsPerAccount)
	batch = &pgx.Batch{}
	for range hostsPerAccount {
		hk := types.GeneratePrivateKey().PublicKey()
		batch.Queue(`INSERT INTO hosts (public_key, last_announcement) VALUES ($1, NOW()) RETURNING id;`, sqlPublicKey(hk))
	}
	br := store.pool.SendBatch(b.Context(), batch)
	for i := range hostsPerAccount {
		if err := br.QueryRow().Scan(&hostIDs[i]); err != nil {
			b.Fatal(err)
		}
	}
	if err := br.Close(); err != nil {
		b.Fatal(err)
	}

	// insert pool_hosts rows
	batch = &pgx.Batch{}
	for _, hostID := range hostIDs {
		batch.Queue(`INSERT INTO pool_hosts (pool_id, host_id, consecutive_failed_funds) VALUES ($1, $2, $3);`, poolID, hostID, 0)
	}
	if err := store.pool.SendBatch(b.Context(), batch).Close(); err != nil {
		b.Fatal(err)
	}

	// insert pool_attachments rows via cross join
	if _, err := store.pool.Exec(b.Context(), `
		INSERT INTO pool_attachments (pool_id, host_id, account_id)
		SELECT $1, ph.host_id, a.id
		FROM accounts a
		CROSS JOIN pool_hosts ph
		WHERE a.connect_key_id = $2 AND ph.pool_id = $1
	`, poolID, connectKeyID); err != nil {
		b.Fatal(err)
	}

	if _, err := store.pool.Exec(b.Context(), `VACUUM ANALYZE;`); err != nil {
		b.Fatal(err)
	}

	b.Run("Account", func(b *testing.B) {
		for b.Loop() {
			ak := accountKeys[frand.Intn(numAccounts)]
			if _, err := store.Account(ak); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Accounts", func(b *testing.B) {
		for b.Loop() {
			if _, err := store.Accounts(frand.Intn(numAccounts), 100); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestPruneAccountPreservationHold(t *testing.T) {
	store := initPostgres(t, zap.NewNop())
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)

	acc1 := proto.Account(types.GeneratePrivateKey().PublicKey())
	acc2 := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(acc1))
	store.addTestAccount(t, types.PublicKey(acc2))

	heldObj := store.pinTestObject(t, acc1, hk)
	unheldObj := store.pinTestObject(t, acc1, hk)
	spaceKey := store.addTestSpace(t, acc1).PublicKey()
	heldSpaceObj := store.pinTestObject(t, acc1, hk)
	unheldSpaceObj := store.pinTestObject(t, acc1, hk)
	for _, obj := range []slabs.SealedObject{heldSpaceObj, unheldSpaceObj} {
		if err := store.PinSpaceObject(acc1, spaceKey, obj.PinRequest()); err != nil {
			t.Fatal(err)
		} else if err := store.DeleteObject(acc1, obj.ID()); err != nil {
			t.Fatal(err)
		}
	}
	otherObj := store.pinTestObject(t, acc2, hk)

	// a blocked object without a hold is pruned as usual
	preserveUntil := time.Now().Add(time.Hour)
	if err := store.BlockObject(unheldObj.ID(), "dmca", nil); err != nil {
		t.Fatal(err)
	}
	for _, key := range []types.Hash256{heldObj.ID(), heldSpaceObj.ID()} {
		if err := store.BlockObject(key, "csam", &preserveUntil); err != nil {
			t.Fatal(err)
		}
	}

	// soft delete acc1 first so it is pruned first
	if err := store.DeleteAccount(acc1); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteAccount(acc2); err != nil {
		t.Fatal(err)
	}

	pruneAll := func() {
		t.Helper()
		for range 100 {
			if err := store.PruneAccounts(1); errors.Is(err, accounts.ErrNotFound) {
				return
			} else if err != nil {
				t.Fatal(err)
			}
		}
		t.Fatal("pruning did not finish")
	}
	assertCounts := func(counts map[string]int) {
		t.Helper()
		for table, want := range counts {
			var got int
			if err := store.pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM `+table).Scan(&got); err != nil {
				t.Fatal(err)
			} else if got != want {
				t.Fatalf("expected %d %s, got %d", want, table, got)
			}
		}
	}
	assertAccountExists := func(acc proto.Account, want bool) {
		t.Helper()
		var exists bool
		if err := store.pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM accounts WHERE public_key = $1)`, sqlPublicKey(acc)).Scan(&exists); err != nil {
			t.Fatal(err)
		} else if exists != want {
			t.Fatalf("expected account %v to exist: %t, got %t", acc, want, exists)
		}
	}
	assertQueued := func(obj slabs.SealedObject, want bool) {
		t.Helper()
		var queued bool
		if err := store.pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM slab_deletion_queue q JOIN slabs s ON s.id = q.slab_id WHERE s.digest = $1)`, sqlHash256(obj.Slabs[0].Digest())).Scan(&queued); err != nil {
			t.Fatal(err)
		} else if queued != want {
			t.Fatalf("expected object %v slab queued for deletion: %t, got %t", obj.ID(), want, queued)
		}
	}

	// held objects are kept without stalling pruning of acc2
	pruneAll()
	assertAccountExists(acc1, true)
	assertAccountExists(acc2, false)
	assertCounts(map[string]int{"objects": 1, "space_objects": 1, "spaces": 1, "space_slabs": 1, "account_slabs": 2})
	assertQueued(heldObj, false)
	assertQueued(heldSpaceObj, false)
	assertQueued(unheldObj, true)
	assertQueued(unheldSpaceObj, true)
	assertQueued(otherObj, true)
	store.pruneAllDeletedSlabs(t)
	assertCounts(map[string]int{"slabs": 2})

	// the account's connect key stays in use while the account is kept
	var connectKey string
	if err := store.pool.QueryRow(t.Context(), `SELECT ack.app_key FROM app_connect_keys ack JOIN accounts a ON a.connect_key_id = ack.id WHERE a.public_key = $1`, sqlPublicKey(acc1)).Scan(&connectKey); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteAppConnectKey(connectKey); !errors.Is(err, accounts.ErrKeyInUse) {
		t.Fatalf("expected %v, got %v", accounts.ErrKeyInUse, err)
	}

	// unblocking the space object lets pruning remove it and its space
	if err := store.UnblockObject(heldSpaceObj.ID()); err != nil {
		t.Fatal(err)
	}
	pruneAll()
	assertAccountExists(acc1, true)
	assertCounts(map[string]int{"objects": 1, "space_objects": 0, "spaces": 0, "account_slabs": 1})
	assertQueued(heldSpaceObj, true)
	assertQueued(heldObj, false)

	// once the hold expires the account is hard deleted
	store.expirePreservationHold(t, heldObj.ID())
	pruneAll()
	assertAccountExists(acc1, false)
	assertQueued(heldObj, true)
	assertCounts(map[string]int{"objects": 0, "account_slabs": 0})
	store.pruneAllDeletedSlabs(t)
	assertCounts(map[string]int{"slabs": 0})
}

func TestPruneAccountSpaceObjects(t *testing.T) {
	store := initPostgres(t, zap.NewNop())
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)
	owner := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(owner))
	key := store.addTestSpace(t, owner).PublicKey()
	for i := range 4 {
		obj := store.pinTestObject(t, owner, hk)
		if err := store.PinSpaceObject(owner, key, obj.PinRequest()); err != nil {
			t.Fatal(err)
		} else if err := store.DeleteObject(owner, obj.ID()); err != nil {
			t.Fatal(err)
		}
		if i == 3 {
			if err := store.DeleteSpaceObject(owner, key, obj.ID()); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := store.DeleteAccount(owner); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int{0, 2} {
		if err := store.PruneAccounts(limit); err != nil {
			t.Fatal(err)
		}
		var objects, spaces, events int
		if err := store.pool.QueryRow(t.Context(), `SELECT (SELECT COUNT(*) FROM space_objects), (SELECT COUNT(*) FROM spaces), (SELECT COUNT(*) FROM space_object_events)`).Scan(&objects, &spaces, &events); err != nil {
			t.Fatal(err)
		} else if objects != 3-limit || spaces != 1 || events != 4 {
			t.Fatalf("pruning limit %d: got %d objects, %d spaces, and %d events", limit, objects, spaces, events)
		}
	}
	if err := store.PruneAccounts(5); err != nil {
		t.Fatal(err)
	}
	for want := 3; want >= 0; want-- {
		if err := store.PruneAccounts(1); err != nil {
			t.Fatal(err)
		}
		var events, spaces int
		if err := store.pool.QueryRow(t.Context(), `SELECT (SELECT COUNT(*) FROM space_object_events), (SELECT COUNT(*) FROM spaces)`).Scan(&events, &spaces); err != nil {
			t.Fatal(err)
		} else if events != want || spaces != 1 {
			t.Fatalf("pruning events: got %d events and %d spaces, want %d events and 1 space", events, spaces, want)
		}
	}
	if err := store.PruneAccounts(10); err != nil {
		t.Fatal(err)
	}
	for table, want := range map[string]int{"accounts": 0, "spaces": 0, "space_objects": 0, "space_object_events": 0, "object_events": 0, "account_slabs": 0, "slab_deletion_queue": 4} {
		var got int
		if err := store.pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM `+table).Scan(&got); err != nil {
			t.Fatal(err)
		} else if got != want {
			t.Fatalf("expected %d %s, got %d", want, table, got)
		}
	}
}

func TestPruneAccountSpaceUploaders(t *testing.T) {
	store := initPostgres(t, zap.NewNop())
	owner := proto.Account(types.GeneratePrivateKey().PublicKey())
	member := proto.Account(types.GeneratePrivateKey().PublicKey())
	store.addTestAccount(t, types.PublicKey(owner))
	store.addTestAccount(t, types.PublicKey(member))
	key := store.addTestSpace(t, owner).PublicKey()
	if err := store.InviteSpaceMember(testSpaceInvitation(owner, member, key, spaces.Write)); err != nil {
		t.Fatal(err)
	} else if err := store.AcceptSpaceInvitation(member, key, frand.Bytes(72)); err != nil {
		t.Fatal(err)
	}
	hk := store.addTestHost(t)
	store.addTestContract(t, hk)
	var slabIDs []slabs.SlabID
	for range 3 {
		slab := slabs.SlabPinParams{EncryptionKey: frand.Entropy256(), MinShards: 1, Sectors: []slabs.PinnedSector{{Root: frand.Entropy256(), HostKey: hk}}}
		if _, err := store.PinSpaceSlabs(member, key, time.Time{}, slab); err != nil {
			t.Fatal(err)
		}
		slabIDs = append(slabIDs, slab.Digest())
	}
	if err := store.DeleteAccount(member); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ limit, uploaders int }{{0, 3}, {2, 2}, {1, 1}, {1, 0}} {
		if err := store.PruneAccounts(tt.limit); err != nil {
			t.Fatal(err)
		}
		var uploaders, pins, accounts int
		if err := store.pool.QueryRow(t.Context(), `SELECT
 (SELECT COUNT(*) FROM space_slabs WHERE uploader_account_id IS NOT NULL),
 (SELECT COUNT(*) FROM space_slabs),
 (SELECT COUNT(*) FROM accounts WHERE public_key = $1)`, sqlPublicKey(member)).Scan(&uploaders, &pins, &accounts); err != nil {
			t.Fatal(err)
		} else if uploaders != tt.uploaders || pins != 3 || accounts != 1 {
			t.Fatalf("pruning limit %d: got %d uploader references, %d pins, and %d accounts; want %d, 3, and 1", tt.limit, uploaders, pins, accounts, tt.uploaders)
		}
		store.assertPinnedSlabs(t, owner, slabIDs...)
	}
	if err := store.PruneAccounts(1); err != nil {
		t.Fatal(err)
	} else if err := store.PruneAccounts(1); !errors.Is(err, accounts.ErrNotFound) {
		t.Fatalf("expected account to be pruned, got %v", err)
	}
	store.assertPinnedSlabs(t, owner, slabIDs...)
}
