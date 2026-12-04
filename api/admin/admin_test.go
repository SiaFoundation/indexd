package admin_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/chain"
	"go.sia.tech/coreutils/testutil"
	"go.sia.tech/coreutils/wallet"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/alerts"
	"go.sia.tech/indexd/api"
	"go.sia.tech/indexd/api/admin"
	"go.sia.tech/indexd/contracts"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/pins"
	"go.sia.tech/indexd/slabs"
	"go.sia.tech/indexd/spaces"
	"go.sia.tech/indexd/testutils"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"lukechampine.com/frand"
)

func TestConsensusState(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	state, err := adminClient.ConsensusState(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if state.Network == nil {
		t.Fatal("expected network to be set")
	}
}

func TestAppConnectKeys(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	keys, err := adminClient.AppConnectKeys(context.Background(), 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(keys) != 0 {
		t.Fatal("unexpected keys", keys)
	}

	var generated []accounts.ConnectKey
	for i := range 100 {
		description := fmt.Sprintf("key %d", i)
		created, err := adminClient.AddAppConnectKey(context.Background(), accounts.AppConnectKeyRequest{
			Description: description,
			Quota:       "default",
		})
		switch {
		case err != nil:
			t.Fatal(err)
		case len(created.Key) != 64:
			t.Fatalf("expected key to be %d, got %d", 64, len(created.Key))
		case created.RemainingUses != 5:
			t.Fatalf("expected remaining uses to be 5, got %d", created.RemainingUses)
		case created.Quota != "default":
			t.Fatalf("expected quota to be 'default', got %q", created.Quota)
		case !created.LastUsed.IsZero():
			t.Fatal("expected last used to be zero")
		case created.DateCreated.IsZero():
			t.Fatal("expected date created to be set")
		case created.LastUpdated.IsZero():
			t.Fatal("expected last updated to be set")
		}
		generated = append(generated, created)
	}
	slices.Reverse(generated)

	// verify keys were added
	keys, err = adminClient.AppConnectKeys(context.Background(), 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(keys) != 10 {
		t.Fatal("unexpected keys", keys)
	}
	for i := range keys {
		generated[i].DateCreated = keys[i].DateCreated
		if !reflect.DeepEqual(keys[i], generated[i]) {
			t.Fatal("unexpected key", keys[i], generated[i])
		}
	}

	keys, err = adminClient.AppConnectKeys(context.Background(), 10, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(keys) != 10 {
		t.Fatal("unexpected keys", keys)
	}
	filtered := generated[10:20]
	for i := range keys {
		filtered[i].DateCreated = keys[i].DateCreated
		if !reflect.DeepEqual(keys[i], filtered[i]) {
			t.Fatal("unexpected key", keys[i], filtered[i])
		}
	}

	key := generated[0]
	key.Description = "foobar"

	err = adminClient.UpdateAppConnectKey(context.Background(), accounts.AppConnectKeyRequest{
		Key:         key.Key,
		Description: key.Description,
		Quota:       key.Quota,
	})
	if err != nil {
		t.Fatal(err)
	}

	keys, err = adminClient.AppConnectKeys(context.Background(), 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	// update expected key's LastUpdated since it changed
	key.LastUpdated = keys[0].LastUpdated
	if !reflect.DeepEqual(keys[0], key) {
		t.Fatal("unexpected key", keys[0], key)
	}

	err = adminClient.DeleteAppConnectKey(context.Background(), key.Key)
	if err != nil {
		t.Fatal(err)
	}

	keys, err = adminClient.AppConnectKeys(context.Background(), 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(keys[0], generated[1]) {
		t.Fatal("unexpected key", keys[0], generated[1])
	}

	key, err = adminClient.AppConnectKey(context.Background(), keys[0].Key)
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(keys[0], key) {
		t.Fatal("unexpected key", keys[0], key)
	}

	// no key exceeds its quota
	keys, err = adminClient.AppConnectKeys(context.Background(), 0, 10, api.WithExceedsQuota())
	if err != nil {
		t.Fatal(err)
	} else if len(keys) != 0 {
		t.Fatalf("expected no keys exceeding their quota, got %d", len(keys))
	}
}

func TestPreAuthorizedKeys(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin
	ctx := t.Context()

	connectKey, err := adminClient.AddAppConnectKey(ctx, accounts.AppConnectKeyRequest{Quota: "default"})
	if err != nil {
		t.Fatal(err)
	}
	appID := types.Hash256(frand.Entropy256())
	preAuthorizedPrivateKey := types.GeneratePrivateKey()
	createRequest := accounts.PreAuthorizedKeyRequest{
		ConnectKey:   connectKey.Key,
		Expiration:   time.Now().Add(time.Hour),
		TotalUses:    3,
		AllowedAppID: &appID,
	}
	createRequest.Sign(preAuthorizedPrivateKey)
	created, err := adminClient.AddPreAuthorizedKey(ctx, createRequest)
	if err != nil {
		t.Fatal(err)
	} else if created.PublicKey != preAuthorizedPrivateKey.PublicKey() || created.ConnectKey != connectKey.Key {
		t.Fatalf("unexpected pre-authorized key: %+v", created)
	} else if created.TotalUses != 3 || created.RemainingUses != 3 {
		t.Fatalf("unexpected use limits: %+v", created)
	} else if created.AllowedAppID == nil || *created.AllowedAppID != appID {
		t.Fatalf("unexpected app restriction: %+v", created)
	}

	keys, err := adminClient.PreAuthorizedKeys(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(keys) != 1 {
		t.Fatalf("unexpected key list: %+v", keys)
	}
	if !reflect.DeepEqual(keys[0], created) {
		t.Fatalf("expected %+v, got %+v", created, keys[0])
	}
	got, err := adminClient.PreAuthorizedKey(ctx, created.PublicKey)
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(got, created) {
		t.Fatalf("expected %+v, got %+v", created, got)
	}

	expiredRequest := accounts.PreAuthorizedKeyRequest{
		ConnectKey: connectKey.Key,
		Expiration: time.Now().Add(-time.Minute),
		TotalUses:  1,
	}
	expiredRequest.Sign(types.GeneratePrivateKey())
	_, err = adminClient.AddPreAuthorizedKey(ctx, expiredRequest)
	if err == nil {
		t.Fatal("expected expired creation request to fail")
	}

	tamperedRequest := createRequest
	tamperedRequest.TotalUses++
	if _, err := adminClient.AddPreAuthorizedKey(ctx, tamperedRequest); err == nil {
		t.Fatal("expected creation request with an invalid signature to fail")
	} else if err := adminClient.DeletePreAuthorizedKey(ctx, created.PublicKey); err != nil {
		t.Fatal(err)
	} else if _, err := adminClient.PreAuthorizedKey(ctx, created.PublicKey); err == nil {
		t.Fatal("expected deleted key to be missing")
	}
}

func TestQuotasAPI(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	// list quotas - should have the default quota
	quotas, err := adminClient.Quotas(context.Background(), 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(quotas) != 1 {
		t.Fatal("expected 1 default quota, got", len(quotas))
	} else if quotas[0].Key != "default" {
		t.Fatal("expected default quota")
	}

	// create a new quota
	err = adminClient.PutQuota(context.Background(), "test-quota", accounts.PutQuotaRequest{
		Description:     "Test quota",
		MaxPinnedData:   1000,
		TotalUses:       10,
		FundTargetBytes: &testutils.TestQuotaFundTargetBytes,
	})
	if err != nil {
		t.Fatal(err)
	}

	// creating a quota without target should not work
	err = adminClient.PutQuota(context.Background(), "test-quota", accounts.PutQuotaRequest{
		Description:     "Missing target",
		MaxPinnedData:   1000,
		TotalUses:       10,
		FundTargetBytes: nil,
	})
	if err == nil || !strings.Contains(err.Error(), "fundTargetBytes is required") {
		t.Fatal("expected error about missing fund target bytes, got", err)
	}

	// get the quota
	quota, err := adminClient.Quota(context.Background(), "test-quota")
	if err != nil {
		t.Fatal(err)
	} else if quota.Key != "test-quota" {
		t.Fatalf("expected key to be 'test-quota', got %q", quota.Key)
	} else if quota.Description != "Test quota" {
		t.Fatalf("expected description to be 'Test quota', got %q", quota.Description)
	} else if quota.MaxPinnedData != 1000 {
		t.Fatalf("expected max pinned data to be 1000, got %d", quota.MaxPinnedData)
	} else if quota.TotalUses != 10 {
		t.Fatalf("expected total uses to be 10, got %d", quota.TotalUses)
	} else if quota.FundTargetBytes != 1<<30 {
		t.Fatalf("expected fund target bytes to be %d, got %d", 1<<30, quota.FundTargetBytes)
	}

	// list quotas - should now have 2
	quotas, err = adminClient.Quotas(context.Background(), 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(quotas) != 2 {
		t.Fatal("expected 2 quotas, got", len(quotas))
	}

	// update the quota (upsert)
	updatedTarget := 2 * testutils.TestQuotaFundTargetBytes
	err = adminClient.PutQuota(context.Background(), "test-quota", accounts.PutQuotaRequest{
		Description:     "Updated description",
		MaxPinnedData:   2000,
		TotalUses:       20,
		FundTargetBytes: &updatedTarget,
	})
	if err != nil {
		t.Fatal(err)
	}

	// verify the update
	quota, err = adminClient.Quota(context.Background(), "test-quota")
	if err != nil {
		t.Fatal(err)
	} else if quota.Description != "Updated description" {
		t.Fatalf("expected description to be 'Updated description', got %q", quota.Description)
	} else if quota.MaxPinnedData != 2000 {
		t.Fatalf("expected max pinned data to be 2000, got %d", quota.MaxPinnedData)
	} else if quota.TotalUses != 20 {
		t.Fatalf("expected total uses to be 20, got %d", quota.TotalUses)
	} else if quota.FundTargetBytes != 2<<30 {
		t.Fatalf("expected fund target bytes to be %d, got %d", 2<<30, quota.FundTargetBytes)
	}

	// delete the quota
	err = adminClient.DeleteQuota(context.Background(), "test-quota")
	if err != nil {
		t.Fatal(err)
	}

	// verify it's deleted
	_, err = adminClient.Quota(context.Background(), "test-quota")
	if err == nil {
		t.Fatal("expected error when getting deleted quota")
	}

	// list quotas - should be back to 1
	quotas, err = adminClient.Quotas(context.Background(), 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(quotas) != 1 {
		t.Fatal("expected 1 quota after deletion, got", len(quotas))
	}

	// test deleting non-existent quota
	err = adminClient.DeleteQuota(context.Background(), "non-existent")
	if err == nil {
		t.Fatal("expected error when deleting non-existent quota")
	}

	// test that a quota in use cannot be deleted
	// first create a quota
	err = adminClient.PutQuota(context.Background(), "in-use-quota", accounts.PutQuotaRequest{
		Description:     "Quota in use",
		MaxPinnedData:   1000,
		TotalUses:       10,
		FundTargetBytes: &testutils.TestQuotaFundTargetBytes,
	})
	if err != nil {
		t.Fatal(err)
	}

	// create a connect key using this quota
	_, err = adminClient.AddAppConnectKey(context.Background(), accounts.AppConnectKeyRequest{
		Description: "Test key",
		Quota:       "in-use-quota",
	})
	if err != nil {
		t.Fatal(err)
	}

	// try to delete the quota - should fail
	err = adminClient.DeleteQuota(context.Background(), "in-use-quota")
	if err == nil {
		t.Fatal("expected error when deleting quota in use")
	}
}

func TestRegisterAppKey(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	// create a connect key
	connectKey, err := adminClient.AddAppConnectKey(context.Background(), accounts.AppConnectKeyRequest{
		Description: "test key",
		Quota:       "default",
	})
	if err != nil {
		t.Fatal(err)
	}

	// register an app key
	appKey := types.GeneratePrivateKey().PublicKey()
	err = adminClient.RegisterAppKey(context.Background(), admin.RegisterAppKeyRequest{
		ConnectKey: connectKey.Key,
		AppKey:     appKey,
		Meta: accounts.AppMeta{
			ID:          frand.Entropy256(),
			Description: "test app",
			ServiceURL:  "http://test-app.com",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// verify the account exists
	acc, err := adminClient.Account(context.Background(), appKey)
	if err != nil {
		t.Fatal(err)
	} else if types.PublicKey(acc.AccountKey) != appKey {
		t.Fatalf("expected account key %v, got %v", appKey, acc.AccountKey)
	}

	// registering the same key again is a no-op
	err = adminClient.RegisterAppKey(context.Background(), admin.RegisterAppKeyRequest{
		ConnectKey: connectKey.Key,
		AppKey:     appKey,
	})
	if err != nil {
		t.Fatal("expected duplicate registration to succeed, got", err)
	}

	// create a 1-use quota and connect key, then verify re-auth works after the
	// key is exhausted
	oneUseTarget := testutils.TestQuotaFundTargetBytes
	if err := adminClient.PutQuota(context.Background(), "one-use", accounts.PutQuotaRequest{
		Description:     "One use quota",
		MaxPinnedData:   1000,
		TotalUses:       1,
		FundTargetBytes: &oneUseTarget,
	}); err != nil {
		t.Fatal(err)
	}
	oneUseKey, err := adminClient.AddAppConnectKey(context.Background(), accounts.AppConnectKeyRequest{
		Quota: "one-use",
	})
	if err != nil {
		t.Fatal(err)
	}
	exhaustedAppKey := types.GeneratePrivateKey().PublicKey()
	if err := adminClient.RegisterAppKey(context.Background(), admin.RegisterAppKeyRequest{
		ConnectKey: oneUseKey.Key,
		AppKey:     exhaustedAppKey,
	}); err != nil {
		t.Fatal("expected first registration on 1-use key to succeed, got", err)
	}
	// re-registering the same app key on the now-exhausted connect key should succeed
	if err := adminClient.RegisterAppKey(context.Background(), admin.RegisterAppKeyRequest{
		ConnectKey: oneUseKey.Key,
		AppKey:     exhaustedAppKey,
	}); err != nil {
		t.Fatal("expected re-auth on exhausted key to succeed, got", err)
	}

	// registering with unknown connect key should fail
	err = adminClient.RegisterAppKey(context.Background(), admin.RegisterAppKeyRequest{
		ConnectKey: "nonexistent",
		AppKey:     types.GeneratePrivateKey().PublicKey(),
	})
	if err == nil || !strings.Contains(err.Error(), accounts.ErrKeyNotFound.Error()) {
		t.Fatal("expected ErrKeyNotFound, got", err)
	}
}

func TestAccountsAPI(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	admin := indexer.Admin

	var accs []types.PublicKey
	for range 10 {
		accs = append(accs, types.GeneratePrivateKey().PublicKey())
		indexer.Store().AddTestAccount(t, accs[len(accs)-1])
	}

	accounts, err := admin.Accounts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var returned []types.PublicKey
	for _, acc := range accounts {
		returned = append(returned, types.PublicKey(acc.AccountKey))
	}
	if !reflect.DeepEqual(accs, returned) {
		t.Fatal("unexpected accounts", returned)
	}

	// all the test accounts have the same connect key
	accounts, err = admin.Accounts(context.Background(), api.WithConnectKey(accounts[0].ConnectKey))
	if err != nil {
		t.Fatal(err)
	}
	returned = returned[:0]
	for _, acc := range accounts {
		returned = append(returned, types.PublicKey(acc.AccountKey))
	}
	if !reflect.DeepEqual(accs, returned) {
		t.Fatal("unexpected accounts", returned)
	}

	accounts, err = admin.Accounts(context.Background(), api.WithOffset(7), api.WithLimit(2))
	if err != nil {
		t.Fatal(err)
	}
	returned = returned[:0]
	for _, acc := range accounts {
		returned = append(returned, types.PublicKey(acc.AccountKey))
	}
	if !reflect.DeepEqual(accs[7:9], returned) {
		t.Fatal("unexpected accounts", returned)
	}

	accounts, err = admin.Accounts(context.Background(), api.WithOffset(10), api.WithLimit(2))
	if err != nil {
		t.Fatal(err)
	} else if len(accounts) != 0 {
		t.Fatal("unexpected accounts", accounts)
	}

	for _, acc := range accs {
		err = admin.DeleteAccount(context.Background(), proto.Account(acc))
		if err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(time.Second)

	accounts, err = admin.Accounts(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if len(accounts) != 0 {
		t.Fatal("unexpected accounts", len(accounts))
	}
}

func TestUpdateAccountMaxPinnedData(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	// create a connect key and register an account
	connectKey, err := adminClient.AddAppConnectKey(context.Background(), accounts.AppConnectKeyRequest{
		Description: "test key",
		Quota:       "default",
	})
	if err != nil {
		t.Fatal(err)
	}
	appKey := types.GeneratePrivateKey().PublicKey()
	err = adminClient.RegisterAppKey(context.Background(), admin.RegisterAppKeyRequest{
		ConnectKey: connectKey.Key,
		AppKey:     appKey,
	})
	if err != nil {
		t.Fatal(err)
	}

	// verify default MaxPinnedData is math.MaxInt64
	acc, err := adminClient.Account(context.Background(), appKey)
	if err != nil {
		t.Fatal(err)
	} else if acc.MaxPinnedData != math.MaxInt64 {
		t.Fatalf("expected default max pinned data %d, got %d", math.MaxInt64, acc.MaxPinnedData)
	}

	// update the limit
	newLimit := uint64(2 * proto.SectorSize)
	err = adminClient.UpdateAccount(context.Background(), appKey, accounts.UpdateAccountRequest{
		MaxPinnedData: &newLimit,
	})
	if err != nil {
		t.Fatal(err)
	}

	// verify the limit changed
	acc, err = adminClient.Account(context.Background(), appKey)
	if err != nil {
		t.Fatal(err)
	} else if acc.MaxPinnedData != newLimit {
		t.Fatalf("expected max pinned data %d, got %d", newLimit, acc.MaxPinnedData)
	}

	// verify 404 for non-existent account
	nonExistent := types.GeneratePrivateKey().PublicKey()
	err = adminClient.UpdateAccount(context.Background(), nonExistent, accounts.UpdateAccountRequest{
		MaxPinnedData: new(uint64),
	})
	if err == nil || !strings.Contains(err.Error(), accounts.ErrNotFound.Error()) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestUpdateAccountFriendlyFields(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	appKey := types.GeneratePrivateKey().PublicKey()
	indexer.Store().AddTestAccount(t, appKey)

	assertFriendly := func(name, description string) {
		t.Helper()
		acc, err := adminClient.Account(t.Context(), appKey)
		if err != nil {
			t.Fatal(err)
		} else if acc.FriendlyName != name {
			t.Fatalf("expected friendly name %q, got %q", name, acc.FriendlyName)
		} else if acc.FriendlyDescription != description {
			t.Fatalf("expected friendly description %q, got %q", description, acc.FriendlyDescription)
		}

		accs, err := adminClient.Accounts(t.Context())
		if err != nil {
			t.Fatal(err)
		} else if len(accs) != 1 {
			t.Fatalf("expected 1 account, got %d", len(accs))
		} else if accs[0].FriendlyName != name || accs[0].FriendlyDescription != description {
			t.Fatalf("expected friendly name %q and description %q, got %q and %q", name, description, accs[0].FriendlyName, accs[0].FriendlyDescription)
		}
	}

	assertErr := func(got, expected error) {
		t.Helper()
		if got == nil || !strings.Contains(got.Error(), expected.Error()) {
			t.Fatalf("expected error %v, got %v", expected, got)
		}
	}

	update := func(req accounts.UpdateAccountRequest) error {
		return adminClient.UpdateAccount(t.Context(), appKey, req)
	}

	assertFriendly("", "")

	// set both fields
	if err := update(accounts.UpdateAccountRequest{FriendlyName: new("laptop"), FriendlyDescription: new("work laptop")}); err != nil {
		t.Fatal(err)
	}
	assertFriendly("laptop", "work laptop")

	// values at the limit are accepted
	maxName := strings.Repeat("n", accounts.MaxFriendlyNameSize)
	maxDescription := strings.Repeat("d", accounts.MaxFriendlyDescriptionSize)
	if err := update(accounts.UpdateAccountRequest{FriendlyName: new(maxName), FriendlyDescription: new(maxDescription)}); err != nil {
		t.Fatal(err)
	}
	assertFriendly(maxName, maxDescription)

	// values over the limit are rejected and nothing is changed
	assertErr(update(accounts.UpdateAccountRequest{FriendlyName: new(maxName + "n")}), accounts.ErrInvalidRequest)
	assertErr(update(accounts.UpdateAccountRequest{FriendlyName: new("foo"), FriendlyDescription: new(maxDescription + "d")}), accounts.ErrInvalidRequest)
	assertFriendly(maxName, maxDescription)

	// empty strings clear the fields
	if err := update(accounts.UpdateAccountRequest{FriendlyName: new(""), FriendlyDescription: new("")}); err != nil {
		t.Fatal(err)
	}
	assertFriendly("", "")
}

func TestAccountsSortAPI(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	// last_used increases with creation order
	var pks []types.PublicKey
	for range 3 {
		pk := types.GeneratePrivateKey().PublicKey()
		indexer.Store().AddTestAccount(t, pk)
		pks = append(pks, pk)
	}

	assertOrder := func(expected []types.PublicKey, opts ...api.URLQueryParameterOption) {
		t.Helper()
		accs, err := adminClient.Accounts(t.Context(), opts...)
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

	assertErr := func(got, expected error) {
		t.Helper()
		if got == nil || !strings.Contains(got.Error(), expected.Error()) {
			t.Fatalf("expected error %v, got %v", expected, got)
		}
	}

	assertOrder(pks, admin.WithAccountSort("lastUsed", false))
	assertOrder([]types.PublicKey{pks[2], pks[1], pks[0]}, admin.WithAccountSort("lastUsed", true))

	_, err := adminClient.Accounts(t.Context(), func(q url.Values) { q.Add("sortby", "lastUsed") })
	assertErr(err, api.ErrMissingSortPair)

	_, err = adminClient.Accounts(t.Context(), admin.WithAccountSort("foo", false))
	assertErr(err, accounts.ErrInvalidSortField)
}

func TestAlertsAPI(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	alerter := indexer.Alerter()
	adminClient := indexer.Admin

	// no alerts registered at this point
	if alerts, err := adminClient.Alerts(context.Background()); err != nil {
		t.Fatal(err)
	} else if len(alerts) != 0 {
		t.Fatalf("expected 0 alerts, got %d", len(alerts))
	}

	if _, err := alerter.Alert(types.Hash256{}); !errors.Is(err, alerts.ErrNotFound) {
		t.Fatalf("expected error %v, got %v", alerts.ErrNotFound, err)
	}

	// first alert has info severity
	a1 := alerts.Alert{
		ID:        types.Hash256{0: 1},
		Severity:  alerts.SeverityInfo,
		Timestamp: time.Now().UTC(),
	}
	if err := alerter.RegisterAlert(a1); err != nil {
		t.Fatal(err)
	}

	if alert, err := alerter.Alert(a1.ID); err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(a1, alert) {
		t.Fatalf("expected alert %v, got %v", a1, alert)
	}

	// we should have the 1 alert we just registered
	if alerts, err := adminClient.Alerts(context.Background()); err != nil {
		t.Fatal(err)
	} else if len(alerts) != 1 {
		t.Fatalf("expected 1 alerts, got %d", len(alerts))
	} else if !reflect.DeepEqual(alerts[0], a1) {
		t.Fatalf("expected alert %v, got %v", a1, alerts[0])
	}

	// offset = 1 with only 1 alert registered should mean no results
	if alerts, err := adminClient.Alerts(context.Background(), admin.AlertQueryParameterOption(api.WithOffset(1))); err != nil {
		t.Fatal(err)
	} else if len(alerts) != 0 {
		t.Fatalf("expected 0 alerts, got %d", len(alerts))
	}

	// seocnd alert has error severity
	a2 := alerts.Alert{
		ID:        types.Hash256{0: 2},
		Severity:  alerts.SeverityError,
		Timestamp: time.Now().UTC(),
	}
	if err := alerter.RegisterAlert(a2); err != nil {
		t.Fatal(err)
	}

	if alert, err := alerter.Alert(a2.ID); err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(a2, alert) {
		t.Fatalf("expected alert %v, got %v", a2, alert)
	}

	// we should only get the second alert if we filter with SeverityError
	if alerts, err := adminClient.Alerts(context.Background(), admin.WithSeverity(alerts.SeverityError)); err != nil {
		t.Fatal(err)
	} else if len(alerts) != 1 {
		t.Fatalf("expected 1 alerts, got %d", len(alerts))
	} else if !reflect.DeepEqual(alerts[0], a2) {
		t.Fatalf("expected alert %v, got %v", a2, alerts[0])
	}

	alerts, err := adminClient.Alerts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	sort.Slice(alerts, func(i, j int) bool {
		return bytes.Compare(alerts[i].ID[:], alerts[j].ID[:]) < 0
	})
	if len(alerts) != 2 {
		t.Fatalf("expected 2 alerts, got %d", len(alerts))
	} else if !reflect.DeepEqual(alerts[0], a1) {
		t.Fatalf("expected alert %v, got %v", a1, alerts[0])
	} else if !reflect.DeepEqual(alerts[1], a2) {
		t.Fatalf("expected alert %v, got %v", a2, alerts[1])
	}

	if err := adminClient.DismissAlerts(context.Background(), a1.ID); err != nil {
		t.Fatal(err)
	}

	// we should only have the second alert left after dismissing the first one
	if alerts, err := adminClient.Alerts(context.Background()); err != nil {
		t.Fatal(err)
	} else if len(alerts) != 1 {
		t.Fatalf("expected 1 alerts, got %d", len(alerts))
	} else if !reflect.DeepEqual(alerts[0], a2) {
		t.Fatalf("expected alert %v, got %v", a2, alerts[0])
	}
}

func TestContractsAPI(t *testing.T) {
	// create cluster with one host
	logger := newTestLogger(false)
	cluster := testutils.NewCluster(t, testutils.WithHosts(1), testutils.WithLogger(logger))
	indexer := cluster.Indexer
	adminClient := indexer.Admin
	c := cluster.ConsensusNode
	h := cluster.Hosts[0]
	time.Sleep(time.Second)

	// assert it got scanned
	if h, err := adminClient.Host(context.Background(), h.PublicKey()); err != nil {
		t.Fatal(err)
	} else if !h.Usability.Usable() {
		v := reflect.ValueOf(h.Usability)
		var failedFields []string
		for i := 0; i < v.NumField(); i++ {
			if v.Field(i).Kind() == reflect.Bool && !v.Field(i).Bool() {
				failedFields = append(failedFields, v.Type().Field(i).Name)
			}
		}
		t.Fatalf("expected host to be usable, but got false for: %v", failedFields)
	}

	// assert at least one contract was formed
	time.Sleep(time.Second)
	var contract contracts.Contract
	if contracts, err := adminClient.Contracts(context.Background()); err != nil {
		t.Fatal(err)
	} else if len(contracts) < 1 {
		t.Fatal("expected at least 1 contract", len(contracts))
	} else {
		contract = contracts[0]
	}

	// assert we can fetch the contract by ID
	if c, err := adminClient.Contract(context.Background(), contract.ID); err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(c, contract) {
		t.Fatal("unexpected contract", c)
	}

	// assert fetching a non-existing contract returns an error
	if _, err := adminClient.Contract(context.Background(), types.FileContractID{}); err == nil || !strings.Contains(err.Error(), contracts.ErrNotFound.Error()) {
		t.Fatal("expected ErrNotFound", err)
	}

	// assert WithGood filters out bad contracts
	if contracts, err := adminClient.Contracts(context.Background(), admin.WithGood(true)); err != nil {
		t.Fatal(err)
	} else if len(contracts) < 1 {
		t.Fatal("expected at least 1 contract", len(contracts))
	} else if contracts, err := adminClient.Contracts(context.Background(), admin.WithGood(false)); err != nil {
		t.Fatal(err)
	} else if len(contracts) != 0 {
		t.Fatal("expected no contract", len(contracts))
	}

	// assert ID filtering works
	if contracts, err := adminClient.Contracts(context.Background(), admin.WithIDs([]types.FileContractID{contract.ID})); err != nil {
		t.Fatal(err)
	} else if len(contracts) != 1 {
		t.Fatal("expected 1 contract", len(contracts))
	}

	// assert public key filtering works
	if contracts, err := adminClient.Contracts(context.Background(), admin.WithHostKeys([]types.PublicKey{h.PublicKey()})); err != nil {
		t.Fatal(err)
	} else if len(contracts) < 1 {
		t.Fatal("expected at least 1 contract", len(contracts))
	} else if contracts, err := adminClient.Contracts(context.Background(), admin.WithHostKeys([]types.PublicKey{{}})); err != nil {
		t.Fatal(err)
	} else if len(contracts) != 0 {
		t.Fatal("expected no contract", len(contracts))
	}

	// assert WithRevisable filters out non-revisable contracts
	if contracts, err := adminClient.Contracts(context.Background(), admin.WithRevisable(true)); err != nil {
		t.Fatal(err)
	} else if len(contracts) < 1 {
		t.Fatal("expected at least 1 contract", len(contracts))
	} else if contracts, err := adminClient.Contracts(context.Background(), admin.WithRevisable(false)); err != nil {
		t.Fatal(err)
	} else if len(contracts) != 0 {
		t.Fatal("expected no contract", len(contracts))
	}

	assertErr := func(got, expected error) {
		t.Helper()
		if got == nil || !strings.Contains(got.Error(), expected.Error()) {
			t.Fatalf("expected error %v, got %v", expected, got)
		}
	}

	if _, err := adminClient.Contracts(t.Context(), admin.WithContractSort("formation", false)); err != nil {
		t.Fatal(err)
	}

	var err error
	_, err = adminClient.Contracts(t.Context(), func(q url.Values) {
		q.Add("sortby", "formation")
		q.Add("desc", "invalid")
	})
	assertErr(err, api.ErrInvalidSortPair)

	_, err = adminClient.Contracts(t.Context(), func(q url.Values) {
		q.Add("sortby", "")
		q.Add("desc", "true")
	})
	assertErr(err, api.ErrInvalidSortPair)

	_, err = adminClient.Contracts(t.Context(), func(q url.Values) {
		q.Add("sortby", "formation")
	})
	assertErr(err, api.ErrMissingSortPair)

	_, err = adminClient.Contracts(t.Context(), admin.WithContractSort("does.not.exist", false))
	assertErr(err, contracts.ErrInvalidSortField)

	// block host and assert it's not returned
	if err := adminClient.HostsBlocklistAdd(context.Background(), []types.PublicKey{h.PublicKey()}, []string{t.Name()}); err != nil {
		t.Fatal(err)
	} else if contracts, err := adminClient.Contracts(context.Background(), admin.WithGood(true)); err != nil {
		t.Fatal(err)
	} else if len(contracts) != 0 {
		t.Fatal("expected no contract", len(contracts))
	} else if err := adminClient.HostsBlocklistRemove(context.Background(), h.PublicKey()); err != nil {
		t.Fatal(err)
	}

	// assert usage is being tracked
	host, err := adminClient.Host(context.Background(), h.PublicKey())
	if err != nil {
		t.Fatal(err)
	} else if host.AccountFunding.IsZero() {
		t.Fatal("expected host account funding to be non zero")
	} else if host.TotalSpent.Cmp(host.AccountFunding) <= 0 {
		t.Fatal("expected host total spent to greater than account funding", host.TotalSpent, host.AccountFunding)
	}

	// figure out the renew height
	cs, err := adminClient.SettingsContracts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	renewHeight := contract.ProofHeight - cs.RenewWindow + 1

	// mine until contracts get renewed
	ci, err := indexer.Tip()
	if err != nil {
		t.Fatal(err)
	} else if ci.Height > renewHeight {
		t.Fatal("unexpected")
	}
	c.MineBlocks(t, types.Address{}, renewHeight-ci.Height)
	time.Sleep(time.Second)

	// the original is now in its renew window; maintenance should leave the host
	// with a newer contract - either the renewed original, or a retained zero-size
	// contract kept in its place (we keep only one zero-size contract per host).
	var renewed bool
	for range 100 {
		active, err := adminClient.Contracts(context.Background(), admin.WithGood(true), admin.WithRevisable(true))
		if err != nil {
			t.Fatal(err)
		}
		renewed = slices.ContainsFunc(active, func(c contracts.Contract) bool {
			return c.ProofHeight > contract.ProofHeight
		})
		if renewed {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !renewed {
		t.Fatal("expected the host to have a contract newer than the original")
	}

	// assert usage is being tracked
	before := host
	host, err = adminClient.Host(context.Background(), h.PublicKey())
	if err != nil {
		t.Fatal(err)
	} else if !host.AccountFunding.Equals(before.AccountFunding) {
		t.Fatal("expected host account funding to remain the same", before, host.AccountFunding)
	} else if host.TotalSpent.Cmp(before.TotalSpent) <= 0 {
		t.Fatal("expected host total spent to have increased", before.TotalSpent, host.TotalSpent)
	}

	// test deletion
	contracts, err := adminClient.Contracts(context.Background(), admin.WithRevisable(false))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range contracts {
		if err := adminClient.DeleteContract(context.Background(), c.ID); err != nil {
			t.Fatal(err)
		}
	}
	if remaining, err := adminClient.Contracts(context.Background(), admin.WithRevisable(false)); err != nil {
		t.Fatal(err)
	} else if len(remaining) != 0 {
		t.Fatalf("expected 0 contracts after deletion, got %d", len(remaining))
	}
}

func TestExplorerAPI(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	rate, err := adminClient.ExplorerSiacoinExchangeRate(context.Background(), "usd")
	if err != nil {
		t.Fatal(err)
	} else if rate == 0 {
		t.Fatal("expected non-zero rate")
	}
}

func TestSyncerAPI(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	log := zaptest.NewLogger(t)
	network, genesis := testutil.V2Network()
	dbstore, err := chain.NewDBStore(chain.NewMemDB(), network, genesis, chain.NewZapMigrationLogger(log.Named("chaindb")))
	if err != nil {
		t.Fatalf("failed to create chain store: %v", err)
	}
	cm := chain.NewManager(dbstore, chain.WithLog(log.Named("chain")))
	s := testutils.NewSyncer(t, genesis.ID(), cm)
	defer s.Close()

	if err := adminClient.SyncerConnect(s.Addr()); err != nil {
		t.Fatal(err)
	}
}

func TestTxpoolAPI(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	fee, err := adminClient.TxpoolRecommendedFee()
	if err != nil {
		t.Fatal(err)
	} else if fee == types.ZeroCurrency {
		t.Fatal("expected non-zero fee")
	}
}

func TestHostManagementAPI(t *testing.T) {
	cluster := testutils.NewCluster(t, testutils.WithHosts(0))
	indexer := cluster.Indexer
	adminClient := indexer.Admin

	// start a host without announcing it on chain, then import it
	host := cluster.NewHosts(t, 1)[0]
	cluster.AddHosts(t.Context(), t, host)
	hostKey := host.PublicKey()
	addresses := []chain.NetAddress{
		{Protocol: "siamux", Address: host.Addr()},
		{Protocol: "quic", Address: host.QUICAddr()},
	}
	created, err := adminClient.ImportHost(t.Context(), hostKey, addresses)
	if err != nil {
		t.Fatal(err)
	} else if created.PublicKey != hostKey {
		t.Fatalf("expected %v, got %v", hostKey, created.PublicKey)
	}

	imported, err := adminClient.Host(t.Context(), hostKey)
	if err != nil {
		t.Fatal(err)
	} else if len(imported.Addresses) != len(addresses) {
		t.Fatalf("expected %d addresses, got %d", len(addresses), len(imported.Addresses))
	}
	for _, address := range addresses {
		if !slices.Contains(imported.Addresses, address) {
			t.Fatal("unexpected", imported.Addresses)
		}
	}

	// invalid addresses and an empty public key are rejected with 400 and
	// nothing is persisted
	if _, err := adminClient.ImportHost(t.Context(), types.GeneratePrivateKey().PublicKey(), nil); err == nil || !strings.Contains(err.Error(), hosts.ErrInvalidAddress.Error()) {
		t.Fatalf("expected %v, got %v", hosts.ErrInvalidAddress, err)
	}
	if _, err := adminClient.ImportHost(t.Context(), types.GeneratePrivateKey().PublicKey(), []chain.NetAddress{{Protocol: "tcp", Address: "example.com:9983"}}); err == nil || !strings.Contains(err.Error(), hosts.ErrInvalidAddress.Error()) {
		t.Fatalf("expected %v, got %v", hosts.ErrInvalidAddress, err)
	}
	if _, err := adminClient.ImportHost(t.Context(), types.PublicKey{}, addresses); err == nil || !strings.Contains(err.Error(), hosts.ErrInvalidHostKey.Error()) {
		t.Fatalf("expected %v, got %v", hosts.ErrInvalidHostKey, err)
	}
	if importedHosts, err := adminClient.Hosts(t.Context()); err != nil {
		t.Fatal(err)
	} else if len(importedHosts) != 1 {
		t.Fatalf("expected 1 host, got %d", len(importedHosts))
	}

	scans := func(hk types.PublicKey) (n int64) {
		t.Helper()
		if err := indexer.Store().QueryRow(t.Context(), `SELECT scans FROM hosts WHERE public_key = $1`, hk[:]).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return
	}
	waitForScan := func(hk types.PublicKey, after int64) {
		t.Helper()
		for range 100 {
			if scans(hk) > after {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("expected host %v to be scanned more than %d times", hk, scans(hk))
	}

	// move the next scheduled scan far into the future
	if _, err := indexer.Store().Exec(t.Context(), `UPDATE hosts SET next_scan = NOW() + INTERVAL '1 day' WHERE public_key = $1`, hostKey[:]); err != nil {
		t.Fatal(err)
	}

	// import a second host, it is due for scanning immediately and scans are
	// processed one batch at a time, so waiting for it to be scanned means every
	// scan that was already in flight has finished
	dueHost := cluster.NewHosts(t, 1)[0]
	cluster.AddHosts(t.Context(), t, dueHost)
	dueHostKey := dueHost.PublicKey()
	if _, err := adminClient.ImportHost(t.Context(), dueHostKey, []chain.NetAddress{
		{Protocol: "siamux", Address: dueHost.Addr()},
		{Protocol: "quic", Address: dueHost.QUICAddr()},
	}); err != nil {
		t.Fatal(err)
	}
	waitForScan(dueHostKey, 0)

	// a scan without force only picks up the hosts that are due
	scansBefore, dueScansBefore := scans(hostKey), scans(dueHostKey)
	if _, err := indexer.Store().Exec(t.Context(), `UPDATE hosts SET next_scan = NOW() WHERE public_key = $1`, dueHostKey[:]); err != nil {
		t.Fatal(err)
	} else if err := adminClient.ScanHosts(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	waitForScan(dueHostKey, dueScansBefore)
	if got := scans(hostKey); got != scansBefore {
		t.Fatalf("expected the host that is not due to be skipped, got %d scans instead of %d", got, scansBefore)
	}

	// forcing a scan ignores the schedule
	if err := adminClient.ScanHosts(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	waitForScan(hostKey, scansBefore)
}

func TestHostsAPI(t *testing.T) {
	ms := testutils.MaintenanceSettings
	ms.Enabled = false

	// create cluster
	cluster := testutils.NewCluster(t, testutils.WithHosts(2), testutils.WithIndexer(testutils.WithMaintenanceSettings(ms)))
	indexer := cluster.Indexer
	adminClient := indexer.Admin
	time.Sleep(time.Second)

	// convenience variables
	h1 := cluster.Hosts[0]
	h2 := cluster.Hosts[1]

	// assert both hosts got scanned
	if hosts, err := adminClient.Hosts(context.Background()); err != nil {
		t.Fatal(err)
	} else if len(hosts) != 2 {
		t.Fatal("expected 2 hosts", len(hosts))
	} else if h1, err := adminClient.Host(context.Background(), h1.PublicKey()); err != nil {
		t.Fatal(err)
	} else if h1.LastSuccessfulScan.IsZero() {
		t.Fatal("expected h1 to be scanned successfully")
	} else if !h1.LastFailedScan.IsZero() {
		t.Fatal("expected h1 to not have failed scans")
	} else if !h1.Usability.Usable() {
		t.Fatal("expected h1 to be usable", h1.Usability)
	} else if h2, err := adminClient.Host(context.Background(), h2.PublicKey()); err != nil {
		t.Fatal(err)
	} else if h2.LastSuccessfulScan.IsZero() {
		t.Fatal("expected h2 to be scanned successfully")
	} else if !h2.LastFailedScan.IsZero() {
		t.Fatal("expected h2 to not have failed scans")
	} else if !h2.Usability.Usable() {
		t.Fatal("expected h2 to be usable", h2.Usability)
	}

	// assert blocklist is empty and unblocking unknown host is noop
	if blocklist, err := adminClient.HostsBlocklist(context.Background()); err != nil {
		t.Fatal(err)
	} else if len(blocklist) != 0 {
		t.Fatal("expected 0 blocklisted hosts", len(blocklist))
	} else if adminClient.HostsBlocklistRemove(context.Background(), types.GeneratePrivateKey().PublicKey()) != nil {
		t.Fatal("expected error")
	}

	// block both hosts
	if err := adminClient.HostsBlocklistAdd(context.Background(), []types.PublicKey{h1.PublicKey(), h2.PublicKey()}, []string{t.Name()}); err != nil {
		t.Fatal(err)
	} else if blocklist, err := adminClient.HostsBlocklist(context.Background()); err != nil {
		t.Fatal(err)
	} else if len(blocklist) != 2 {
		t.Fatal("expected 2 blocklisted hosts", len(blocklist))
	} else if h1, err := adminClient.Host(context.Background(), h1.PublicKey()); err != nil {
		t.Fatal(err)
	} else if !h1.Blocked {
		t.Fatal("expected host to be blocked", h1.Blocked)
	} else if !reflect.DeepEqual(h1.BlockedReasons, []string{t.Name()}) {
		t.Fatalf("expected host to be blocked with reasons %s, got %s", t.Name(), h1.BlockedReasons)
	} else if h2, err := adminClient.Host(context.Background(), h2.PublicKey()); err != nil {
		t.Fatal(err)
	} else if !h2.Blocked {
		t.Fatal("expected host to be blocked", h2.Blocked)
	} else if !reflect.DeepEqual(h2.BlockedReasons, []string{t.Name()}) {
		t.Fatalf("expected host to be blocked with reasons %s, got %s", t.Name(), h2.BlockedReasons)
	}

	// unblock h1
	if err := adminClient.HostsBlocklistRemove(context.Background(), h1.PublicKey()); err != nil {
		t.Fatal(err)
	} else if h1, err := adminClient.Host(context.Background(), h1.PublicKey()); err != nil {
		t.Fatal(err)
	} else if h1.Blocked {
		t.Fatal("expected host to be unblocked", h1.Blocked)
	}

	// filter by blocked hosts
	unblocked, err := adminClient.Hosts(context.Background(), admin.WithBlocked(false))
	if err != nil {
		t.Fatal(err)
	} else if len(unblocked) != 1 || unblocked[0].PublicKey != h1.PublicKey() {
		t.Fatalf("invalid hosts were returned (%d): %+v", len(unblocked), unblocked)
	}
	blocked, err := adminClient.Hosts(context.Background(), admin.WithBlocked(true))
	if err != nil {
		t.Fatal(err)
	} else if len(blocked) != 1 || blocked[0].PublicKey != h2.PublicKey() {
		t.Fatalf("invalid hosts were returned (%d): %+v", len(blocked), blocked)
	}

	// filter by usable hosts - all of them should be usable
	usable, err := adminClient.Hosts(context.Background(), admin.WithUsable(true))
	if err != nil {
		t.Fatal(err)
	} else if len(usable) != 2 {
		t.Fatalf("invalid number of hosts: %d", len(usable))
	}
	unusable, err := adminClient.Hosts(context.Background(), admin.WithUsable(false))
	if err != nil {
		t.Fatal(err)
	} else if len(unusable) != 0 {
		t.Fatalf("invalid number of hosts: %d", len(unusable))
	}

	// filter for hosts with contracts - none should have contracts
	contracted, err := adminClient.Hosts(context.Background(), admin.WithActiveContracts(true))
	if err != nil {
		t.Fatal(err)
	} else if len(contracted) != 0 {
		t.Fatalf("invalid number of hosts: %d", len(contracted))
	}
	notContracted, err := adminClient.Hosts(context.Background(), admin.WithActiveContracts(false))
	if err != nil {
		t.Fatal(err)
	} else if len(notContracted) != 2 {
		t.Fatalf("invalid number of hosts: %d", len(notContracted))
	}

	// test filtering by public key
	hosts, err := adminClient.Hosts(context.Background(), admin.WithPublicKeys([]types.PublicKey{h1.PublicKey()}))
	if err != nil {
		t.Fatal(err)
	} else if len(hosts) != 1 {
		t.Fatalf("expected 1 host, got %d", len(hosts))
	} else if hosts[0].PublicKey != h1.PublicKey() {
		t.Fatal("expected public key for host 1")
	} else if hosts, err := adminClient.Hosts(context.Background(), admin.WithPublicKeys([]types.PublicKey{h1.PublicKey(), h2.PublicKey()})); err != nil {
		t.Fatal(err)
	} else if len(hosts) != 2 {
		t.Fatalf("expected 2 host, got %d", len(hosts))
	}

	assertErr := func(got, expected error) {
		t.Helper()
		if got == nil || !strings.Contains(got.Error(), expected.Error()) {
			t.Fatalf("expected error %v, got %v", expected, got)
		}
	}

	// test sorting
	hosts, err = adminClient.Hosts(t.Context(), admin.WithSort("recentUptime", false))
	if err != nil {
		t.Fatal(err)
	}
	_, err = adminClient.Hosts(t.Context(), func(q url.Values) {
		q.Add("sortby", "recentUptime")
		q.Add("desc", "invalid")
	})
	assertErr(err, api.ErrInvalidSortPair)

	_, err = adminClient.Hosts(t.Context(), func(q url.Values) {
		q.Add("sortby", "")
		q.Add("desc", "true")
	})
	assertErr(err, api.ErrInvalidSortPair)

	_, err = adminClient.Hosts(t.Context(), func(q url.Values) { q.Add("sortby", "recentUptime") })
	assertErr(err, api.ErrMissingSortPair)

	_, err = adminClient.Hosts(t.Context(), admin.WithSort("foo.bar", false))
	assertErr(err, errors.New("invalid sort field"))

	// manually scan host
	host1, err := adminClient.Host(context.Background(), h1.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	scanHost1, err := adminClient.ScanHost(context.Background(), h1.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	scanHost1.LastSuccessfulScan = host1.LastSuccessfulScan
	scanHost1.NextScan = host1.NextScan
	scanHost1.RecentUptime = host1.RecentUptime
	scanHost1.Settings.Prices.ValidUntil = host1.Settings.Prices.ValidUntil
	scanHost1.Settings.Prices.Signature = host1.Settings.Prices.Signature

	if !reflect.DeepEqual(host1, scanHost1) {
		t.Fatalf("expected host %+v, got %+v", host1, scanHost1)
	}
}

func TestSettingsAPI(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	// assert contract settings can be fetched and updated
	cs, err := adminClient.SettingsContracts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	cs.Enabled = frand.Uint64n(2) == 0
	cs.Period = frand.Uint64n(100) + 2
	cs.RenewWindow = cs.Period / 2
	cs.WantedContracts = frand.Uint64n(1e3) + 1

	err = adminClient.SettingsContractsUpdate(context.Background(), cs)
	if err != nil {
		t.Fatal(err)
	}

	csUpdate, err := adminClient.SettingsContracts(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(cs, csUpdate) {
		t.Fatal("unexpected", csUpdate)
	}

	// assert host settings can be fetched and updated
	hs, err := adminClient.SettingsHosts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	hs.MaxEgressPrice = types.NewCurrency64(frand.Uint64n(1e3))
	hs.MaxIngressPrice = types.NewCurrency64(frand.Uint64n(1e3))
	hs.MaxStoragePrice = types.NewCurrency64(frand.Uint64n(1e3))
	hs.MinCollateral = types.NewCurrency64(frand.Uint64n(1e3))
	frand.Read(hs.MinProtocolVersion[:])

	err = adminClient.SettingsHostsUpdate(context.Background(), hs)
	if err != nil {
		t.Fatal(err)
	}

	hsUpdate, err := adminClient.SettingsHosts(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(hs, hsUpdate) {
		t.Fatal("unexpected", hsUpdate)
	}

	// assert price pinning settings can be fetched and updated
	ps, err := adminClient.SettingsPricePinning(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ps.Currency = "usd"
	ps.MaxEgressPrice = pins.Pin(frand.Float64())
	ps.MaxIngressPrice = pins.Pin(frand.Float64())
	ps.MaxStoragePrice = pins.Pin(frand.Float64())
	ps.MinCollateral = pins.Pin(frand.Float64())

	err = adminClient.SettingsPricePinningUpdate(context.Background(), ps)
	if err != nil {
		t.Fatal(err)
	}

	psUpdate, err := adminClient.SettingsPricePinning(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(ps, psUpdate) {
		t.Fatal("unexpected", psUpdate)
	}
}

func TestWalletAPI(t *testing.T) {
	// create indexer
	c := testutils.NewConsensusNode(t, zap.NewNop())
	// avoid contract/wallet maintenance making test non deterministic
	indexer := testutils.NewIndexer(t, c, zap.NewNop(), testutils.WithContractOptions(contracts.WithMaintenanceFrequency(time.Hour)))
	adminClient := indexer.Admin

	c.MineBlocks(t, indexer.WalletAddr(), 1)

	// assert events are being persisted
	events, err := adminClient.WalletEvents(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if len(events) != 1 {
		t.Fatal("no events")
	} else if events[0].Type != wallet.EventTypeMinerPayout {
		t.Fatalf("expected miner payout, %+v", events[0])
	}

	event, err := adminClient.WalletEvent(context.Background(), events[0].ID)
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(events[0], event) {
		t.Fatalf("expected %v, got %v", events[0], event)
	}

	// assert wallet is empty
	res, err := adminClient.Wallet(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if !res.Confirmed.Add(res.Unconfirmed).IsZero() {
		t.Fatal("expected wallet to be empty")
	}

	// mine until funds mature
	c.MineBlocks(t, types.Address{}, c.Network().MaturityDelay)

	// assert wallet is funded
	res, err = adminClient.Wallet(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if res.Confirmed.IsZero() {
		t.Fatal("expected wallet to be funded")
	} else if res.Address != indexer.WalletAddr() {
		t.Fatal("invalid address")
	}

	// assert sending siacoins to void address fails
	_, err = adminClient.WalletSendSiacoins(context.Background(), types.VoidAddress, types.Siacoins(1), false, false)
	if err == nil || !strings.Contains(err.Error(), "cannot send to void address") {
		t.Fatal("unexpected error", err)
	}

	// create a wallet
	w := testutils.NewWallet(t, c, types.GeneratePrivateKey())

	// assert host wallet is empty
	bal, err := w.Balance()
	if err != nil {
		t.Fatal(err)
	} else if !bal.Confirmed.IsZero() || !bal.Unconfirmed.IsZero() {
		t.Fatal("expected empty balance", bal)
	}

	// assert we can send siacoins to that host
	txnID, err := adminClient.WalletSendSiacoins(context.Background(), w.Address(), types.Siacoins(1), false, false)
	if err != nil {
		t.Fatal(err)
	}

	// assert the transaction is pending
	pending, err := adminClient.WalletPending(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if len(pending) != 1 {
		t.Fatal("expected pending transaction")
	} else if pending[0].Type != wallet.EventTypeV2Transaction {
		t.Fatal("unexpected transaction type", pending[0].Type)
	} else if pending[0].ID != types.Hash256(txnID) {
		t.Fatal("expected transaction id to match")
	}

	// mine a block
	c.MineBlocks(t, types.Address{}, 1)

	// assert siacons arrived successfully
	bal, err = w.Balance()
	if err != nil {
		t.Fatal(err)
	} else if !bal.Confirmed.Equals(types.Siacoins(1)) {
		t.Fatal("expected balance to be 1 SC", bal)
	}

	// assert the transaction is no longer pending
	pending, err = adminClient.WalletPending(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if len(pending) != 0 {
		t.Fatal("expected no pending transaction")
	}
}

func TestContractsStatsAPI(t *testing.T) {
	// create cluster with one host
	cluster := testutils.NewCluster(t, testutils.WithHosts(1))
	indexer := cluster.Indexer
	adminClient := indexer.Admin

	var stats admin.ContractsStatsResponse
	for range 5 {
		time.Sleep(time.Second)

		stats, err := adminClient.StatsContracts(t.Context())
		if err != nil {
			t.Fatal(err)
		} else if stats.Contracts != 0 {
			return // done
		}
	}
	t.Fatalf("expected some contracts, got %d", stats.Contracts)
}

func TestHostsStatsAPI(t *testing.T) {
	// create cluster with two hosts
	cluster := testutils.NewCluster(t, testutils.WithHosts(2))
	admin := cluster.Indexer.Admin
	cluster.WaitForContracts(t)

	res, err := admin.StatsHostsDetailed(t.Context(), 0, 10)
	if err != nil {
		t.Fatal(err)
	} else if len(res) != 2 {
		t.Fatal("expected 2 hosts", len(res))
	} else if res[0].PublicKey == res[1].PublicKey {
		t.Fatal("expected hosts to have different public keys")
	}

	// assert offset and limit are being applied
	res, err = admin.StatsHostsDetailed(t.Context(), 1, 1)
	if err != nil {
		t.Fatal(err)
	} else if len(res) != 1 {
		t.Fatalf("expected 1 host, got %d", len(res))
	}

	res, err = admin.StatsHostsDetailed(t.Context(), 2, 1)
	if err != nil {
		t.Fatal(err)
	} else if len(res) != 0 {
		t.Fatalf("expected 0 hosts, got %d", len(res))
	}

	allStats, err := admin.StatsHosts(t.Context())
	if err != nil {
		t.Fatal(err)
	} else if allStats.TotalScans < 2 {
		t.Fatalf("expected at least 2 scans, got %d", allStats.TotalScans)
	} else if allStats.FailedScans != 0 {
		t.Fatalf("expected 0 failed scans, got %d", allStats.FailedScans)
	} else if allStats.Active != 2 {
		t.Fatalf("expected 2 active hosts, got %d", allStats.Active)
	}

	hk1 := cluster.Hosts[0].PublicKey()

	// create account and pin a sector
	account := types.GeneratePrivateKey()
	cluster.Indexer.Store().AddTestAccount(t, account.PublicKey())
	root := frand.Entropy256()
	_, err = cluster.Indexer.Store().PinSlabs(proto.Account(account.PublicKey()), time.Time{}, slabs.SlabPinParams{
		EncryptionKey: [32]byte{},
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: root, HostKey: hk1}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// mark the sector as lost
	if err := cluster.Indexer.Store().MarkSectorsLost(hk1, []types.Hash256{root}); err != nil {
		t.Fatal(err)
	}

	// verify host has lost sectors
	host, err := admin.Host(t.Context(), hk1)
	if err != nil {
		t.Fatal(err)
	} else if host.LostSectors != 1 {
		t.Fatalf("expected 1 lost sector, got %d", host.LostSectors)
	}

	// reset lost sectors
	if err := admin.ResetHostLostSectors(t.Context(), hk1); err != nil {
		t.Fatal(err)
	}

	// verify host no longer has lost sectors
	host, err = admin.Host(t.Context(), hk1)
	if err != nil {
		t.Fatal(err)
	} else if host.LostSectors != 0 {
		t.Fatalf("expected 0 lost sectors after reset, got %d", host.LostSectors)
	}
}

func TestSectorStatsAPI(t *testing.T) {
	// create cluster with 14 hosts - minimum needed for valid EC params (4-of-14 = 3.5x redundancy)
	logger := newTestLogger(false)
	cluster := testutils.NewCluster(t, testutils.WithHosts(14), testutils.WithLogger(logger))
	indexer := cluster.Indexer
	adminClient := indexer.Admin

	// wait for contracts to be formed
	cluster.WaitForContracts(t)

	// assert 0 slabs
	stats, err := adminClient.StatsSectors(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if stats.Slabs != 0 {
		t.Fatalf("expected no slabs, got %d", stats.Slabs)
	}

	// pin a slab
	account := types.GeneratePrivateKey()
	indexer.Store().AddTestAccount(t, account.PublicKey())
	slabIDs, err := indexer.App.PinSlabs(context.Background(), account, slabs.SlabPinParams{
		EncryptionKey: [32]byte{1},
		MinShards:     4,
		Sectors: func() (s []slabs.PinnedSector) {
			for _, h := range cluster.Hosts {
				s = append(s, slabs.PinnedSector{Root: frand.Entropy256(), HostKey: h.PublicKey()})
			}
			return s
		}(),
	})
	if err != nil {
		t.Fatal(err)
	}
	slabID := slabIDs[0]

	// assert 1 slab
	stats, err = adminClient.StatsSectors(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if stats.Slabs != 1 {
		t.Fatalf("expected 1 slab, got %d", stats.Slabs)
	}

	// unpin the slab
	if err := indexer.App.UnpinSlab(context.Background(), account, slabID); err != nil {
		t.Fatal(err)
	}

	// the slab is removed by the background slab-prune loop, not synchronously by
	// UnpinSlab, so poll until it's pruned
	var pruned bool
	for range 50 {
		stats, err = adminClient.StatsSectors(context.Background())
		if err != nil {
			t.Fatal(err)
		} else if stats.Slabs == 0 {
			pruned = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !pruned {
		t.Fatalf("expected no slabs, got %d", stats.Slabs)
	}
}

func TestObjectStatsAPI(t *testing.T) {
	cluster := testutils.NewCluster(t, testutils.WithHosts(1))
	indexer := cluster.Indexer
	adminClient := indexer.Admin
	store := indexer.Store()

	cluster.WaitForContracts(t)

	// assert no events are waiting for a position
	stats, err := adminClient.StatsObjects(t.Context())
	if err != nil {
		t.Fatal(err)
	} else if stats.UnpublishedEvents != 0 {
		t.Fatalf("expected no unpublished events, got %d", stats.UnpublishedEvents)
	}

	// stall the publisher, otherwise the background loop drains the event
	// before it can be observed
	if _, err := store.Exec(t.Context(), `
		UPDATE global_settings
		SET object_events_last_published = date_trunc('second', NOW()) + INTERVAL '1 hour'`); err != nil {
		t.Fatal(err)
	}

	// pin an object
	account := types.GeneratePrivateKey().PublicKey()
	store.AddTestAccount(t, account)
	acc := proto.Account(account)
	slab := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: cluster.Hosts[0].PublicKey(),
		}},
	}
	if _, err := store.PinSlabs(acc, time.Time{}, slab); err != nil {
		t.Fatal(err)
	}
	obj := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		Slabs:                []slabs.SlabSlice{slab.Slice(0, 100)},
		DataSignature:        types.Signature(frand.Bytes(64)),
		MetadataSignature:    types.Signature(frand.Bytes(64)),
	}
	if err := store.PinObject(acc, obj.PinRequest()); err != nil {
		t.Fatal(err)
	}

	stats, err = adminClient.StatsObjects(t.Context())
	if err != nil {
		t.Fatal(err)
	} else if stats.UnpublishedEvents != 1 {
		t.Fatalf("expected 1 unpublished event, got %d", stats.UnpublishedEvents)
	}

	// let the publisher give the event its position
	if _, err := store.Exec(t.Context(), `UPDATE global_settings SET object_events_last_published = '-infinity'`); err != nil {
		t.Fatal(err)
	}
	if err := store.PublishObjectEvents(); err != nil {
		t.Fatal(err)
	}

	stats, err = adminClient.StatsObjects(t.Context())
	if err != nil {
		t.Fatal(err)
	} else if stats.UnpublishedEvents != 0 {
		t.Fatalf("expected no unpublished events after publishing, got %d", stats.UnpublishedEvents)
	}
}

func TestAccountStatsAPI(t *testing.T) {
	// create cluster with three hosts
	logger := newTestLogger(false)
	cluster := testutils.NewCluster(t, testutils.WithHosts(3), testutils.WithLogger(logger))
	indexer := cluster.Indexer
	adminClient := indexer.Admin

	account1 := types.GeneratePrivateKey().PublicKey()
	indexer.Store().AddTestAccount(t, account1)

	if stats, err := adminClient.StatsAccounts(t.Context()); err != nil {
		t.Fatal(err)
	} else if stats.Registered != 1 {
		t.Fatalf("expected 1 registered accounts, got %d", stats.Registered)
	}

	account2 := types.GeneratePrivateKey().PublicKey()
	indexer.Store().AddTestAccount(t, account2)

	if stats, err := adminClient.StatsAccounts(t.Context()); err != nil {
		t.Fatal(err)
	} else if stats.Registered != 2 {
		t.Fatalf("expected 2 registered accounts, got %d", stats.Registered)
	}

	if err := indexer.Store().DeleteAccount(proto.Account(account1)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)

	if stats, err := adminClient.StatsAccounts(t.Context()); err != nil {
		t.Fatal(err)
	} else if stats.Registered != 1 {
		t.Fatalf("expected 1 registered accounts, got %d", stats.Registered)
	}

	appID := types.Hash256{1}
	connectKey, err := adminClient.AddAppConnectKey(t.Context(), accounts.AppConnectKeyRequest{
		Description: "app stats test key",
		Quota:       "default",
	})
	if err != nil {
		t.Fatal(err)
	}
	appAccount := types.GeneratePrivateKey().PublicKey()
	if err := indexer.Store().RegisterAppKey(connectKey.Key, appAccount, accounts.AppMeta{ID: appID}); err != nil {
		t.Fatal(err)
	}

	apps, err := adminClient.StatsApps(t.Context(), 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, s := range apps {
		if s.AppID == appID {
			found = true
			if s.Accounts != 1 {
				t.Fatalf("expected 1 app account, got %d", s.Accounts)
			} else if s.Active != 1 {
				t.Fatalf("expected 1 active app account, got %d", s.Active)
			}
		}
	}
	if !found {
		t.Fatalf("expected app %s in stats response", appID)
	}
}

func TestPruneSlabs(t *testing.T) {
	cluster := testutils.NewCluster(t, testutils.WithHosts(1))
	indexer := cluster.Indexer
	adminClient := indexer.Admin
	store := indexer.Store()

	cluster.WaitForContracts(t)

	hk := cluster.Hosts[0].PublicKey()

	// create an account
	account := types.GeneratePrivateKey().PublicKey()
	store.AddTestAccount(t, account)
	acc := proto.Account(account)

	// pin two slabs
	slab1 := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	slab2 := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	if _, err := store.PinSlabs(acc, time.Time{}, slab1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PinSlabs(acc, time.Time{}, slab2); err != nil {
		t.Fatal(err)
	}

	// create an object that references only slab1
	obj := slabs.SealedObject{
		EncryptedDataKey:     frand.Bytes(72),
		EncryptedMetadataKey: frand.Bytes(72),
		Slabs: []slabs.SlabSlice{
			slab1.Slice(0, 100),
		},
		DataSignature:     types.Signature(frand.Bytes(64)),
		MetadataSignature: types.Signature(frand.Bytes(64)),
	}
	if err := store.PinObject(acc, obj.PinRequest()); err != nil {
		t.Fatal(err)
	}

	// verify both slabs exist
	slabIDs, err := store.SlabIDs(acc, 0, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	} else if len(slabIDs) != 2 {
		t.Fatalf("expected 2 slabs, got %d", len(slabIDs))
	}

	// prune slabs via admin API (use a future cutoff to cover the just-pinned slabs)
	if err := adminClient.PruneSlabs(context.Background(), account, api.WithBefore(time.Now().Add(time.Hour))); err != nil {
		t.Fatal(err)
	}

	// verify only slab1 (referenced by object) remains
	slabIDs, err = store.SlabIDs(acc, 0, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	} else if len(slabIDs) != 1 {
		t.Fatalf("expected 1 slab after prune, got %d", len(slabIDs))
	} else if slabIDs[0] != slab1.Digest() {
		t.Fatal("expected slab1 to remain")
	}

	// now verify the cutoff: pin two more orphaned slabs, backdate one to look
	// like it was pinned an hour ago, then prune with a cutoff of 30 min ago.
	// Only the backdated slab should be pruned.
	slabOld := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	slabNew := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	if _, err := store.PinSlabs(acc, time.Time{}, slabOld, slabNew); err != nil {
		t.Fatal(err)
	}

	// backdate slabOld's pinned_at directly in the db (postgres NOW() isn't
	// controlled by the Go test clock, so we can't actually sleep for an hour)
	oldDigest := slabOld.Digest()
	if _, err := store.Exec(t.Context(), `UPDATE slabs SET pinned_at = NOW() - INTERVAL '1 hour' WHERE digest = $1`, oldDigest[:]); err != nil {
		t.Fatal(err)
	}

	// prune with cutoff = 30 min ago: slabOld is eligible, slabNew is not
	if err := adminClient.PruneSlabs(t.Context(), account, api.WithBefore(time.Now().Add(-30*time.Minute))); err != nil {
		t.Fatal(err)
	}

	slabIDs, err = store.SlabIDs(acc, 0, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	} else if len(slabIDs) != 2 {
		t.Fatalf("expected 2 slabs after cutoff prune, got %d", len(slabIDs))
	}
	remaining := map[slabs.SlabID]bool{slabIDs[0]: true, slabIDs[1]: true}
	if !remaining[slab1.Digest()] {
		t.Fatal("expected slab1 to remain")
	} else if !remaining[slabNew.Digest()] {
		t.Fatal("expected slabNew to remain (pinned after cutoff)")
	} else if remaining[slabOld.Digest()] {
		t.Fatal("expected slabOld to be pruned (pinned before cutoff)")
	}
}

func TestDeleteSlab(t *testing.T) {
	cluster := testutils.NewCluster(t, testutils.WithHosts(1))
	indexer := cluster.Indexer
	adminClient := indexer.Admin
	store := indexer.Store()

	cluster.WaitForContracts(t)

	hk := cluster.Hosts[0].PublicKey()

	// create two accounts
	pk1 := types.GeneratePrivateKey().PublicKey()
	pk2 := types.GeneratePrivateKey().PublicKey()
	store.AddTestAccount(t, pk1)
	store.AddTestAccount(t, pk2)
	acc1 := proto.Account(pk1)
	acc2 := proto.Account(pk2)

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

	// helper to create and pin an object
	pinObject := func(acc proto.Account, ss []slabs.SlabSlice) slabs.SealedObject {
		t.Helper()
		obj := slabs.SealedObject{
			EncryptedDataKey:     frand.Bytes(72),
			EncryptedMetadataKey: frand.Bytes(72),
			Slabs:                ss,
			DataSignature:        types.Signature(frand.Bytes(64)),
			MetadataSignature:    types.Signature(frand.Bytes(64)),
		}
		if err := store.PinObject(acc, obj.PinRequest()); err != nil {
			t.Fatal(err)
		}
		return obj
	}

	// create objects: shared slab on acc1 and acc2, slab2 only on acc1
	sharedObj1 := pinObject(acc1, []slabs.SlabSlice{sharedSlab.Slice(0, 100)})
	sharedObj2 := pinObject(acc2, []slabs.SlabSlice{sharedSlab.Slice(0, 100)})
	unrelatedObj := pinObject(acc1, []slabs.SlabSlice{slab2.Slice(0, 100)})

	spaceKey := types.GeneratePrivateKey()
	spaceReq := spaces.AddSpaceRequest{Key: spaceKey.PublicKey(), EncryptedKey: frand.Bytes(72)}
	spaceReq.Sign(spaceKey, acc1)
	if err := store.AddSpace(acc1, spaceReq); err != nil {
		t.Fatal(err)
	}
	spaceOnlyObj := sharedObj1
	spaceOnlyObj.Slabs = []slabs.SlabSlice{sharedSlab.Slice(100, 100)}
	for _, obj := range []slabs.SealedObject{sharedObj1, spaceOnlyObj, unrelatedObj} {
		if err := store.PinSpaceObject(acc1, spaceKey.PublicKey(), obj.PinRequest()); err != nil {
			t.Fatal(err)
		}
	}
	if objectAccounts, err := adminClient.ObjectAccounts(t.Context(), spaceOnlyObj.ID()); err != nil {
		t.Fatal(err)
	} else if len(objectAccounts) != 1 || objectAccounts[0].AccountKey != acc1 || objectAccounts[0].SpaceKey != spaceKey.PublicKey() {
		t.Fatalf("unexpected space object accounts: %+v", objectAccounts)
	}

	// delete the shared slab's objects via debug endpoint
	if err := adminClient.DeleteSlab(t.Context(), sharedSlab.Digest()); err != nil {
		t.Fatal(err)
	}

	// verify objects referencing the shared slab are gone
	if _, err := store.Object(acc1, sharedObj1.ID()); !errors.Is(err, slabs.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound, got %v", err)
	}
	if _, err := store.Object(acc2, sharedObj2.ID()); !errors.Is(err, slabs.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound, got %v", err)
	}
	for _, obj := range []slabs.SealedObject{sharedObj1, spaceOnlyObj} {
		if _, err := store.SpaceObject(acc1, spaceKey.PublicKey(), obj.ID()); !errors.Is(err, slabs.ErrObjectNotFound) {
			t.Fatalf("expected space object to be deleted, got %v", err)
		}
	}

	// verify the unrelated object on acc1 still exists
	if _, err := store.Object(acc1, unrelatedObj.ID()); err != nil {
		t.Fatalf("expected unrelated object to still exist: %v", err)
	}
	if _, err := store.SpaceObject(acc1, spaceKey.PublicKey(), unrelatedObj.ID()); err != nil {
		t.Fatalf("expected unrelated space object to still exist: %v", err)
	}
}

func TestDeleteSlabDeletedSpaceOwner(t *testing.T) {
	cluster := testutils.NewCluster(t, testutils.WithHosts(1))
	store := cluster.Indexer.Store()
	cluster.WaitForContracts(t)
	owner, other := proto.Account(types.GeneratePrivateKey().PublicKey()), proto.Account(types.GeneratePrivateKey().PublicKey())
	store.AddTestAccount(t, types.PublicKey(owner))
	store.AddTestAccount(t, types.PublicKey(other))
	params := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors:       []slabs.PinnedSector{{Root: frand.Entropy256(), HostKey: cluster.Hosts[0].PublicKey()}},
	}
	for _, account := range []proto.Account{owner, other} {
		if _, err := store.PinSlabs(account, time.Time{}, params); err != nil {
			t.Fatal(err)
		}
	}
	spaceKey := types.GeneratePrivateKey()
	req := spaces.AddSpaceRequest{Key: spaceKey.PublicKey(), EncryptedKey: frand.Bytes(72)}
	req.Sign(spaceKey, owner)
	if err := store.AddSpace(owner, req); err != nil {
		t.Fatal(err)
	}
	obj := slabs.SealedObject{
		EncryptedDataKey:  frand.Bytes(72),
		Slabs:             []slabs.SlabSlice{params.Slice(0, 100)},
		DataSignature:     types.Signature(frand.Bytes(64)),
		MetadataSignature: types.Signature(frand.Bytes(64)),
	}
	if err := store.PinSpaceObject(owner, spaceKey.PublicKey(), obj.PinRequest()); err != nil {
		t.Fatal(err)
	} else if err := store.PinObject(other, obj.PinRequest()); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteAccount(owner); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteSpaceObject(owner, spaceKey.PublicKey(), obj.ID()); !errors.Is(err, accounts.ErrNotFound) {
		t.Fatalf("expected member deletion to reject deleted owner, got %v", err)
	} else if err := cluster.Indexer.Admin.DeleteSlab(t.Context(), params.Digest()); err != nil {
		t.Fatal(err)
	} else if objects, err := store.ObjectsForSlab(params.Digest()); err != nil || len(objects) != 0 {
		t.Fatalf("expected all slab objects to be deleted, got %+v, %v", objects, err)
	} else if _, err := store.ObjectAccounts(obj.ID(), 0, 10); !errors.Is(err, slabs.ErrObjectNotFound) {
		t.Fatalf("expected object pins to be deleted, got %v", err)
	}
}

func TestPruneAccounts(t *testing.T) {
	cluster := testutils.NewCluster(t, testutils.WithHosts(1))
	indexer := cluster.Indexer
	adminClient := indexer.Admin
	store := indexer.Store()

	cluster.WaitForContracts(t)

	hk := cluster.Hosts[0].PublicKey()

	// create two accounts
	pk1 := types.GeneratePrivateKey().PublicKey()
	pk2 := types.GeneratePrivateKey().PublicKey()
	store.AddTestAccount(t, pk1)
	store.AddTestAccount(t, pk2)
	acc1 := proto.Account(pk1)
	acc2 := proto.Account(pk2)

	// pin two slabs on acc1 and one on acc2
	slab1 := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	slab2 := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	slab3 := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     1,
		Sectors: []slabs.PinnedSector{{
			Root:    frand.Entropy256(),
			HostKey: hk,
		}},
	}
	if _, err := store.PinSlabs(acc1, time.Time{}, slab1, slab2); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PinSlabs(acc2, time.Time{}, slab3); err != nil {
		t.Fatal(err)
	}

	// create objects referencing only slab1 and slab3, leaving slab2 orphaned
	pinObject := func(acc proto.Account, ss []slabs.SlabSlice) {
		t.Helper()
		obj := slabs.SealedObject{
			EncryptedDataKey:     frand.Bytes(72),
			EncryptedMetadataKey: frand.Bytes(72),
			Slabs:                ss,
			DataSignature:        types.Signature(frand.Bytes(64)),
			MetadataSignature:    types.Signature(frand.Bytes(64)),
		}
		if err := store.PinObject(acc, obj.PinRequest()); err != nil {
			t.Fatal(err)
		}
	}
	pinObject(acc1, []slabs.SlabSlice{slab1.Slice(0, 100)})
	pinObject(acc2, []slabs.SlabSlice{slab3.Slice(0, 100)})

	// verify initial state
	slabIDs, err := store.SlabIDs(acc1, 0, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	} else if len(slabIDs) != 2 {
		t.Fatalf("expected 2 slabs for acc1, got %d", len(slabIDs))
	}

	// prune all accounts (use a future cutoff to cover the just-pinned slabs)
	if err := adminClient.PruneAccounts(t.Context(), api.WithBefore(time.Now().Add(time.Hour))); err != nil {
		t.Fatal(err)
	}

	// verify orphaned slab2 was pruned from acc1
	slabIDs, err = store.SlabIDs(acc1, 0, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	} else if len(slabIDs) != 1 {
		t.Fatalf("expected 1 slab for acc1, got %d", len(slabIDs))
	} else if slabIDs[0] != slab1.Digest() {
		t.Fatal("expected slab1 to remain")
	}

	// verify acc2's referenced slab is untouched
	slabIDs, err = store.SlabIDs(acc2, 0, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	} else if len(slabIDs) != 1 {
		t.Fatalf("expected 1 slab for acc2, got %d", len(slabIDs))
	} else if slabIDs[0] != slab3.Digest() {
		t.Fatal("expected slab3 to remain")
	}
}

func TestMigrationBatchEmpty(t *testing.T) {
	c := testutils.NewConsensusNode(t, zap.NewNop())
	indexer := testutils.NewIndexer(t, c, zap.NewNop())
	adminClient := indexer.Admin

	// no unhealthy slabs on a fresh indexer
	resp, err := adminClient.MigrationBatch(t.Context(), 0, 100)
	if err != nil {
		t.Fatal(err)
	} else if len(resp.Slabs) != 0 {
		t.Fatalf("expected no slabs, got %d", len(resp.Slabs))
	} else if resp.NextCursor != 0 {
		t.Fatalf("expected cursor 0, got %d", resp.NextCursor)
	}

	// reporting an empty set of results is a no-op
	if err := adminClient.ApplyMigrationResults(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
}

// newTestLogger creates a console logger used for testing.
func newTestLogger(enable bool) *zap.Logger {
	if !enable {
		return zap.NewNop()
	}
	config := zap.NewProductionEncoderConfig()
	config.EncodeTime = zapcore.RFC3339TimeEncoder
	config.EncodeLevel = zapcore.CapitalColorLevelEncoder
	config.StacktraceKey = ""
	consoleEncoder := zapcore.NewConsoleEncoder(config)

	return zap.New(
		zapcore.NewCore(consoleEncoder, zapcore.AddSync(os.Stdout), zap.DebugLevel),
		zap.AddCaller(),
		zap.AddStacktrace(zap.DebugLevel),
	)
}
