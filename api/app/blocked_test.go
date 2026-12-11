package app_test

import (
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/indexd/api/admin"
	"go.sia.tech/indexd/client/v2"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/sharing"
	"go.sia.tech/indexd/slabs"
	"go.sia.tech/indexd/testutils"
	"go.uber.org/zap"
	"lukechampine.com/frand"
)

// TestBlockedObjects blocks an object through the admin API and asserts it is
// hidden from every listing and can not be fetched, pinned or shared until it
// is unblocked, and that a preservation hold stops it from being deleted.
func TestBlockedObjects(t *testing.T) {
	ctx := t.Context()

	logger := zap.NewNop()
	cluster := testutils.NewCluster(t, testutils.WithHosts(14), testutils.WithLogger(logger))
	indexer := cluster.Indexer
	appClient, adminClient := indexer.App, indexer.Admin

	hc := client.New(client.NewProvider(hosts.NewHostStore(indexer.Store())), logger)
	defer hc.Close()

	cluster.WaitForContracts(t)

	hostList, err := adminClient.Hosts(ctx)
	if err != nil {
		t.Fatal(err)
	}

	sk, ck := newAccount(t, cluster)

	// pin two objects so hiding one is distinguishable from a broken listing
	pin := func() slabs.SealedObject {
		t.Helper()
		params := uploadRandomSlab(t, hc, sk, hostList)
		if _, err := appClient.PinSlabs(ctx, sk, params); err != nil {
			t.Fatal(err)
		}
		obj := slabs.SealedObject{
			EncryptedDataKey:     frand.Bytes(sharing.EncryptionKeySize),
			EncryptedMetadataKey: frand.Bytes(sharing.EncryptionKeySize),
			Slabs:                []slabs.SlabSlice{params.Slice(0, 256)},
		}
		obj.Sign(sk)
		if err := appClient.PinObject(ctx, sk, obj); err != nil {
			t.Fatal(err)
		}
		return obj
	}
	blockedObj, otherObj := pin(), pin()

	// attach both to a sharing key
	nonce := (sharing.Nonce)(frand.Bytes(32))
	shareKeyPriv := sharing.DeriveSharingKey(sk, nonce)
	shareKey := shareKeyPriv.PublicKey()
	keyReq := sharing.KeyRequest{PublicKey: shareKey, Nonce: nonce, Description: "share"}
	keyReq.Sign(shareKeyPriv)
	if _, err := appClient.AddSharingKey(ctx, sk, keyReq); err != nil {
		t.Fatal(err)
	}
	attach := func(obj slabs.SealedObject) sharing.SharedObjectRequest {
		t.Helper()
		req := sharing.SharedObjectRequest{
			ObjectID:             obj.ID(),
			EncryptedDataKey:     frand.Bytes(sharing.EncryptionKeySize),
			EncryptedMetadataKey: frand.Bytes(sharing.EncryptionKeySize),
		}
		req.Sign(shareKeyPriv)
		if err := appClient.AddSharedObject(ctx, sk, shareKey, req); err != nil {
			t.Fatal(err)
		}
		return req
	}
	blockedReq := attach(blockedObj)
	attach(otherObj)

	// a URL signed before the block must not resolve afterwards
	shareURL, err := appClient.CreateSharedObjectURL(ctx, sk, blockedObj.ID(), frand.Bytes(32), time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := appClient.SharedObject(ctx, shareURL); err != nil {
		t.Fatal(err)
	}

	assertVisible := func(want int) {
		t.Helper()
		publishEvents(t, indexer)
		if events, err := appClient.ListObjects(ctx, sk, slabs.Cursor{}, 100); err != nil {
			t.Fatal(err)
		} else if len(events) != want {
			t.Fatalf("expected %d objects, got %d", want, len(events))
		}
		if withoutSlabs, err := appClient.ListObjectsWithoutSlabs(ctx, sk, slabs.Cursor{}, 100); err != nil {
			t.Fatal(err)
		} else if len(withoutSlabs) != want {
			t.Fatalf("expected %d object events, got %d", want, len(withoutSlabs))
		}
		if objs, err := appClient.SharingKeyObjects(ctx, sk, shareKey); err != nil {
			t.Fatal(err)
		} else if len(objs) != want {
			t.Fatalf("expected %d objects on the sharing key, got %d", want, len(objs))
		}
		if objs, err := appClient.SharedObjects(ctx, shareKeyPriv); err != nil {
			t.Fatal(err)
		} else if len(objs) != want {
			t.Fatalf("expected %d shared objects, got %d", want, len(objs))
		}
		if objs, err := appClient.SharingKeyObjectsWithoutSlabs(ctx, sk, shareKey); err != nil {
			t.Fatal(err)
		} else if len(objs) != want {
			t.Fatalf("expected %d sharing key objects without slabs, got %d", want, len(objs))
		}
		if objs, err := appClient.SharedObjectsWithoutSlabs(ctx, shareKeyPriv); err != nil {
			t.Fatal(err)
		} else if len(objs) != want {
			t.Fatalf("expected %d shared objects without slabs, got %d", want, len(objs))
		}
	}
	assertVisible(2)

	// the sharing key's totals still count every attached object
	stats, err := appClient.SharedStats(ctx, shareKeyPriv)
	if err != nil {
		t.Fatal(err)
	}

	// admins see the same slabs as the owner, blocked or not
	before, err := appClient.ObjectSlabs(ctx, sk, blockedObj.ID(), 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	assertAdminSlabs := func() {
		t.Helper()
		if got, err := adminClient.ObjectSlabs(ctx, blockedObj.ID()); err != nil {
			t.Fatal(err)
		} else if !reflect.DeepEqual(got.Slabs, before) {
			t.Fatalf("expected slabs %+v, got %+v", before, got.Slabs)
		}
	}
	assertAdminSlabs()

	if err := adminClient.ObjectBlocklistAdd(ctx, blockedObj.ID(), admin.ObjectBlocklistRequest{Reason: "dmca-1"}); err != nil {
		t.Fatal(err)
	}
	assertAdminSlabs()

	// the blocked object is hidden everywhere it would be listed
	assertVisible(1)
	if got, err := appClient.SharedStats(ctx, shareKeyPriv); err != nil {
		t.Fatal(err)
	} else if got.ObjectCount != stats.ObjectCount {
		t.Fatalf("expected sharing key stats to be unchanged, got %d objects want %d", got.ObjectCount, stats.ObjectCount)
	}

	if _, err := appClient.Object(ctx, sk, blockedObj.ID()); err == nil {
		t.Fatal("expected error fetching a blocked object")
	} else {
		assertStatus(t, err, http.StatusUnavailableForLegalReasons)
	}
	if _, err := appClient.ObjectSlabs(ctx, sk, blockedObj.ID(), 0, 100); err == nil {
		t.Fatal("expected error fetching a blocked object's slabs")
	} else {
		assertStatus(t, err, http.StatusUnavailableForLegalReasons)
	}
	if _, err := appClient.SharedObjectByID(ctx, shareKeyPriv, blockedObj.ID()); err == nil {
		t.Fatal("expected error fetching a blocked shared object")
	} else {
		assertStatus(t, err, http.StatusUnavailableForLegalReasons)
	}
	if _, err := appClient.SharedObjectSlabs(ctx, shareKeyPriv, blockedObj.ID(), 0, 100); err == nil {
		t.Fatal("expected error fetching a blocked shared object's slabs")
	} else {
		assertStatus(t, err, http.StatusUnavailableForLegalReasons)
	}
	if _, _, err := appClient.SharedObject(ctx, shareURL); err == nil {
		t.Fatal("expected error fetching a blocked object by shared URL")
	} else {
		assertStatus(t, err, http.StatusUnavailableForLegalReasons)
	}

	// the key is derived from the object's slabs, so the same content can not be
	// pinned again by any account
	if err := appClient.PinObject(ctx, sk, blockedObj); err == nil {
		t.Fatal("expected error re-pinning a blocked object")
	} else {
		assertStatus(t, err, http.StatusUnavailableForLegalReasons)
	}
	sk2, _ := newAccount(t, cluster)
	otherAccountObj := blockedObj
	otherAccountObj.Sign(sk2)
	if err := appClient.PinObject(ctx, sk2, otherAccountObj); err == nil {
		t.Fatal("expected error pinning a blocked object from another account")
	} else {
		assertStatus(t, err, http.StatusUnavailableForLegalReasons)
	}

	otherNonce := (sharing.Nonce)(frand.Bytes(32))
	otherKeyPriv := sharing.DeriveSharingKey(sk, otherNonce)
	otherKeyReq := sharing.KeyRequest{PublicKey: otherKeyPriv.PublicKey(), Nonce: otherNonce}
	otherKeyReq.Sign(otherKeyPriv)
	if _, err := appClient.AddSharingKey(ctx, sk, otherKeyReq); err != nil {
		t.Fatal(err)
	}
	reattach := blockedReq
	reattach.Sign(otherKeyPriv)
	if err := appClient.AddSharedObject(ctx, sk, otherKeyPriv.PublicKey(), reattach); err == nil {
		t.Fatal("expected error attaching a blocked object")
	} else {
		assertStatus(t, err, http.StatusUnavailableForLegalReasons)
	}

	if entry, err := adminClient.ObjectBlocklistEntry(ctx, blockedObj.ID()); err != nil {
		t.Fatal(err)
	} else if entry.Key != blockedObj.ID() || entry.Reason != "dmca-1" || entry.PreserveUntil != nil {
		t.Fatalf("unexpected blocklist entry: %+v", entry)
	}
	if list, err := adminClient.ObjectsBlocklist(ctx); err != nil {
		t.Fatal(err)
	} else if len(list) != 1 || list[0].Key != blockedObj.ID() {
		t.Fatalf("unexpected blocklist: %+v", list)
	}
	if _, err := adminClient.ObjectBlocklistEntry(ctx, otherObj.ID()); err == nil {
		t.Fatal("expected error fetching an unblocked object")
	}

	// a blocked object stays pinned, so the account that pinned it can still
	// be traced
	if objectAccounts, err := adminClient.ObjectAccounts(ctx, blockedObj.ID()); err != nil {
		t.Fatal(err)
	} else if len(objectAccounts) != 1 || objectAccounts[0].AccountKey != proto.Account(sk.PublicKey()) || objectAccounts[0].ConnectKey != ck.Key {
		t.Fatalf("unexpected object accounts: %+v", objectAccounts)
	}
	if _, err := adminClient.ObjectAccounts(ctx, frand.Entropy256()); err == nil || !strings.Contains(err.Error(), slabs.ErrObjectNotFound.Error()) {
		t.Fatalf("expected %v, got %v", slabs.ErrObjectNotFound, err)
	}

	if _, err := adminClient.ObjectSlabs(ctx, frand.Entropy256()); err == nil || !strings.Contains(err.Error(), slabs.ErrObjectNotFound.Error()) {
		t.Fatalf("expected %v, got %v", slabs.ErrObjectNotFound, err)
	}

	// unblocking restores access
	if err := adminClient.ObjectBlocklistRemove(ctx, blockedObj.ID()); err != nil {
		t.Fatal(err)
	}
	assertVisible(2)
	if got, err := appClient.Object(ctx, sk, blockedObj.ID()); err != nil {
		t.Fatal(err)
	} else if got.ID() != blockedObj.ID() {
		t.Fatalf("expected object %v, got %v", blockedObj.ID(), got.ID())
	} else if page, err := appClient.ObjectSlabs(ctx, sk, blockedObj.ID(), 0, 100); err != nil {
		t.Fatal(err)
	} else if slabs.ObjectID(page) != blockedObj.ID() {
		t.Fatalf("expected the object's slabs, got %+v", page)
	}
	if page, err := appClient.SharedObjectSlabs(ctx, shareKeyPriv, blockedObj.ID(), 0, 100); err != nil {
		t.Fatal(err)
	} else if slabs.ObjectID(page) != blockedObj.ID() {
		t.Fatalf("expected the shared object's slabs, got %+v", page)
	}
	if _, _, err := appClient.SharedObject(ctx, shareURL); err != nil {
		t.Fatal(err)
	}

	// DELETE is idempotent, so unblocking an unblocked object is a no-op
	if err := adminClient.ObjectBlocklistRemove(ctx, blockedObj.ID()); err != nil {
		t.Fatalf("expected unblocking an unblocked object to be a no-op, got %v", err)
	}

	// a preservation hold stops deletion until the object is unblocked
	preserveUntil := time.Now().Add(time.Hour).Truncate(time.Second)
	if err := adminClient.ObjectBlocklistAdd(ctx, blockedObj.ID(), admin.ObjectBlocklistRequest{Reason: "csam-1", PreserveUntil: &preserveUntil}); err != nil {
		t.Fatal(err)
	} else if entry, err := adminClient.ObjectBlocklistEntry(ctx, blockedObj.ID()); err != nil {
		t.Fatal(err)
	} else if entry.PreserveUntil == nil || !entry.PreserveUntil.Equal(preserveUntil) {
		t.Fatalf("expected hold until %v, got %+v", preserveUntil, entry)
	} else if list, err := adminClient.ObjectsBlocklist(ctx); err != nil {
		t.Fatal(err)
	} else if len(list) != 1 || list[0].PreserveUntil == nil || !list[0].PreserveUntil.Equal(preserveUntil) {
		t.Fatalf("unexpected blocklist: %+v", list)
	}
	if err := appClient.DeleteObject(ctx, sk, blockedObj.ID()); err == nil {
		t.Fatal("expected error deleting a held object")
	} else {
		assertStatus(t, err, http.StatusUnavailableForLegalReasons)
	}
	if err := adminClient.ObjectBlocklistRemove(ctx, blockedObj.ID()); err != nil {
		t.Fatal(err)
	} else if err := appClient.DeleteObject(ctx, sk, blockedObj.ID()); err != nil {
		t.Fatal(err)
	}
}
