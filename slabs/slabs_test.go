package slabs_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/slabs"
	"lukechampine.com/frand"
)

func TestSlabPinParamsValidate(t *testing.T) {
	params := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     10,
		Sectors: func() (s []slabs.PinnedSector) {
			for range 30 {
				s = append(s, slabs.PinnedSector{
					Root:    frand.Entropy256(),
					HostKey: frand.Entropy256(),
				})
			}
			return s
		}(),
	}
	now := time.Now()
	if err := params.Validate(now); err != nil {
		t.Fatal("unexpected", err)
	}

	// assert the accepted upload time range is inclusive at both bounds
	for _, tc := range []struct {
		name       string
		uploadedAt time.Time
		want       error
	}{
		{"oldest accepted", now.Add(-slabs.MaxSlabUploadAge), nil},
		{"one ns too old", now.Add(-slabs.MaxSlabUploadAge - 1), slabs.ErrSlabUploadTooOld},
		{"furthest ahead accepted", now.Add(slabs.MaxSlabUploadSkew), nil},
		{"one ns too far ahead", now.Add(slabs.MaxSlabUploadSkew + 1), slabs.ErrSlabUploadInFuture},
	} {
		params.Sectors[1].UploadedAt = &tc.uploadedAt
		if err := params.Validate(now); !errors.Is(err, tc.want) {
			t.Fatalf("%s: expected %v, got %v", tc.name, tc.want, err)
		}
	}
	params.Sectors[1].UploadedAt = nil

	// assert empty encryption key is illegal
	params.EncryptionKey = [32]byte{}
	if err := params.Validate(now); err == nil || !strings.Contains(err.Error(), "encryption key is empty") {
		t.Fatal("unexpected", err)
	}

	// assert duplicate host keys are illegal
	params.EncryptionKey = frand.Entropy256()
	params.Sectors[2] = params.Sectors[1]
	if err := params.Validate(now); err == nil || !strings.Contains(err.Error(), "duplicate host key") {
		t.Fatal("unexpected", err)
	}

	// assert a slab with a lost sector skips the host key and upload time
	// checks, so sectors 1 and 2 may share a host
	tooOld := now.Add(-slabs.MaxSlabUploadAge - time.Hour)
	params.Sectors[2].Root = frand.Entropy256()
	params.Sectors[2].UploadedAt = &tooOld
	params.Sectors[3].HostKey = types.PublicKey{}
	if err := params.Validate(now); err != nil {
		t.Fatal("unexpected", err)
	}

	// assert insufficient redundancy is illegal
	params.Sectors = params.Sectors[:10]
	if err := params.Validate(now); err == nil || !strings.Contains(err.Error(), "is too low") {
		t.Fatal("unexpected", err)
	}

	// assert exceeding max total shards is illegal
	params.Sectors = make([]slabs.PinnedSector, slabs.MaxTotalShards+1)
	if err := params.Validate(now); err == nil || !strings.Contains(err.Error(), "exceeds maximum") {
		t.Fatal("unexpected", err)
	}
}

// TestSlabPinParamsDigest is a unit test for the SlabPinParams.Digest method.
func TestSlabPinParamsDigest(t *testing.T) {
	params := slabs.SlabPinParams{
		EncryptionKey: frand.Entropy256(),
		MinShards:     10,
		Sectors: []slabs.PinnedSector{
			{
				Root:    frand.Entropy256(),
				HostKey: frand.Entropy256(),
			},
			{
				Root:    frand.Entropy256(),
				HostKey: frand.Entropy256(),
			},
		},
	}

	hasher := types.NewHasher()
	hasher.E.WriteUint64(uint64(params.MinShards))
	hasher.E.Write(params.EncryptionKey[:])
	for _, sector := range params.Sectors {
		if _, err := hasher.E.Write(sector.Root[:]); err != nil {
			t.Fatal(err)
		}
	}
	expectedID := slabs.SlabID(hasher.Sum())
	slabID := params.Digest()
	if slabID != expectedID {
		t.Fatalf("expected %v, got %v", expectedID, slabID)
	}

	// assert a sector's upload time does not affect the slab ID
	uploadedAt := time.Now()
	params.Sectors[0].UploadedAt = &uploadedAt
	if digest := params.Digest(); digest != slabID {
		t.Fatalf("expected upload time to preserve slab ID %v, got %v", slabID, digest)
	}
}

func TestSlabVersionDigest(t *testing.T) {
	v0 := slabs.SlabPinParams{
		Version:       0,
		EncryptionKey: frand.Entropy256(),
		MinShards:     10,
		Sectors: []slabs.PinnedSector{
			{Root: frand.Entropy256(), HostKey: frand.Entropy256()},
			{Root: frand.Entropy256(), HostKey: frand.Entropy256()},
		},
	}

	v1 := v0
	v1.Version = 1

	if v0.Digest() == v1.Digest() {
		t.Fatal("expected version 1 slab to have a different ID than version 0")
	}
}

func TestSlabPinParamsSize(t *testing.T) {
	params := slabs.SlabPinParams{
		MinShards: 10,
		Sectors: func() (s []slabs.PinnedSector) {
			for range 30 {
				s = append(s, slabs.PinnedSector{
					Root:    frand.Entropy256(),
					HostKey: frand.Entropy256(),
				})
			}
			return s
		}(),
	}

	if params.DataSize() != 10*proto.SectorSize {
		t.Fatalf("expected DataSize %d, got %d", 10*proto.SectorSize, params.DataSize())
	} else if params.Size() != 30*proto.SectorSize {
		t.Fatalf("expected Size %d, got %d", 30*proto.SectorSize, params.Size())
	}
}

func TestValidateECParams(t *testing.T) {
	tests := []struct {
		minShards   int
		totalShards int
		ok          bool
	}{
		{
			minShards:   0,
			totalShards: 6,
			ok:          false,
		},
		{
			minShards:   6,
			totalShards: 0,
			ok:          false,
		},
		{
			minShards:   4,
			totalShards: 2,
			ok:          false,
		},
		{
			minShards:   1,
			totalShards: 3,
			ok:          false,
		},
		{
			minShards:   2,
			totalShards: 6,
			ok:          false,
		},
		{
			minShards:   4,
			totalShards: 8,
			ok:          false,
		},
		{
			minShards:   1,
			totalShards: 10,
			ok:          false, // 10x redundancy is too high
		},
		{
			minShards:   60,
			totalShards: 75,
			ok:          false, // 1.25x redundancy is too low
		},
		{
			minShards:   10,
			totalShards: 30,
			ok:          true,
		},
		{
			minShards:   40,
			totalShards: 80,
			ok:          true,
		},
		{
			minShards:   30,
			totalShards: 60,
			ok:          true,
		},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%d-of-%d", test.minShards, test.totalShards), func(t *testing.T) {
			err := slabs.ValidateECParams(test.minShards, test.totalShards)
			if (err == nil) != test.ok {
				t.Fatalf("expected %v, got %v", test.ok, err == nil)
			}
		})
	}
}
