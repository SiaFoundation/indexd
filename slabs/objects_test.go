package slabs

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"go.sia.tech/core/types"
	"lukechampine.com/frand"
)

func TestObjectEquivalency(t *testing.T) {
	sk := types.GeneratePrivateKey()
	so := SealedObject{
		EncryptedDataKey: frand.Bytes(32 + 16),
		Slabs: func() []SlabSlice {
			slabs := make([]SlabSlice, 30)
			for i := range slabs {
				slabs[i] = SlabSlice{
					EncryptionKey: frand.Entropy256(),
					MinShards:     10,
					Sectors: func() []PinnedSector {
						sectors := make([]PinnedSector, 30)
						for j := range sectors {
							sectors[j] = PinnedSector{
								Root:    frand.Entropy256(),
								HostKey: frand.Entropy256(),
							}
						}
						return sectors
					}(),
					Offset: uint32(frand.Uint64n(math.MaxUint32)),
					Length: uint32(frand.Uint64n(math.MaxUint32)),
				}
			}
			return slabs
		}(),
		EncryptedMetadataKey: frand.Bytes(32 + 16),
		EncryptedMetadata:    frand.Bytes(32),
		CreatedAt:            time.Now(),
		UpdatedAt:            time.Now(),
	}
	so.Sign(sk)

	pr := so.PinRequest()
	if pr.ID != so.ID() {
		t.Fatalf("unexpected ID: got %v, want %v", pr.ID, so.ID())
	} else if pr.DataSigHash() != so.DataSigHash() {
		t.Fatalf("unexpected data sig hash: got %v, want %v", pr.DataSigHash(), so.DataSigHash())
	} else if pr.MetaSigHash() != so.MetaSigHash() {
		t.Fatalf("unexpected metadata sig hash: got %v, want %v", pr.MetaSigHash(), so.MetaSigHash())
	} else if err := pr.VerifySignatures(sk.PublicKey()); err != nil {
		t.Fatalf("unexpected error verifying signatures: %v", err)
	}
}

func TestSealedObjectSize(t *testing.T) {
	tests := []struct {
		slices []SlabSlice
		size   uint64
	}{
		{slices: nil, size: 0},
		{slices: []SlabSlice{{Length: 100}}, size: 100},
		{slices: []SlabSlice{{Offset: 10, Length: 100}, {Length: 50}}, size: 150},
		// slice lengths are summed as uint64 so they can't overflow
		{slices: []SlabSlice{{Length: math.MaxUint32}, {Length: math.MaxUint32}}, size: 2 * math.MaxUint32},
	}
	for _, test := range tests {
		so := SealedObject{Slabs: test.slices}
		pr := so.PinRequest()
		withoutSlabs := so.WithoutSlabs()
		if so.Size() != test.size {
			t.Fatalf("expected size %d, got %d", test.size, so.Size())
		} else if pr.Size() != test.size {
			t.Fatalf("expected pin request size %d, got %d", test.size, pr.Size())
		} else if withoutSlabs.Size != test.size {
			t.Fatalf("expected size without slabs %d, got %d", test.size, withoutSlabs.Size)
		} else if got := withoutSlabs.WithSlabs(test.slices).Size(); got != test.size {
			t.Fatalf("expected reassembled size %d, got %d", test.size, got)
		}
	}
}

func TestPinObjectRequestValidateSize(t *testing.T) {
	sk := types.GeneratePrivateKey()
	for _, tt := range []struct {
		name string
		size uint64
	}{
		{"below", MaxObjectSize - 1},
		{"at", MaxObjectSize},
		{"above", MaxObjectSize + 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := PinObjectRequest{EncryptedDataKey: make([]byte, EncryptionKeySize)}
			for remaining := tt.size; remaining > 0; {
				slab := ObjectSlab{Length: uint32(min(remaining, math.MaxInt32))}
				binary.LittleEndian.PutUint64(slab.ID[:], uint64(len(req.Slabs)+1))
				req.Slabs = append(req.Slabs, slab)
				remaining -= uint64(slab.Length)
			}
			req.ID = v2PinnedObjectID(slices.Values(req.Slabs))
			req.Sign(sk)
			err := req.Validate(sk.PublicKey())
			if tt.size > MaxObjectSize {
				if !errors.Is(err, ErrObjectSizeLimitExceeded) || !errors.Is(err, ErrInvalidObjectRequest) {
					t.Fatalf("expected object size limit error, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPinObjectRequestValidateIntegerBounds(t *testing.T) {
	sk := types.GeneratePrivateKey()
	req := PinObjectRequest{
		EncryptedDataKey: frand.Bytes(72),
		Slabs:            []ObjectSlab{{ID: SlabID{1}, Offset: math.MaxInt32, Length: math.MaxInt32}},
	}
	req.ID = pinnedObjectID(slices.Values(req.Slabs))
	req.DataSignature = sk.SignHash(req.DataSigHash())
	req.MetadataSignature = sk.SignHash(req.MetaSigHash())
	if err := req.Validate(sk.PublicKey()); err != nil {
		t.Fatal(err)
	}
}

func TestPinObjectRequestValidateDuplicateSlabs(t *testing.T) {
	sk := types.GeneratePrivateKey()
	req := PinObjectRequest{
		EncryptedDataKey: frand.Bytes(72),
		Slabs:            []ObjectSlab{{ID: SlabID{1}, Length: 1}, {ID: SlabID{1}, Offset: 1, Length: 1}},
	}
	req.ID = pinnedObjectID(slices.Values(req.Slabs))
	req.DataSignature = sk.SignHash(req.DataSigHash())
	req.MetadataSignature = sk.SignHash(req.MetaSigHash())
	if err := req.Validate(sk.PublicKey()); !errors.Is(err, ErrObjectDuplicateSlab) {
		t.Fatalf("expected %v, got %v", ErrObjectDuplicateSlab, err)
	}
}

func TestPinObjectRequestValidateOpaqueFields(t *testing.T) {
	sk := types.GeneratePrivateKey()
	obj := SealedObject{
		EncryptedMetadata: []byte("opaque metadata"),
		Slabs:             []SlabSlice{{EncryptionKey: frand.Entropy256(), MinShards: 1, Length: 1}},
	}
	req := obj.PinRequest()
	for _, tt := range []struct {
		dataKeySize, metadataKeySize int
		valid                        bool
	}{
		{72, 0, true},
		{72, 72, true},
		{0, 0, false},
		{71, 0, false},
		{73, 0, false},
		{72, 71, false},
		{72, 73, false},
	} {
		req.EncryptedDataKey = frand.Bytes(tt.dataKeySize)
		req.EncryptedMetadataKey = frand.Bytes(tt.metadataKeySize)
		req.DataSignature = sk.SignHash(req.DataSigHash())
		req.MetadataSignature = sk.SignHash(req.MetaSigHash())
		err := req.Validate(sk.PublicKey())
		if tt.valid && err != nil || !tt.valid && !errors.Is(err, ErrInvalidObjectRequest) {
			t.Fatalf("key lengths %d/%d: valid=%v, got %v", tt.dataKeySize, tt.metadataKeySize, tt.valid, err)
		}
	}
}
