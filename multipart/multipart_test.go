package multipart

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"go.sia.tech/core/types"
	"go.sia.tech/indexd/slabs"
)

func TestAppendSlabSizeLimit(t *testing.T) {
	sk := types.GeneratePrivateKey()
	for _, tt := range []struct {
		name string
		size uint64
	}{
		{"below", slabs.MaxObjectSize - 2},
		{"at", slabs.MaxObjectSize - 1},
		{"above", slabs.MaxObjectSize},
		{"overflow", math.MaxUint64},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := Upload{Size: tt.size}
			m.Sign(sk)
			before := m
			req, err := m.AppendSlab(sk, slabs.SlabSlice{Length: 1})
			if tt.size >= slabs.MaxObjectSize {
				if !errors.Is(err, slabs.ErrObjectSizeLimitExceeded) {
					t.Fatalf("expected object size limit error, got %v", err)
				} else if !reflect.DeepEqual(m, before) || !reflect.DeepEqual(req, PutMultipartPartRequest{}) {
					t.Fatal("rejected append changed the upload or returned a request")
				}
			} else if err != nil {
				t.Fatal(err)
			} else if m.Size != tt.size+1 || m.Accumulator.Slabs != 1 || !m.VerifySignature(sk.PublicKey()) {
				t.Fatal("append did not update the upload correctly")
			}
		})
	}
}

func TestReplaceSlabSizeLimit(t *testing.T) {
	sk := types.GeneratePrivateKey()
	existing := slabs.ObjectSlab{ID: slabs.SlabID{1}, Length: 2}
	for _, tt := range []struct {
		name   string
		size   uint64
		length uint32
	}{
		{"below", slabs.MaxObjectSize - 1, 2},
		{"at", slabs.MaxObjectSize - 1, 3},
		{"above", slabs.MaxObjectSize, 3},
		{"shrink", slabs.MaxObjectSize, 1},
		{"overflow", math.MaxUint64, 3},
		{"underflow", 1, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := Upload{Size: tt.size}
			if err := m.Accumulator.AddSlab(existing); err != nil {
				t.Fatal(err)
			}
			m.Sign(sk)
			before := m
			replacement := slabs.SlabSlice{Length: tt.length}
			req, err := m.ReplaceSlab(sk, existing, replacement)
			if tt.name == "above" || tt.name == "overflow" || tt.name == "underflow" {
				if err == nil {
					t.Fatal("expected replacement to fail")
				} else if tt.name != "underflow" && !errors.Is(err, slabs.ErrObjectSizeLimitExceeded) {
					t.Fatalf("expected object size limit error, got %v", err)
				} else if !reflect.DeepEqual(m, before) || !reflect.DeepEqual(req, PutMultipartPartRequest{}) {
					t.Fatal("rejected replacement changed the upload or returned a request")
				}
			} else if err != nil {
				t.Fatal(err)
			} else if m.Size != tt.size-2+uint64(tt.length) || m.Accumulator.Slabs != 1 || !m.VerifySignature(sk.PublicKey()) {
				t.Fatal("replacement did not update the upload correctly")
			}
		})
	}
}
