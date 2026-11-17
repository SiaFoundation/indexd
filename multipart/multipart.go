package multipart

import (
	"errors"

	"go.sia.tech/core/types"

	"go.sia.tech/indexd/slabs"
)

type (
	// CreateMultipartUploadRequest creates a new multipart upload
	CreateMultipartUploadRequest struct {
		ID types.Hash256 // random identifier

		EncryptedDataKey     []byte
		EncryptedMetadata    []byte
		EncryptedMetadataKey []byte

		// signs (id | empty accumulator | size 0 | encrypted data key | encrypted metadata | encrypted metadata key)
		Signature types.Signature
	}

	// PutMultipartPartRequest appends a new slab or replaces the last slab in the multipart upload.
	PutMultipartPartRequest struct {
		ID types.Hash256 // random identifier

		Slab  slabs.SlabSlice
		Slabs uint64 // determines if the slab is appended or replaces the last slab

		// signs (id | accumulator | size | encrypted data key | encrypted metadata | encrypted metadata key)
		Signature types.Signature
	}

	// FinalizeMultipartUploadRequest finalizes and pins the resulting object to the account or space
	FinalizeMultipartUploadRequest struct {
		ID types.Hash256 // random identifier

		ObjectID slabs.ObjectID // the expected object ID

		// equivalent to the sealed object signatures
		DataSignature     types.Signature
		MetadataSignature types.Signature
	}

	// Upload is an ongoing multipart upload
	Upload struct {
		ID types.Hash256 // random identifier

		Accumulator          slabs.ObjectAccumulator
		Size                 uint64
		EncryptedDataKey     []byte
		EncryptedMetadata    []byte
		EncryptedMetadataKey []byte

		Signature types.Signature // attests to the above fields

		Finalized bool
	}
)

// SigHash computes the sig hash of a multipart upload
func (m *Upload) SigHash() types.Hash256 {
	h := types.NewHasher()
	h.WriteDistinguisher("indexd/multipart/v1")
	m.ID.EncodeTo(h.E)
	m.Accumulator.EncodeTo(h.E)
	h.E.WriteUint64(m.Size)
	h.E.WriteBytes(m.EncryptedDataKey)
	h.E.WriteBytes(m.EncryptedMetadata)
	h.E.WriteBytes(m.EncryptedMetadataKey)
	return h.Sum()
}

// Sign signs a multipart upload
func (m *Upload) Sign(pk types.PrivateKey) {
	sigHash := m.SigHash()
	m.Signature = pk.SignHash(sigHash)
}

// VerifySignature verifies the signature of a multipart upload
func (m *Upload) VerifySignature(pk types.PublicKey) bool {
	sigHash := m.SigHash()
	return pk.VerifyHash(sigHash, m.Signature)
}

// AppendSlab appends a new slab to the multipart and updates its signatures
//
// Returns the signed request for the server
func (m *Upload) AppendSlab(pk types.PrivateKey, newSlab slabs.SlabSlice) (PutMultipartPartRequest, error) {
	if m.Finalized {
		return PutMultipartPartRequest{}, errors.New("cannot change finalized upload")
	} else if m.Size > slabs.MaxObjectSize || uint64(newSlab.Length) > slabs.MaxObjectSize-m.Size {
		return PutMultipartPartRequest{}, slabs.ErrObjectSizeLimitExceeded
	}
	err := m.Accumulator.AddSlab(slabs.ObjectSlab{
		ID:     newSlab.Digest(),
		Offset: newSlab.Offset,
		Length: newSlab.Length,
	})
	if err != nil {
		return PutMultipartPartRequest{}, err
	}
	m.Size += uint64(newSlab.Length)
	m.Sign(pk)
	return PutMultipartPartRequest{
		ID:        m.ID,
		Slab:      newSlab,
		Slabs:     m.Accumulator.Slabs,
		Signature: m.Signature,
	}, nil
}

// ReplaceSlab replaces the last slab of a multipart upload and updates its signatures
//
// Returns the signed request for the server
func (m *Upload) ReplaceSlab(pk types.PrivateKey, existingSlab slabs.ObjectSlab, newSlab slabs.SlabSlice) (PutMultipartPartRequest, error) {
	if m.Finalized {
		return PutMultipartPartRequest{}, errors.New("cannot change finalized upload")
	} else if m.Size < uint64(existingSlab.Length) {
		return PutMultipartPartRequest{}, errors.New("existing slab length exceeds upload size")
	}
	size := m.Size - uint64(existingSlab.Length)
	if size > slabs.MaxObjectSize || uint64(newSlab.Length) > slabs.MaxObjectSize-size {
		return PutMultipartPartRequest{}, slabs.ErrObjectSizeLimitExceeded
	}
	err := m.Accumulator.ReplaceSlab(existingSlab, slabs.ObjectSlab{
		ID:     newSlab.Digest(),
		Offset: newSlab.Offset,
		Length: newSlab.Length,
	})
	if err != nil {
		return PutMultipartPartRequest{}, err
	}
	m.Size = size + uint64(newSlab.Length)
	m.Sign(pk)
	return PutMultipartPartRequest{
		ID:        m.ID,
		Slab:      newSlab,
		Slabs:     m.Accumulator.Slabs,
		Signature: m.Signature,
	}, nil
}

// Finalize finalizes a multipart upload
//
// Returns the request with the resulting sealed object signatures
func (m *Upload) Finalize(pk types.PrivateKey) FinalizeMultipartUploadRequest {
	objectID := m.Accumulator.ID()
	dataSignature := pk.SignHash(objectID.DataSigHash(m.EncryptedDataKey))
	metadataSignature := pk.SignHash(objectID.MetaSigHash(m.EncryptedMetadataKey, m.EncryptedMetadata))
	m.Finalized = true
	return FinalizeMultipartUploadRequest{
		ID:       m.ID,
		ObjectID: objectID,

		DataSignature:     dataSignature,
		MetadataSignature: metadataSignature,
	}
}
