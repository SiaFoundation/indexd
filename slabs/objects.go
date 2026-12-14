package slabs

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
)

type (
	// A SealedObject is an object that has been locked with an app or space key.
	// It can be safely serialized and shared, but cannot be used to access
	// the underlying data until it has been unlocked with the corresponding key.
	SealedObject struct {
		EncryptedDataKey []byte      `json:"encryptedDataKey"`
		Slabs            []SlabSlice `json:"slabs"`
		// DataSignature is a signature of the blake2b(object ID, encrypted_data_key)
		// to attest that the object data has not been tampered with. This attestation
		// is separate from the metadata attestation to allow for validating the
		// encryption key when sharing the object which does not include the metadata.
		DataSignature types.Signature `json:"dataSignature"`

		EncryptedMetadataKey []byte `json:"encryptedMetadataKey,omitempty"`
		EncryptedMetadata    []byte `json:"encryptedMetadata,omitempty"`
		// MetadataSignature is a signature of the blake2b(object ID, metadata
		// key, and encrypted_metadata) to attest that the object has not been
		// tampered with.
		MetadataSignature types.Signature `json:"metadataSignature"`

		CreatedAt time.Time `json:"createdAt"`
		UpdatedAt time.Time `json:"updatedAt"`
	}

	// SlabSlice represents a slice of a slab that is part of an object.
	SlabSlice struct {
		Version       uint8          `json:"version"`
		EncryptionKey EncryptionKey  `json:"encryptionKey"`
		MinShards     uint           `json:"minShards"`
		Sectors       []PinnedSector `json:"sectors"`
		Offset        uint32         `json:"offset"`
		Length        uint32         `json:"length"`
	}

	// SharedObject provides all the metadata necessary to retrieve and decrypt
	// an object.
	SharedObject struct {
		Slabs []SlabSlice `json:"slabs"`
	}

	// ObjectEvent represents an event on an object, such as it being created,
	// updated, or deleted.  The object itself is included if it has not been
	// deleted.
	ObjectEvent struct {
		Key     types.Hash256 `json:"key"`
		Deleted bool          `json:"deleted"`
		// Unrecoverable reports whether any of the object's slabs is
		// unrecoverable at the time the event is read.
		Unrecoverable bool `json:"unrecoverable"`
		// UpdatedAt is the event's position in the stream rather than the time
		// the object was last modified, which the object itself carries.
		UpdatedAt time.Time `json:"updatedAt"`

		Object *SealedObject `json:"object,omitempty"`
	}

	// An ObjectEventWithoutSlabs is an object event whose object is returned
	// without its slabs. The slabs are paginated separately with ObjectSlabs.
	ObjectEventWithoutSlabs struct {
		Key     types.Hash256 `json:"key"`
		Deleted bool          `json:"deleted"`
		// Blocked is set when the object is on the blocklist. Its slabs
		// cannot be fetched, but it can be deleted unless held.
		Blocked bool `json:"blocked"`
		// Unrecoverable reports whether any of the object's slabs is
		// unrecoverable at the time the event is read.
		Unrecoverable bool `json:"unrecoverable"`
		// UpdatedAt is the event's position in the stream. The nested object's
		// UpdatedAt records when the object was last modified.
		UpdatedAt time.Time `json:"updatedAt"`

		Object *SealedObjectWithoutSlabs `json:"object,omitempty"`
	}

	// ListObjectsOptions holds options for listing object events.
	ListObjectsOptions struct {
		IncludeBlocked bool
	}

	// ListObjectsOpt is a functional option for listing object events.
	ListObjectsOpt func(o *ListObjectsOptions)

	// A SealedObjectWithoutSlabs is a sealed object without its slabs.
	SealedObjectWithoutSlabs struct {
		EncryptedDataKey []byte          `json:"encryptedDataKey"`
		DataSignature    types.Signature `json:"dataSignature"`

		// Size is the logical size of the object in bytes, the sum of its
		// slab slices' lengths.
		Size uint64 `json:"size"`

		EncryptedMetadataKey []byte          `json:"encryptedMetadataKey,omitempty"`
		EncryptedMetadata    []byte          `json:"encryptedMetadata,omitempty"`
		MetadataSignature    types.Signature `json:"metadataSignature"`

		CreatedAt time.Time `json:"createdAt"`
		UpdatedAt time.Time `json:"updatedAt"`
	}

	// Cursor describes a cursor for paginating through objects. During
	// pagination, 'After' is meant to be set to the 'UpdatedAt' value of the
	// last object received and 'Key' is meant to be set to the 'Key' value of
	// the last object received. This allows for consistent pagination even if
	// multiple objects have the same 'UpdatedAt' timestamp since objects are
	// returned sorted by their 'Key'.
	//
	// NOTE: Considering that 'UpdatedAt' for an object can increase if updated
	// while paginating, it's possible to see the same object multiple times
	// with higher timestamps and different slabs/metadata.
	Cursor struct {
		After time.Time
		Key   types.Hash256
	}

	// ObjectSlab references a slab that is part of an object by its ID, offset,
	// and length. A slab must already be pinned to the indexer before an object
	// can reference it.
	ObjectSlab struct {
		ID     SlabID `json:"id"`
		Offset uint32 `json:"offset"`
		Length uint32 `json:"length"`
	}

	// A PinObjectRequest is the minimal fields for pinning an object to the indexer. It should be created using [SealedObject.PinRequest].
	PinObjectRequest struct {
		ID               types.Hash256 `json:"id"`
		EncryptedDataKey []byte        `json:"encryptedDataKey"`
		Slabs            []ObjectSlab  `json:"slabs"`
		// DataSignature is a signature of the blake2b(object ID, encrypted_data_key)
		// to attest that the object data has not been tampered with. This attestation
		// is separate from the metadata attestation to allow for validating the
		// encryption key when sharing the object which does not include the metadata.
		DataSignature types.Signature `json:"dataSignature"`

		EncryptedMetadataKey []byte `json:"encryptedMetadataKey,omitempty"`
		EncryptedMetadata    []byte `json:"encryptedMetadata,omitempty"`
		// MetadataSignature is a signature of the blake2b(object ID, metadata
		// key, and encrypted_metadata) to attest that the object has not been
		// tampered with.
		MetadataSignature types.Signature `json:"metadataSignature"`
	}

	// An ObjectAccount is an account that has pinned an object, along with
	// the connect key associated with the account. For space pins, it identifies
	// the space and its owner.
	ObjectAccount struct {
		AccountKey proto.Account   `json:"accountKey"`
		ConnectKey string          `json:"connectKey"`
		SpaceKey   types.PublicKey `json:"spaceKey,omitzero"`
	}
)

// Validate checks the object's fields and that its ID matches its slab slices.
func (pr *PinObjectRequest) Validate() error {
	switch {
	case len(pr.Slabs) == 0:
		return ErrObjectMinimumSlabs
	case len(pr.EncryptedMetadata) > MaxMetadataSize:
		return fmt.Errorf("%w: got %d bytes", ErrObjectMetadataLimitExceeded, len(pr.EncryptedMetadata))
	case pinnedObjectID(pr.Slabs) != pr.ID:
		return fmt.Errorf("%w: object ID does not match slabs", ErrInvalidObjectSignature)
	case len(pr.EncryptedDataKey) != EncryptionKeySize:
		return fmt.Errorf("%w: encrypted data key must be %d bytes", ErrInvalidObjectRequest, EncryptionKeySize)
	case len(pr.EncryptedMetadataKey) != 0 && len(pr.EncryptedMetadataKey) != EncryptionKeySize:
		return fmt.Errorf("%w: encrypted metadata key must be %d bytes", ErrInvalidObjectRequest, EncryptionKeySize)
	}
	seen := make(map[SlabID]struct{}, len(pr.Slabs))
	for i, slab := range pr.Slabs {
		if _, ok := seen[slab.ID]; ok {
			return fmt.Errorf("%w: slab %d: %v", ErrObjectDuplicateSlab, i, slab.ID)
		}
		seen[slab.ID] = struct{}{}
		switch {
		case slab.ID == (SlabID{}):
			return fmt.Errorf("%w: slab %d: ID is empty", ErrInvalidObjectRequest, i)
		case slab.Offset > math.MaxInt32 || slab.Length > math.MaxInt32:
			return fmt.Errorf("%w: slab %d: offset or length exceeds the maximum value", ErrInvalidObjectRequest, i)
		}
	}
	return nil
}

// DataSigHash returns the hash used for signing/verifying the data signature.
// It covers the slabs through the object ID and the encrypted data key.
func (pr *PinObjectRequest) DataSigHash() types.Hash256 {
	h := types.NewHasher()
	pr.ID.EncodeTo(h.E)
	h.E.Write(pr.EncryptedDataKey)
	return h.Sum()
}

// MetaSigHash returns the hash used for signing/verifying the metadata
// signature. It covers the slabs through the object ID, the encrypted metadata
// key, and the encrypted metadata.
func (pr *PinObjectRequest) MetaSigHash() types.Hash256 {
	h := types.NewHasher()
	pr.ID.EncodeTo(h.E)
	h.E.Write(pr.EncryptedMetadataKey)
	h.E.Write(pr.EncryptedMetadata)
	return h.Sum()
}

// VerifyDataSignature verifies the object's data signature using the given
// public key.
func (pr *PinObjectRequest) VerifyDataSignature(pk types.PublicKey) error {
	if !pk.VerifyHash(pr.DataSigHash(), pr.DataSignature) {
		return fmt.Errorf("%w: invalid data signature", ErrInvalidObjectSignature)
	}
	return nil
}

// VerifyMetadataSignature verifies the object's metadata signature using the
// given public key.
func (pr *PinObjectRequest) VerifyMetadataSignature(pk types.PublicKey) error {
	if !pk.VerifyHash(pr.MetaSigHash(), pr.MetadataSignature) {
		return fmt.Errorf("%w: invalid metadata signature", ErrInvalidObjectSignature)
	}
	return nil
}

// VerifySignatures verifies both the data and metadata signatures using the
// given public key.
func (pr *PinObjectRequest) VerifySignatures(pk types.PublicKey) error {
	return errors.Join(pr.VerifyDataSignature(pk), pr.VerifyMetadataSignature(pk))
}

// Size returns the logical size of the object in bytes, the sum of its slab
// slices' lengths.
func (o *SharedObject) Size() uint64 {
	var size uint64
	for _, slab := range o.Slabs {
		size += uint64(slab.Length)
	}
	return size
}

// Size returns the logical size of the object in bytes, the sum of its slab
// slices' lengths.
func (pr *PinObjectRequest) Size() uint64 {
	var size uint64
	for _, slab := range pr.Slabs {
		size += uint64(slab.Length)
	}
	return size
}

// EncryptionKeySize is the length of a sealed encryption key (xchacha20
// nonce + key + tag).
const EncryptionKeySize = 72

// MaxMetadataSize is the maximum size of object metadata that may be stored.
const MaxMetadataSize = 1024

var (
	// ErrInvalidObjectRequest is returned when an object's fields fail validation.
	ErrInvalidObjectRequest = errors.New("invalid object request")
	// ErrInvalidObjectSignature is returned when an object's signature is invalid.
	ErrInvalidObjectSignature = errors.New("invalid object signature")
	// ErrObjectNotFound is returned when an object is not found in the database.
	ErrObjectNotFound = errors.New("object not found")
	// ErrObjectMinimumSlabs is returned when the object has no slabs.
	ErrObjectMinimumSlabs = errors.New("object must have at least one slab")
	// ErrObjectDuplicateSlab is returned when the object references the same
	// slab more than once.
	ErrObjectDuplicateSlab = errors.New("object contains duplicate slab")
	// ErrObjectMetadataLimitExceeded is returned when the provided metadata is too large.
	ErrObjectMetadataLimitExceeded = fmt.Errorf("object metadata size limit (%d) exceeded", MaxMetadataSize)
	// ErrObjectUnpinnedSlab is returned when an user attempts to save an
	// object containing a slab that is not pinned to their account.
	ErrObjectUnpinnedSlab = errors.New("object contains unpinned slab")
)

// ID returns the object's ID, which is a hash of its slabs.
func (so *SealedObject) ID() types.Hash256 {
	return ObjectID(so.Slabs)
}

// PinRequest converts the SealedObject to a PinObjectRequest.
func (so *SealedObject) PinRequest() PinObjectRequest {
	os := make([]ObjectSlab, len(so.Slabs))
	for i, slab := range so.Slabs {
		os[i] = ObjectSlab{
			ID:     slab.Digest(),
			Offset: slab.Offset,
			Length: slab.Length,
		}
	}
	return PinObjectRequest{
		ID:                   so.ID(),
		EncryptedDataKey:     so.EncryptedDataKey,
		Slabs:                os,
		DataSignature:        so.DataSignature,
		EncryptedMetadataKey: so.EncryptedMetadataKey,
		EncryptedMetadata:    so.EncryptedMetadata,
		MetadataSignature:    so.MetadataSignature,
	}
}

// Size returns the logical size of the object in bytes, the sum of its slab
// slices' lengths.
func (so *SealedObject) Size() uint64 {
	var size uint64
	for _, slab := range so.Slabs {
		size += uint64(slab.Length)
	}
	return size
}

// WithoutSlabs returns the sealed object without its slab slices. The size is
// derived from the slabs, so they must all be present.
func (so *SealedObject) WithoutSlabs() *SealedObjectWithoutSlabs {
	return &SealedObjectWithoutSlabs{
		EncryptedDataKey:     so.EncryptedDataKey,
		DataSignature:        so.DataSignature,
		Size:                 so.Size(),
		EncryptedMetadataKey: so.EncryptedMetadataKey,
		EncryptedMetadata:    so.EncryptedMetadata,
		MetadataSignature:    so.MetadataSignature,
		CreatedAt:            so.CreatedAt,
		UpdatedAt:            so.UpdatedAt,
	}
}

// WithSlabs returns the sealed object with the given slab slices, which must
// include every slice in object order.
func (so *SealedObjectWithoutSlabs) WithSlabs(slabs []SlabSlice) *SealedObject {
	return &SealedObject{
		EncryptedDataKey:     so.EncryptedDataKey,
		Slabs:                slabs,
		DataSignature:        so.DataSignature,
		EncryptedMetadataKey: so.EncryptedMetadataKey,
		EncryptedMetadata:    so.EncryptedMetadata,
		MetadataSignature:    so.MetadataSignature,
		CreatedAt:            so.CreatedAt,
		UpdatedAt:            so.UpdatedAt,
	}
}

// Sign signs the object's data and metadata signatures using the given private
// key.
func (so *SealedObject) Sign(pk types.PrivateKey) {
	so.DataSignature = pk.SignHash(so.DataSigHash())
	so.MetadataSignature = pk.SignHash(so.MetaSigHash())
}

// ObjectID returns the object's ID, which is a hash of its slabs.
func ObjectID(slabs []SlabSlice) types.Hash256 {
	h := types.NewHasher()
	for _, slab := range slabs {
		slabID := slab.Digest()
		h.E.Write(slabID[:])
		h.E.WriteUint64(uint64(slab.Offset)<<32 | uint64(slab.Length))
	}
	return h.Sum()
}

// pinnedObjectID computes the object ID from its slabs. This can be compared
// against the ID field to verify the client provided the correct ID.
func pinnedObjectID(slabs []ObjectSlab) types.Hash256 {
	h := types.NewHasher()
	for _, slab := range slabs {
		slab.ID.EncodeTo(h.E)
		h.E.WriteUint64(uint64(slab.Offset)<<32 | uint64(slab.Length))
	}
	return h.Sum()
}

// DataSigHash returns the hash used for signing/verifying the data signature.
// It covers the slabs through the object ID and the encrypted data key.
func (so *SealedObject) DataSigHash() types.Hash256 {
	h := types.NewHasher()
	so.ID().EncodeTo(h.E)
	h.E.Write(so.EncryptedDataKey)
	return h.Sum()
}

// MetaSigHash returns the hash used for signing/verifying the metadata
// signature. It covers the slabs through the object ID, the encrypted metadata
// key, and the encrypted metadata.
func (so *SealedObject) MetaSigHash() types.Hash256 {
	h := types.NewHasher()
	so.ID().EncodeTo(h.E)
	h.E.Write(so.EncryptedMetadataKey)
	h.E.Write(so.EncryptedMetadata)
	return h.Sum()
}

// VerifyDataSignature verifies the object's data signature using the given
// public key.
func (so *SealedObject) VerifyDataSignature(pk types.PublicKey) error {
	if !pk.VerifyHash(so.DataSigHash(), so.DataSignature) {
		return fmt.Errorf("%w: invalid data signature", ErrInvalidObjectSignature)
	}
	return nil
}

// VerifyMetadataSignature verifies the object's metadata signature using the
// given public key.
func (so *SealedObject) VerifyMetadataSignature(pk types.PublicKey) error {
	if !pk.VerifyHash(so.MetaSigHash(), so.MetadataSignature) {
		return fmt.Errorf("%w: invalid metadata signature", ErrInvalidObjectSignature)
	}
	return nil
}

// VerifySignatures verifies both the data and metadata signatures using the
// given public key.
func (so *SealedObject) VerifySignatures(pk types.PublicKey) error {
	return errors.Join(so.VerifyDataSignature(pk), so.VerifyMetadataSignature(pk))
}

// Object retrieves the object with the given key for the given account.
func (m *SlabManager) Object(ctx context.Context, account proto.Account, key types.Hash256) (SealedObject, error) {
	return m.store.Object(account, key)
}

// DeleteObject deletes the object with the given key for the given account.
// Slabs that were referenced by the object and are no longer referenced by any
// of the account's objects are unpinned and queued for deletion.
func (m *SlabManager) DeleteObject(ctx context.Context, account proto.Account, objectKey types.Hash256) error {
	return m.store.DeleteObject(account, objectKey)
}

// DeleteSlabObject administratively deletes a personal or space object returned
// by ObjectsForSlab, including objects belonging to deleted accounts.
func (m *SlabManager) DeleteSlabObject(ctx context.Context, obj SlabObject) error {
	return m.store.DeleteSlabObject(obj)
}

// PinObject pin the given object for the given account. If an object with
// the same ID already exists for the account, it is overwritten.
func (m *SlabManager) PinObject(ctx context.Context, account proto.Account, obj PinObjectRequest) error {
	if err := obj.Validate(); err != nil {
		return err
	} else if err := obj.VerifySignatures(types.PublicKey(account)); err != nil {
		return err
	}
	return m.store.PinObject(account, obj)
}

// ListObjects lists objects for the given account that were updated after the
// the given 'after' time.
func (m *SlabManager) ListObjects(ctx context.Context, account proto.Account, cursor Cursor, limit int) ([]ObjectEvent, error) {
	return m.store.ListObjects(account, cursor, limit)
}

// ListObjectsWithoutSlabs lists object events without their slabs.
func (m *SlabManager) ListObjectsWithoutSlabs(ctx context.Context, account proto.Account, cursor Cursor, limit int, opts ...ListObjectsOpt) ([]ObjectEventWithoutSlabs, error) {
	return m.store.ListObjectsWithoutSlabs(account, cursor, limit, opts...)
}

// WithIncludeBlocked includes blocked objects in object event listings.
func WithIncludeBlocked() ListObjectsOpt {
	return func(o *ListObjectsOptions) {
		o.IncludeBlocked = true
	}
}

// ObjectSlabs returns a page of the object's slab slices, starting at slice
// index cursor. The object ID commits to the ordered slab IDs, offsets, and
// lengths. Sector host keys may change as sectors are migrated or lost.
func (m *SlabManager) ObjectSlabs(ctx context.Context, account proto.Account, key types.Hash256, cursor int64, limit int) ([]SlabSlice, error) {
	return m.store.ObjectSlabs(account, key, cursor, limit)
}

// SharedObject retrieves the shared object with the given key for the given account.
func (m *SlabManager) SharedObject(ctx context.Context, key types.Hash256) (SharedObject, error) {
	return m.store.SharedObject(key)
}

// ObjectAccounts returns a paginated list of the accounts that have pinned an
// object with the given key, along with their connect keys. Space pins include
// the space key and its owner's account. It returns ErrObjectNotFound if no
// account or space has pinned an object with the key.
func (m *SlabManager) ObjectAccounts(ctx context.Context, objectKey types.Hash256, offset, limit int) ([]ObjectAccount, error) {
	return m.store.ObjectAccounts(objectKey, offset, limit)
}

// PinnedObjectSlabs returns the slab slices of the object with the given key,
// including blocked objects. It returns ErrObjectNotFound if the key is not
// pinned.
func (m *SlabManager) PinnedObjectSlabs(ctx context.Context, objectKey types.Hash256) ([]SlabSlice, error) {
	return m.store.PinnedObjectSlabs(objectKey)
}

// EncryptionKey is a helper type for JSON marshalling of 32-byte encryption
// keys as base64 strings.
type EncryptionKey [32]byte

// MarshalJSON implements the json.Marshaler interface using base64 encoding.
func (k EncryptionKey) MarshalJSON() ([]byte, error) {
	return json.Marshal(base64.StdEncoding.EncodeToString(k[:]))
}

// UnmarshalJSON implements the json.Unmarshaler interface using base64 decoding.
func (k *EncryptionKey) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	decoded, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return err
	} else if len(decoded) != 32 {
		return fmt.Errorf("invalid encryption key length: expected 32, got %d", len(decoded))
	}
	copy(k[:], decoded)
	return nil
}

// Pin converts the SlabSlice to SlabPinParams.
func (s SlabSlice) Pin() SlabPinParams {
	return SlabPinParams{
		Version:       s.Version,
		EncryptionKey: s.EncryptionKey,
		MinShards:     s.MinShards,
		Sectors:       slices.Clone(s.Sectors),
	}
}

// Slice creates a SlabSlice from the SlabPinParams. Upload times are dropped;
// they describe the upload, not the stored slab.
func (s SlabPinParams) Slice(offset, length uint32) SlabSlice {
	sectors := slices.Clone(s.Sectors)
	for i := range sectors {
		sectors[i].UploadedAt = nil
	}
	return SlabSlice{
		Version:       s.Version,
		EncryptionKey: s.EncryptionKey,
		MinShards:     s.MinShards,
		Sectors:       sectors,
		Offset:        offset,
		Length:        length,
	}
}

// Slice creates a SlabSlice from the PinnedSlab.
func (s PinnedSlab) Slice(offset, length uint32) SlabSlice {
	return SlabSlice{
		Version:       s.Version,
		EncryptionKey: s.EncryptionKey,
		MinShards:     s.MinShards,
		Sectors:       slices.Clone(s.Sectors),
		Offset:        offset,
		Length:        length,
	}
}
