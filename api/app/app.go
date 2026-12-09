package app

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/chain"
	"go.sia.tech/coreutils/rhp/v4/quic"
	"go.sia.tech/coreutils/rhp/v4/siamux"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/api"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/sharing"
	"go.sia.tech/indexd/slabs"
	"go.sia.tech/jape"
	"go.uber.org/zap"
	"lukechampine.com/frand"

	_ "embed"
)

type (
	// Option is a function that applies an option to the application API.
	Option func(*app)

	// Slabs defines the slab interface for the application API.
	Slabs interface {
		PinSlabs(ctx context.Context, account proto.Account, nextIntegrityCheck time.Time, toPin ...slabs.SlabPinParams) ([]slabs.SlabID, error)
		PruneSlabs(ctx context.Context, account proto.Account, cutoff time.Time) error
		PinnedSlab(ctx context.Context, account proto.Account, slabID slabs.SlabID) (slabs.PinnedSlab, error)
		SlabIDs(ctx context.Context, account proto.Account, offset, limit int) ([]slabs.SlabID, error)
		UnpinSlab(ctx context.Context, account proto.Account, slabID slabs.SlabID) error

		Object(ctx context.Context, account proto.Account, key types.Hash256) (slabs.SealedObject, error)
		DeleteObject(ctx context.Context, account proto.Account, objectKey types.Hash256) error
		PinObject(ctx context.Context, account proto.Account, obj slabs.PinObjectRequest) error
		ListObjects(ctx context.Context, account proto.Account, cursor slabs.Cursor, limit int) ([]slabs.ObjectEvent, error)
		ListObjectsWithoutSlabs(ctx context.Context, account proto.Account, cursor slabs.Cursor, limit int, opts ...slabs.ListObjectsOpt) ([]slabs.ObjectEventWithoutSlabs, error)
		ObjectSlabs(ctx context.Context, account proto.Account, key types.Hash256, cursor int64, limit int) ([]slabs.SlabSlice, error)
		SharedObject(ctx context.Context, key types.Hash256) (slabs.SharedObject, error)
	}

	// Sharing defines the sharing key management interface for the application
	// API.
	Sharing interface {
		AddSharingKey(account proto.Account, req sharing.KeyRequest) (sharing.Key, error)
		DeleteSharingKey(account proto.Account, publicKey types.PublicKey) error
		SharingKeys(account proto.Account, offset, limit int) ([]sharing.Key, error)
		SharingKey(publicKey types.PublicKey) (sharing.Key, error)
		OwnedSharingKey(account proto.Account, publicKey types.PublicKey) (sharing.Key, error)
		AddSharedObject(account proto.Account, sharingKey types.PublicKey, req sharing.SharedObjectRequest) error
		DeleteSharedObject(account proto.Account, sharingKey types.PublicKey, objectKey types.Hash256) error
		OwnedSharedObjects(account proto.Account, sharingKey types.PublicKey, offset, limit int) ([]slabs.SealedObject, error)
		OwnedSharedObjectsWithoutSlabs(account proto.Account, sharingKey types.PublicKey, offset, limit int) ([]sharing.ObjectWithoutSlabs, error)
		SharedObjects(sharingKey types.PublicKey, offset, limit int) ([]slabs.SealedObject, error)
		SharedObjectsWithoutSlabs(sharingKey types.PublicKey, offset, limit int) ([]sharing.ObjectWithoutSlabs, error)
		SharedObject(sharingKey types.PublicKey, objectKey types.Hash256) (slabs.SealedObject, error)
		SharedObjectSlabs(sharingKey types.PublicKey, objectKey types.Hash256, cursor int64, limit int) ([]slabs.SlabSlice, error)
		AccountTokens(sharingKey types.PublicKey, hostKeys []types.PublicKey) ([]proto.AccountToken, error)
	}

	// Hosts defines the hosts interface for the application API.
	Hosts interface {
		UsableHosts(ctx context.Context, offset, limit int, opts ...hosts.UsableHostQueryOpt) ([]hosts.HostInfo, error)
	}

	// Accounts defines the account management interface for the application API.
	Accounts interface {
		ValidAppConnectKey(context.Context, string) error
		RegisterAppKey(string, types.PublicKey, accounts.AppMeta) error
		AuthorizeAppConnectKey(connectKey string, appID types.Hash256) (accounts.AppAuthorization, error)
		AuthorizePreAuthorizedKey(publicKey types.PublicKey, appID types.Hash256) (accounts.AppAuthorization, error)

		HasAccount(context.Context, types.PublicKey) (bool, error)
		Account(context.Context, types.PublicKey) (accounts.Account, error)
	}

	// Contracts defines the contract management interface for the application API.
	Contracts interface {
		TriggerAccountFunding() error
	}

	// A RateLimiter allows or denies a request for the given key.
	RateLimiter interface {
		Allow(key string) bool
	}

	authReq struct {
		// EphemeralKey is the public key used to sign the initial connection request. It is used to authenticate future requests for the same connection request, so it must be unique for each connection request. It is not used for authentication after the app key is registered.
		EphemeralKey types.PublicKey
		Request      RegisterAppRequest
		Expiration   time.Time

		// set when the user approves the request
		Approved     bool
		Reconnecting bool
		UserSecret   types.Hash256
		ConnectKey   string // ties the request to the app connect key used
	}

	// Info describes an application requesting a connection.
	Info struct {
		AppID       types.Hash256 `json:"appID"`
		Name        string        `json:"name"`
		Description string        `json:"description"`
		LogoURL     string        `json:"logoURL"`
		ServiceURL  string        `json:"serviceURL"`
		CallbackURL string        `json:"callbackURL"`
	}

	// A RegisterAppRequest is the request body for registering a new application.
	RegisterAppRequest struct {
		Info

		// PreAuthorizedKey and PreAuthorizationSignature allow the request to
		// bypass interactive approval when signed by a pre-authorized key.
		PreAuthorizedKey          types.PublicKey `json:"preAuthorizedKey,omitzero"`
		PreAuthorizationSignature types.Signature `json:"preAuthorizationSignature,omitzero"`
	}

	// AuthConnectStatusResponse is the response body for checking the status of an
	// application connection request.
	AuthConnectStatusResponse struct {
		Approved bool `json:"approved"`
		// Reconnecting is true if the user has previously connected the app.
		// It is only set if the user approved the request.
		Reconnecting bool          `json:"reconnecting"`
		UserSecret   types.Hash256 `json:"userSecret,omitzero"`
	}

	// RegisterAppResponse is the response body for registering a new application.
	// It contains the URL to redirect the user to for authentication.
	// The user must approve the request before the expiration time.
	RegisterAppResponse struct {
		ResponseURL string    `json:"responseURL"`
		StatusURL   string    `json:"statusURL"`
		RegisterURL string    `json:"registerURL"`
		Expiration  time.Time `json:"expiration"`
	}

	// ApproveAppRequest is the request body for approving or rejecting an application connection request.
	ApproveAppRequest struct {
		Approve bool `json:"approve"`
	}

	// AccountResponse is the response body for the [GET] /account endpoint.
	// It exposes the effective storage limit for the app together with the
	// remaining storage available under both the app limit and the quota.
	AccountResponse struct {
		AccountKey       proto.Account    `json:"accountKey"`
		MaxPinnedData    uint64           `json:"maxPinnedData"`
		RemainingStorage uint64           `json:"remainingStorage"`
		Ready            bool             `json:"ready"`
		PinnedData       uint64           `json:"pinnedData"`
		PinnedSize       uint64           `json:"pinnedSize"`
		App              accounts.AppMeta `json:"app"`
		LastUsed         time.Time        `json:"lastUsed"`
	}

	// RegisterAppKeyRequest is the request body for registering an application key after the user approves the connection request.
	// The request must be signed with the app key to prove ownership of it.
	RegisterAppKeyRequest struct {
		AppKey types.PublicKey `json:"appKey"`
		// Signature is a signature of the request ID signed with the app key to prove ownership
		Signature types.Signature `json:"signature"`
	}

	app struct {
		hosts     Hosts
		accounts  Accounts
		contracts Contracts
		slabs     Slabs
		sharing   Sharing
		spaces    Spaces
		log       *zap.Logger
		rl        RateLimiter

		hostname     string
		advertiseURL string

		mu           sync.Mutex
		authRequests map[string]authReq // maps request ID to auth request
	}
)

var (
	//go:embed auth.html
	authHTML string

	authTemplate = template.Must(template.New("auth").Parse(authHTML))

	// ErrAlreadyConnected is returned when an application that
	// is already connected tries to connect again.
	ErrAlreadyConnected = errors.New("account already connected")

	// ErrUserRejected is returned when a user rejects an application
	// connection request.
	ErrUserRejected = errors.New("user rejected connection request")
)

const (
	acceptHeader        = "Accept"
	contentTypeHeader   = "Content-Type"
	contentLengthHeader = "Content-Length"
	varyHeader          = "Vary"

	applicationJSON = "application/json"
	applicationCBOR = "application/cbor"

	// field size limits for RegisterAppRequest
	maxNameLen        = 128
	maxDescriptionLen = 1024
	maxURLLen         = 2048
)

// WithLogger sets the logger for application API.
func WithLogger(log *zap.Logger) Option {
	return func(api *app) {
		api.log = log
	}
}

// WithRateLimiter sets the rate limiter for the /auth/connect endpoint.
func WithRateLimiter(rl RateLimiter) Option {
	return func(a *app) {
		a.rl = rl
	}
}

// WrapRateLimit returns a jape handler that rate limits requests by
// client IP. If rl is nil the handler is returned unmodified.
func WrapRateLimit(rl RateLimiter, next jape.Handler) jape.Handler {
	if rl == nil {
		return next
	}
	return func(jc jape.Context) {
		if !rl.Allow(api.ClientIP(jc.Request)) {
			jc.Error(errors.New("too many requests"), http.StatusTooManyRequests)
			return
		}
		next(jc)
	}
}

func (a *app) handleGETHosts(jc jape.Context, _ types.PublicKey) {
	if h, ok := a.usableHosts(jc); ok {
		encodeResponse(jc, h)
	}
}

func (a *app) usableHosts(jc jape.Context) ([]hosts.HostInfo, bool) {
	offset, limit, ok := api.ParseOffsetLimit(jc)
	if !ok {
		return nil, false
	}

	var opts []hosts.UsableHostQueryOpt

	var protocol string
	if jc.DecodeForm("protocol", &protocol) != nil {
		return nil, false
	} else if protocol != "" && protocol != string(siamux.Protocol) && protocol != string(quic.Protocol) {
		jc.Error(fmt.Errorf("invalid protocol %q", protocol), http.StatusBadRequest)
		return nil, false
	} else if protocol != "" {
		opts = append(opts, hosts.WithProtocol(chain.Protocol(protocol)))
	}

	var countryCode string
	if jc.DecodeForm("country", &countryCode) != nil {
		return nil, false
	} else if countryCode != "" {
		opts = append(opts, hosts.WithCountry(countryCode))
	}

	var locationStr string
	if jc.DecodeForm("location", &locationStr) != nil {
		return nil, false
	} else if locationStr != "" {
		var lat, lng float64
		if _, err := fmt.Sscanf(locationStr, "(%f,%f)", &lat, &lng); err != nil {
			jc.Error(fmt.Errorf("invalid location %q, must be of the form (lat,lng)", locationStr), http.StatusBadRequest)
			return nil, false
		}
		opts = append(opts, hosts.SortByDistance(lat, lng))
	}

	h, err := a.hosts.UsableHosts(jc.Request.Context(), offset, limit, opts...)
	if jc.Check("failed to get hosts", err) != nil {
		return nil, false
	}
	return h, true
}

func (a *app) handleGETObject(jc jape.Context, pk types.PublicKey) {
	var key types.Hash256
	if jc.DecodeParam("key", &key) != nil {
		return
	}

	obj, err := a.slabs.Object(jc.Request.Context(), proto.Account(pk), key)
	if errors.Is(err, slabs.ErrObjectNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if errors.Is(err, slabs.ErrObjectBlocked) {
		jc.Error(err, http.StatusUnavailableForLegalReasons)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}

	encodeResponse(jc, obj)
}

func (a *app) handleGETObjectSlabs(jc jape.Context, pk types.PublicKey) {
	var key types.Hash256
	if jc.DecodeParam("key", &key) != nil {
		return
	}

	cursor, limit, ok := api.ParseCursorLimit(jc)
	if !ok {
		return
	}

	page, err := a.slabs.ObjectSlabs(jc.Request.Context(), proto.Account(pk), key, cursor, limit)
	if errors.Is(err, slabs.ErrObjectNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if errors.Is(err, slabs.ErrObjectBlocked) {
		jc.Error(err, http.StatusUnavailableForLegalReasons)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}

	encodeResponse(jc, page)
}

func (a *app) handleGETObjectShared(jc jape.Context, _ types.PublicKey) {
	var key types.Hash256
	if jc.DecodeParam("key", &key) != nil {
		return
	}

	obj, err := a.slabs.SharedObject(jc.Request.Context(), key)
	if errors.Is(err, slabs.ErrObjectNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if errors.Is(err, slabs.ErrObjectBlocked) {
		jc.Error(err, http.StatusUnavailableForLegalReasons)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}

	encodeResponse(jc, obj)
}

// decodeListObjectsForm decodes the object listing form parameters.
func decodeListObjectsForm(jc jape.Context) (includeSlabs bool, opts []slabs.ListObjectsOpt, ok bool) {
	includeSlabs = true
	var includeBlocked bool
	if jc.DecodeForm("includeslabs", &includeSlabs) != nil || jc.DecodeForm("includeblocked", &includeBlocked) != nil {
		return false, nil, false
	} else if includeSlabs && includeBlocked {
		jc.Error(errors.New("includeblocked requires includeslabs=false"), http.StatusBadRequest)
		return false, nil, false
	}
	if includeBlocked {
		opts = append(opts, slabs.WithIncludeBlocked())
	}
	return includeSlabs, opts, true
}

func (a *app) handleGETObjects(jc jape.Context, pk types.PublicKey) {
	_, limit, ok := api.ParseOffsetLimit(jc)
	if !ok {
		return
	}

	var key types.Hash256
	if jc.DecodeForm("key", &key) != nil {
		return
	}

	var after time.Time
	if jc.DecodeForm("after", &after) != nil {
		return
	}

	cursor := slabs.Cursor{
		After: after,
		Key:   key,
	}
	includeSlabs, opts, ok := decodeListObjectsForm(jc)
	if !ok {
		return
	}

	if !includeSlabs {
		withoutSlabs, err := a.slabs.ListObjectsWithoutSlabs(jc.Request.Context(), proto.Account(pk), cursor, limit, opts...)
		if err != nil {
			jc.Error(err, http.StatusInternalServerError)
			return
		}
		encodeResponse(jc, withoutSlabs)
		return
	}

	objs, err := a.slabs.ListObjects(jc.Request.Context(), proto.Account(pk), cursor, limit)
	if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}
	encodeResponse(jc, objs)
}

func (a *app) handlePOSTObjects(jc jape.Context, pk types.PublicKey) {
	obj, ok := decodeRequest[slabs.PinObjectRequest](jc)
	if !ok {
		return
	}

	err := a.slabs.PinObject(jc.Request.Context(), proto.Account(pk), obj)
	if errors.Is(err, slabs.ErrObjectMetadataLimitExceeded) || errors.Is(err, slabs.ErrObjectMinimumSlabs) || errors.Is(err, slabs.ErrObjectDuplicateSlab) || errors.Is(err, slabs.ErrObjectUnpinnedSlab) || errors.Is(err, slabs.ErrInvalidObjectSignature) || errors.Is(err, slabs.ErrInvalidObjectRequest) {
		jc.Error(err, http.StatusBadRequest)
		return
	} else if errors.Is(err, slabs.ErrObjectBlocked) {
		jc.Error(err, http.StatusUnavailableForLegalReasons)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}
	jc.Encode(nil)
}

func (a *app) handleDELETEObjects(jc jape.Context, pk types.PublicKey) {
	var key types.Hash256
	if jc.DecodeParam("key", &key) != nil {
		return
	}

	err := a.slabs.DeleteObject(jc.Request.Context(), proto.Account(pk), key)
	if errors.Is(err, slabs.ErrObjectNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if errors.Is(err, slabs.ErrObjectHeld) {
		jc.Error(err, http.StatusUnavailableForLegalReasons)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}
	jc.Encode(nil)
}

func (a *app) handlePOSTSharing(jc jape.Context, pk types.PublicKey) {
	req, ok := decodeRequest[sharing.KeyRequest](jc)
	if !ok {
		return
	}

	key, err := a.sharing.AddSharingKey(proto.Account(pk), req)
	if errors.Is(err, sharing.ErrInvalidRequest) {
		jc.Error(err, http.StatusBadRequest)
		return
	} else if errors.Is(err, sharing.ErrSharingKeyExists) {
		jc.Error(err, http.StatusConflict)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}
	encodeResponse(jc, key)
}

func (a *app) handleGETSharing(jc jape.Context, pk types.PublicKey) {
	offset, limit, ok := api.ParseOffsetLimit(jc)
	if !ok {
		return
	}

	keys, err := a.sharing.SharingKeys(proto.Account(pk), offset, limit)
	if jc.Check("failed to list sharing keys", err) != nil {
		return
	}
	encodeResponse(jc, keys)
}

func (a *app) handleGETSharingKey(jc jape.Context, pk types.PublicKey) {
	var key types.PublicKey
	if jc.DecodeParam("key", &key) != nil {
		return
	}

	sk, err := a.sharing.OwnedSharingKey(proto.Account(pk), key)
	if errors.Is(err, sharing.ErrSharingKeyNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}
	encodeResponse(jc, sk)
}

func (a *app) handleDELETESharing(jc jape.Context, pk types.PublicKey) {
	var key types.PublicKey
	if jc.DecodeParam("key", &key) != nil {
		return
	}

	err := a.sharing.DeleteSharingKey(proto.Account(pk), key)
	if errors.Is(err, sharing.ErrSharingKeyNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}
	jc.Encode(nil)
}

func (a *app) handlePOSTSharingObject(jc jape.Context, pk types.PublicKey) {
	var key types.PublicKey
	if jc.DecodeParam("key", &key) != nil {
		return
	}

	req, ok := decodeRequest[sharing.SharedObjectRequest](jc)
	if !ok {
		return
	}

	err := a.sharing.AddSharedObject(proto.Account(pk), key, req)
	if errors.Is(err, sharing.ErrInvalidRequest) {
		jc.Error(err, http.StatusBadRequest)
		return
	} else if errors.Is(err, sharing.ErrSharedObjectConflict) {
		jc.Error(err, http.StatusConflict)
		return
	} else if errors.Is(err, sharing.ErrSharingKeyNotFound) || errors.Is(err, slabs.ErrObjectNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if errors.Is(err, slabs.ErrObjectBlocked) {
		jc.Error(err, http.StatusUnavailableForLegalReasons)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}
	jc.Encode(nil)
}

func (a *app) handleGETSharingObjects(jc jape.Context, pk types.PublicKey) {
	var key types.PublicKey
	if jc.DecodeParam("key", &key) != nil {
		return
	}

	offset, limit, ok := api.ParseOffsetLimit(jc)
	if !ok {
		return
	}

	includeSlabs := true
	if jc.DecodeForm("includeslabs", &includeSlabs) != nil {
		return
	}

	if !includeSlabs {
		withoutSlabs, err := a.sharing.OwnedSharedObjectsWithoutSlabs(proto.Account(pk), key, offset, limit)
		if errors.Is(err, sharing.ErrSharingKeyNotFound) {
			jc.Error(err, http.StatusNotFound)
			return
		} else if err != nil {
			jc.Error(err, http.StatusInternalServerError)
			return
		}
		encodeResponse(jc, withoutSlabs)
		return
	}

	objects, err := a.sharing.OwnedSharedObjects(proto.Account(pk), key, offset, limit)
	if errors.Is(err, sharing.ErrSharingKeyNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}
	encodeResponse(jc, objects)
}

func (a *app) handleDELETESharingObject(jc jape.Context, pk types.PublicKey) {
	var key types.PublicKey
	if jc.DecodeParam("key", &key) != nil {
		return
	}
	var objectKey types.Hash256
	if jc.DecodeParam("objectkey", &objectKey) != nil {
		return
	}

	err := a.sharing.DeleteSharedObject(proto.Account(pk), key, objectKey)
	if errors.Is(err, sharing.ErrSharedObjectNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}
	jc.Encode(nil)
}

func (a *app) handlePOSTSlabs(jc jape.Context, pk types.PublicKey) {
	params, ok := decodeRequest[[]slabs.SlabPinParams](jc)
	if !ok {
		return
	}
	slabIDs, err := a.slabs.PinSlabs(jc.Request.Context(), proto.Account(pk), time.Now().Add(6*time.Hour), params...)
	if errors.Is(err, slabs.ErrInvalidPinParams) || errors.Is(err, slabs.ErrBadHosts) || errors.Is(err, slabs.ErrMinShards) {
		jc.Error(err, http.StatusBadRequest)
		return
	} else if errors.Is(err, accounts.ErrAccountStorageLimitExceeded) || errors.Is(err, accounts.ErrAppKeyStorageLimitExceeded) {
		jc.Error(err, http.StatusForbidden)
		return
	} else if jc.Check("failed to pin slab", err) != nil {
		return
	} else if len(slabIDs) == 0 {
		jc.Error(fmt.Errorf("PinSlabs did not return any slab IDs"), http.StatusInternalServerError)
		return
	}

	encodeResponse(jc, slabIDs)
}

func (a *app) handlePOSTSlabsPrune(jc jape.Context, pk types.PublicKey) {
	cutoff := time.Now().Add(-api.DefaultSlabPruneCutoff)
	if jc.Request.FormValue("before") != "" {
		if jc.DecodeForm("before", &cutoff) != nil {
			return
		}
	}
	err := a.slabs.PruneSlabs(jc.Request.Context(), proto.Account(pk), cutoff)
	if jc.Check("failed to prune slabs", err) != nil {
		return
	}

	jc.Encode(nil)
}

// acceptsCBOR reports whether the Accept header names application/cbor with a
// non-zero quality factor. A wildcard range does not match, so JSON stays the
// default.
func acceptsCBOR(header string) bool {
	for entry := range strings.SplitSeq(header, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		mediaType, params, _ := strings.Cut(entry, ";")
		if !strings.EqualFold(strings.TrimSpace(mediaType), applicationCBOR) {
			continue
		}
		q := 1.0
		for p := range strings.SplitSeq(params, ";") {
			k, v, ok := strings.Cut(strings.TrimSpace(p), "=")
			k = strings.TrimSpace(k)
			v = strings.TrimSpace(v)
			if ok && strings.EqualFold(k, "q") {
				f, err := strconv.ParseFloat(v, 64)
				if err != nil || f < 0 || f > 1 {
					q = 0
				} else {
					q = f
				}
			}
		}
		if q > 0 {
			return true
		}
	}
	return false
}

// encodeResponse writes resp as CBOR if the client accepts it, JSON otherwise.
func encodeResponse(jc jape.Context, resp any) {
	// the body depends on Accept, so caches must key on it
	jc.ResponseWriter.Header().Add(varyHeader, acceptHeader)
	if !acceptsCBOR(jc.Request.Header.Get(acceptHeader)) {
		jc.Encode(resp)
		return
	}

	buf, err := encodeCBOR(resp)
	if jc.Check("failed to encode response", err) != nil {
		return
	}
	jc.ResponseWriter.Header().Set(contentTypeHeader, applicationCBOR)
	jc.ResponseWriter.Header().Set(contentLengthHeader, strconv.Itoa(len(buf)))
	jc.ResponseWriter.Write(buf)
}

func (a *app) handleGETSlab(jc jape.Context, pk types.PublicKey) {
	var slabID slabs.SlabID
	if jc.DecodeParam("slabid", &slabID) != nil {
		return
	}

	slab, err := a.slabs.PinnedSlab(jc.Request.Context(), proto.Account(pk), slabID)
	if errors.Is(err, slabs.ErrSlabNotFound) {
		jc.Error(slabs.ErrSlabNotFound, http.StatusNotFound)
		return
	} else if jc.Check("failed to get slab", err) != nil {
		return
	}

	encodeResponse(jc, slab)
}

func (a *app) handleGETSlabs(jc jape.Context, pk types.PublicKey) {
	offset, limit, ok := api.ParseOffsetLimit(jc)
	if !ok {
		return
	}

	slabIDs, err := a.slabs.SlabIDs(jc.Request.Context(), proto.Account(pk), offset, limit)
	if jc.Check("failed to fetch slab digests", err) != nil {
		return
	}

	encodeResponse(jc, slabIDs)
}

func (a *app) handleDELETESlab(jc jape.Context, pk types.PublicKey) {
	var slabID slabs.SlabID
	if err := jc.DecodeParam("slabid", &slabID); err != nil {
		return
	}

	err := a.slabs.UnpinSlab(jc.Request.Context(), proto.Account(pk), slabID)
	if errors.Is(err, slabs.ErrSlabNotFound) {
		jc.Error(fmt.Errorf("slab %s not found", slabID), http.StatusNotFound)
		return
	} else if errors.Is(err, slabs.ErrSlabInUse) {
		jc.Error(fmt.Errorf("slab %s: %w", slabID, slabs.ErrSlabInUse), http.StatusConflict)
		return
	} else if jc.Check("failed to unpin slab", err) != nil {
		return
	}

	jc.Encode(nil)
}

// 1. app requests connection by POSTing to /auth/connect
func (a *app) handleAuthRequest(jc jape.Context) {
	// the request is required to be signed with an ephemeral key to provide authentication
	// for future steps.
	ephemeralKey, ok := ValidateURLSignature(jc.Request, jc.ResponseWriter, a.hostname)
	if !ok {
		return
	}

	req, ok := decodeRequest[RegisterAppRequest](jc)
	if !ok {
		return
	}

	switch {
	case req.AppID == types.Hash256{}:
		jc.Error(errors.New("app ID is required"), http.StatusBadRequest)
		return
	case req.Name == "":
		jc.Error(errors.New("name is required"), http.StatusBadRequest)
		return
	case req.Description == "":
		jc.Error(errors.New("description is required"), http.StatusBadRequest)
		return
	case req.ServiceURL == "":
		jc.Error(errors.New("service URL is required"), http.StatusBadRequest)
		return
	case len(req.Name) > maxNameLen:
		jc.Error(fmt.Errorf("name exceeds maximum length of %d", maxNameLen), http.StatusBadRequest)
		return
	case len(req.Description) > maxDescriptionLen:
		jc.Error(fmt.Errorf("description exceeds maximum length of %d", maxDescriptionLen), http.StatusBadRequest)
		return
	case len(req.LogoURL) > maxURLLen:
		jc.Error(fmt.Errorf("logo URL exceeds maximum length of %d", maxURLLen), http.StatusBadRequest)
		return
	case len(req.ServiceURL) > maxURLLen:
		jc.Error(fmt.Errorf("service URL exceeds maximum length of %d", maxURLLen), http.StatusBadRequest)
		return
	case len(req.CallbackURL) > maxURLLen:
		jc.Error(fmt.Errorf("callback URL exceeds maximum length of %d", maxURLLen), http.StatusBadRequest)
		return
	}

	requestID := hex.EncodeToString(frand.Bytes(16))
	expiration := time.Now().Add(10 * time.Minute)
	authRequest := authReq{
		Request:      req,
		Expiration:   expiration,
		EphemeralKey: ephemeralKey,
	}

	hasPreAuthorizedKey := req.PreAuthorizedKey != (types.PublicKey{})
	hasPreAuthorizationSignature := req.PreAuthorizationSignature != (types.Signature{})
	if hasPreAuthorizedKey != hasPreAuthorizationSignature {
		jc.Error(errors.New("invalid pre-authorization"), http.StatusUnauthorized)
		return
	}
	if hasPreAuthorizedKey {
		proofHash := preAuthorizationHash(ephemeralKey, req)
		if !req.PreAuthorizedKey.VerifyHash(proofHash, req.PreAuthorizationSignature) {
			jc.Error(errors.New("invalid pre-authorization"), http.StatusUnauthorized)
			return
		}

		authorization, err := a.accounts.AuthorizePreAuthorizedKey(req.PreAuthorizedKey, req.AppID)
		switch {
		case errors.Is(err, accounts.ErrKeyNotFound),
			errors.Is(err, accounts.ErrPreAuthorizedKeyExpired),
			errors.Is(err, accounts.ErrPreAuthorizedKeyExhausted),
			errors.Is(err, accounts.ErrPreAuthorizedKeyAppMismatch):
			jc.Error(errors.New("invalid pre-authorized key"), http.StatusUnauthorized)
			return
		case err != nil:
			a.log.Debug("failed to authorize pre-authorized key", zap.Error(err))
			jc.Error(ErrInternalError, http.StatusInternalServerError)
			return
		}

		authRequest.Approved = true
		authRequest.Reconnecting = authorization.Reconnecting
		authRequest.UserSecret = authorization.UserSecret
		authRequest.ConnectKey = authorization.ConnectKey
	}

	a.mu.Lock()
	a.authRequests[requestID] = authRequest
	a.mu.Unlock()
	time.AfterFunc(time.Until(expiration), func() {
		a.mu.Lock()
		delete(a.authRequests, requestID)
		a.mu.Unlock()
	})
	encodeResponse(jc, RegisterAppResponse{
		ResponseURL: fmt.Sprintf("%s/auth/connect/%s", a.advertiseURL, requestID),
		StatusURL:   fmt.Sprintf("%s/auth/connect/%s/status", a.advertiseURL, requestID),
		RegisterURL: fmt.Sprintf("%s/auth/connect/%s/register", a.advertiseURL, requestID),
		Expiration:  expiration,
	})
}

func (a *app) handleGETAuthCheck(jc jape.Context, _ types.PublicKey) {
	jc.Encode(nil) // if we reached this point, account is already authenticated
}

// 2. user is redirected to /auth/connect/:requestID to approve or reject the connection.
// Serves a UI for the user to approve or reject the connection.
// Approval requires the user to enter an app connect key.
func (a *app) handleGETAuthConnectUI(jc jape.Context) {
	var requestID string
	jc.DecodeParam("requestID", &requestID)
	jc.ResponseWriter.Header().Set("Content-Type", "text/html")

	a.mu.Lock()
	authReq, ok := a.authRequests[requestID]
	a.mu.Unlock()
	if !ok {
		jc.Error(fmt.Errorf("unknown request ID %q", requestID), http.StatusNotFound)
		return
	}

	if err := authTemplate.Execute(jc.ResponseWriter, authReq); err != nil {
		// cannot return an error at this point, just log it
		a.log.Debug("failed to execute auth template", zap.Error(err))
	}
}

// 3. web UI sends approval/rejection
// If approved, a shared secret is generated.
func (a *app) handlePOSTAuthConnect(jc jape.Context) {
	if jc.Request.Host != a.hostname {
		jc.Error(fmt.Errorf("invalid hostname %q", jc.Request.Host), http.StatusBadRequest)
		return
	}

	var requestID string
	if jc.DecodeParam("requestID", &requestID) != nil {
		return
	}

	approveReq, ok := decodeRequest[ApproveAppRequest](jc)
	if !ok {
		return
	}

	_, connectKey, ok := jc.Request.BasicAuth()
	if !ok || connectKey == "" {
		jc.Error(fmt.Errorf("missing basic auth password"), http.StatusBadRequest)
		return
	}

	if !approveReq.Approve {
		// user rejected the request
		a.mu.Lock()
		delete(a.authRequests, requestID)
		a.mu.Unlock()
		jc.Encode(nil)
		return
	}

	// get the auth request
	a.mu.Lock()
	defer a.mu.Unlock()
	authReq, ok := a.authRequests[requestID]
	if !ok || time.Now().After(authReq.Expiration) {
		jc.Error(fmt.Errorf("request invalid or expired"), http.StatusNotFound)
		return
	} else if authReq.Approved {
		return
	}

	authorization, err := a.accounts.AuthorizeAppConnectKey(connectKey, authReq.Request.AppID)
	if err != nil {
		jc.Error(fmt.Errorf("failed to authorize app connect key: %w", err), http.StatusInternalServerError)
		return
	}

	// update the auth request with the shared secret and approval status
	authReq.UserSecret = authorization.UserSecret
	authReq.Approved = approveReq.Approve
	authReq.Reconnecting = authorization.Reconnecting
	authReq.ConnectKey = authorization.ConnectKey
	a.authRequests[requestID] = authReq
	jc.Encode(nil)
}

// 4. app polls /auth/connect/:requestID/status to check if the user approved or rejected the connection.
// If the user approves, the app receives a shared secret.
func (a *app) handleGETAuthConnectStatus(jc jape.Context) {
	var requestID string
	jc.DecodeParam("requestID", &requestID)

	a.mu.Lock()
	authReq, ok := a.authRequests[requestID]
	a.mu.Unlock()
	if !ok || time.Now().After(authReq.Expiration) {
		jc.Error(fmt.Errorf("request invalid or expired"), http.StatusNotFound)
		return
	} else if signerKey, ok := ValidateURLSignature(jc.Request, jc.ResponseWriter, a.hostname); !ok {
		return
	} else if authReq.EphemeralKey != signerKey {
		jc.Error(fmt.Errorf("invalid request signature"), http.StatusUnauthorized)
		return
	}
	encodeResponse(jc, AuthConnectStatusResponse{
		Approved:     authReq.Approved,
		Reconnecting: authReq.Reconnecting,
		UserSecret:   authReq.UserSecret,
	})
}

// 5. app registers the public key with indexd using a request signed
// with the derived private key
func (a *app) handleAuthRegister(jc jape.Context) {
	var requestID string
	if jc.DecodeParam("requestID", &requestID) != nil {
		return
	}

	// check whether the request is signed with the ephemeral key
	ephemeralKey, ok := ValidateURLSignature(jc.Request, jc.ResponseWriter, a.hostname)
	if !ok {
		return
	}

	registerReq, ok := decodeRequest[RegisterAppKeyRequest](jc)
	if !ok {
		return
	}
	// verify ownership of the app key. The proof is bound to the key that
	// signed the URL, which is checked against the request below.
	if !registerReq.AppKey.VerifyHash(registerAppKeyHash(ephemeralKey, requestID), registerReq.Signature) {
		jc.Error(errors.New("invalid signature"), http.StatusUnauthorized)
		return
	}

	// validate the request and consume it, so that one approval can only ever
	// register one account.
	var status int
	var err error
	a.mu.Lock()
	authReq, ok := a.authRequests[requestID]
	switch {
	case !ok:
		status, err = http.StatusNotFound, fmt.Errorf("unknown request ID %q", requestID)
	case time.Now().After(authReq.Expiration):
		status, err = http.StatusGone, errors.New("request expired")
	case !authReq.Approved:
		status, err = http.StatusForbidden, ErrUserRejected
	case authReq.EphemeralKey != ephemeralKey:
		status, err = http.StatusUnauthorized, errors.New("invalid request signature")
	default:
		delete(a.authRequests, requestID)
	}
	a.mu.Unlock()
	if err != nil {
		jc.Error(err, status)
		return
	} else if authReq.UserSecret == (types.Hash256{}) {
		panic("user secret is empty for approved request") // should never happen
	}

	err = a.accounts.RegisterAppKey(authReq.ConnectKey, registerReq.AppKey, accounts.AppMeta{
		ID:          authReq.Request.AppID,
		Name:        authReq.Request.Name,
		Description: authReq.Request.Description,
		LogoURL:     authReq.Request.LogoURL,
		ServiceURL:  authReq.Request.ServiceURL,
	})
	switch {
	case errors.Is(err, accounts.ErrExists):
		jc.Encode(nil)
	case errors.Is(err, accounts.ErrKeyExhausted):
		jc.Error(accounts.ErrKeyExhausted, http.StatusForbidden)
	case errors.Is(err, accounts.ErrKeyNotFound):
		jc.Error(accounts.ErrKeyNotFound, http.StatusUnauthorized)
	case err != nil:
		a.log.Debug("failed to use app connect key", zap.Error(err))
		jc.Error(ErrInternalError, http.StatusInternalServerError)
	default:
		if err := a.contracts.TriggerAccountFunding(); err != nil {
			// error is ignored since the account is already connected
			a.log.Debug("failed to trigger account funding", zap.Error(err))
		}
		jc.Encode(nil)
	}
}

func (a *app) handleGETAccount(jc jape.Context, pk types.PublicKey) {
	account, err := a.accounts.Account(jc.Request.Context(), pk)
	if errors.Is(err, accounts.ErrNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if err != nil {
		jc.Error(err, http.StatusInternalServerError)
		return
	}
	encodeResponse(jc, AccountResponse{
		AccountKey:       account.AccountKey,
		MaxPinnedData:    min(account.MaxPinnedData, account.QuotaMaxPinnedData),
		RemainingStorage: remainingStorage(account),
		Ready:            account.Ready,
		PinnedData:       account.PinnedData,
		PinnedSize:       account.PinnedSize,
		App:              account.App,
		LastUsed:         account.LastUsed,
	})
}

// remainingStorage returns the remaining storage available for an account
func remainingStorage(a accounts.Account) uint64 {
	appRemaining := a.MaxPinnedData - min(a.PinnedData, a.MaxPinnedData)
	quotaRemaining := a.QuotaMaxPinnedData - min(a.ConnectKeyPinnedData, a.QuotaMaxPinnedData)
	return min(appRemaining, quotaRemaining)
}

// decodeRequest is a helper that also handles writing the error response when
// decoding fails due to a requst body that is too large.
func decodeRequest[T any](jc jape.Context) (T, bool) {
	var req T
	err := jc.Decode(&req)
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		http.Error(jc.ResponseWriter, "request body too large", http.StatusRequestEntityTooLarge)
		return req, false
	} else if err != nil {
		http.Error(jc.ResponseWriter, "failed to read request body", http.StatusInternalServerError)
		return req, false
	}
	return req, true
}

// NewAPI creates a new instance of the application API. This API is used by
// users, or rather their applications, to pin slabs to the indexer.
// Authentication happens through presigned URLs that are signed with a private
// key that corresponds to a previously registered public key.
func NewAPI(advertiseURL string, hm Hosts, am Accounts, contracts Contracts, slabs Slabs, sharing Sharing, spaces Spaces, opts ...Option) (http.Handler, error) {
	u, err := url.Parse(advertiseURL)
	if err != nil {
		return nil, fmt.Errorf("failed to parse advertise URL %q: %w", advertiseURL, err)
	}
	a := &app{
		hosts:     hm,
		accounts:  am,
		contracts: contracts,
		slabs:     slabs,
		sharing:   sharing,
		spaces:    spaces,
		log:       zap.NewNop(),

		hostname:     u.Host,
		advertiseURL: advertiseURL,
		authRequests: make(map[string]authReq),
	}
	for _, opt := range opts {
		opt(a)
	}

	wrapSignedAuth := func(h authedHandler) jape.Handler {
		return func(jc jape.Context) {
			pk, ok := validateSignedURLAuth(jc, a.hostname, am)
			if !ok {
				return
			}
			h(jc, pk)
		}
	}

	wrapSharedAuth := func(h sharedHandler) jape.Handler {
		return func(jc jape.Context) {
			key, ok := validateSharedURLAuth(jc, a.hostname, sharing)
			if !ok {
				return
			}
			h(jc, key)
		}
	}

	wrapBasicAuth := func(h jape.Handler) jape.Handler {
		return func(jc jape.Context) {
			_, password, ok := jc.Request.BasicAuth()
			if !ok {
				jc.Error(errors.New("missing basic auth credentials"), http.StatusUnauthorized)
				return
			}

			if err := am.ValidAppConnectKey(jc.Request.Context(), password); errors.Is(err, accounts.ErrKeyNotFound) {
				jc.Error(errors.New("invalid app connect key"), http.StatusUnauthorized)
				return
			} else if err != nil {
				jc.Error(ErrInternalError, http.StatusInternalServerError)
				return
			}

			h(jc)
		}
	}

	return maxBytesMiddleware(corsMux(map[string]jape.Handler{
		"GET /account": wrapSignedAuth(a.handleGETAccount),

		// auth is a multi-step process designed to protect privacy while allowing arbitrary apps to connect:
		// 1. app requests connection by POSTing to /auth/connect
		// 2. user is redirected to /auth/connect/:requestID to approve or reject the connection.
		// Approval requires the user to enter their indexd credentials.
		// 3. web UI sends approval/rejection by POSTing to /auth/connect/:requestID
		// 4. app polls /auth/connect/:requestID/status to check if the user approved or rejected the connection.
		// If the user approves, the app receives a shared secret.
		// 5. once approved, the app derives an ed25519 keypair using `HKDF(user's mnemonic, its app ID, user secret)`
		// app registers the public key with indexd using a request signed with the derived private key
		"POST /auth/connect":                     WrapRateLimit(a.rl, a.handleAuthRequest),
		"GET /auth/connect/:requestID/status":    a.handleGETAuthConnectStatus,
		"POST /auth/connect/:requestID/register": a.handleAuthRegister,
		"GET /auth/check":                        wrapSignedAuth(a.handleGETAuthCheck),

		"GET /hosts": wrapSignedAuth(a.handleGETHosts),

		"POST /spaces":                               wrapSignedAuth(a.handlePOSTSpaces),
		"GET /spaces":                                wrapSignedAuth(a.handleGETSpaces),
		"GET /spaces/:key":                           wrapSignedAuth(a.handleGETSpace),
		"PUT /spaces/:key":                           wrapSignedAuth(a.handlePUTSpace),
		"DELETE /spaces/:key":                        wrapSignedAuth(a.handleDELETESpace),
		"GET /account/spaces/invitations":            wrapSignedAuth(a.handleGETSpaceInvitations),
		"POST /spaces/:key/invitations":              wrapSignedAuth(a.handlePOSTSpaceInvitations),
		"POST /spaces/:key/invitations/accept":       wrapSignedAuth(a.handlePOSTSpaceInvitationAccept),
		"DELETE /spaces/:key/invitations/:recipient": wrapSignedAuth(a.handleDELETESpaceInvitation),
		"GET /spaces/:key/members":                   wrapSignedAuth(a.handleGETSpaceMembers),
		"PUT /spaces/:key/members/:member":           wrapSignedAuth(a.handlePUTSpaceMember),
		"DELETE /spaces/:key/members/:member":        wrapSignedAuth(a.handleDELETESpaceMember),
		"POST /spaces/:key/slabs":                    wrapSignedAuth(a.handlePOSTSpaceSlabs),
		"POST /spaces/:key/objects":                  wrapSignedAuth(a.handlePOSTSpaceObjects),
		"GET /spaces/:key/objects":                   wrapSignedAuth(a.handleGETSpaceObjects),
		"GET /spaces/:key/objects/:objectkey":        wrapSignedAuth(a.handleGETSpaceObject),
		"GET /spaces/:key/objects/:objectkey/slabs":  wrapSignedAuth(a.handleGETSpaceObjectSlabs),
		"DELETE /spaces/:key/objects/:objectkey":     wrapSignedAuth(a.handleDELETESpaceObject),

		"GET /objects":             wrapSignedAuth(a.handleGETObjects),
		"GET /objects/:key":        wrapSignedAuth(a.handleGETObject),
		"GET /objects/:key/shared": wrapSignedAuth(a.handleGETObjectShared),
		"GET /objects/:key/slabs":  wrapSignedAuth(a.handleGETObjectSlabs),
		"POST /objects":            wrapSignedAuth(a.handlePOSTObjects),
		"DELETE /objects/:key":     wrapSignedAuth(a.handleDELETEObjects),

		"POST /sharing":                           wrapSignedAuth(a.handlePOSTSharing),
		"GET /sharing":                            wrapSignedAuth(a.handleGETSharing),
		"GET /sharing/:key":                       wrapSignedAuth(a.handleGETSharingKey),
		"DELETE /sharing/:key":                    wrapSignedAuth(a.handleDELETESharing),
		"POST /sharing/:key/objects":              wrapSignedAuth(a.handlePOSTSharingObject),
		"GET /sharing/:key/objects":               wrapSignedAuth(a.handleGETSharingObjects),
		"DELETE /sharing/:key/objects/:objectkey": wrapSignedAuth(a.handleDELETESharingObject),

		// shared-key endpoints, authenticated with a sharing key
		"GET /shared":                   wrapSharedAuth(a.handleGETShared),
		"GET /shared/objects":           wrapSharedAuth(a.handleGETSharedObjects),
		"GET /shared/objects/:id":       wrapSharedAuth(a.handleGETSharedObject),
		"GET /shared/objects/:id/slabs": wrapSharedAuth(a.handleGETSharedObjectSlabs),
		"GET /shared/hosts":             wrapSharedAuth(a.handleGETSharedHosts),

		"GET /slabs":            wrapSignedAuth(a.handleGETSlabs),
		"POST /slabs":           wrapSignedAuth(a.handlePOSTSlabs),
		"POST /slabs/prune":     wrapSignedAuth(a.handlePOSTSlabsPrune),
		"GET /slabs/:slabid":    wrapSignedAuth(a.handleGETSlab),
		"DELETE /slabs/:slabid": wrapSignedAuth(a.handleDELETESlab),
	}, map[string]jape.Handler{
		// CORS is disabled on these routes because we don't want to encourage programmatic access. It can't be
		// blocked entirely, but it's less convenient without CORS support.
		"GET /auth/connect/:requestID":  a.handleGETAuthConnectUI,               // UI for accept/reject connection requests
		"POST /auth/connect/:requestID": wrapBasicAuth(a.handlePOSTAuthConnect), // API for accept/reject connection requests
	})), nil
}
