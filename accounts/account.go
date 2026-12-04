package accounts

import (
	"errors"
	"fmt"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
)

var (
	// ErrExists is returned by database operations that fail due to an account
	// already existing.
	ErrExists = errors.New("account already exists")

	// ErrNotFound is returned by database operations that fail due to an
	// account not being found.
	ErrNotFound = errors.New("account not found")

	// ErrNoQuota is returned when trying to create a connect key without a quota.
	ErrNoQuota = errors.New("quota is required")

	// ErrInvalidSortField is returned when we don't support sorting by the
	// requested field.
	ErrInvalidSortField = errors.New("invalid sort field")

	// ErrInvalidRequest is returned when an account request fails validation.
	ErrInvalidRequest = errors.New("invalid account request")

	// ErrAccountStorageLimitExceeded is returned when an operation fails due
	// to the account exceeding its storage limit.  We use the term "app
	// storage limit" here because from the user's perspective, they will have
	// one connect key with multiple apps attached, each of which is
	// actually represented by an account in the database.
	ErrAccountStorageLimitExceeded = errors.New("app storage limit exceeded")
)

const (
	// MaxFriendlyNameSize is the maximum friendly name size in bytes.
	MaxFriendlyNameSize = 128
	// MaxFriendlyDescriptionSize is the maximum friendly description size in
	// bytes.
	MaxFriendlyDescriptionSize = 1024
)

type (
	// AddAccountOptions holds optional parameters for account creation.
	AddAccountOptions struct {
		MaxPinnedData uint64
	}

	// AddAccountOption is a functional option for configuring optional
	// parameters during account creation.
	AddAccountOption func(*AddAccountOptions)
)

// WithMaxPinnedData sets the maximum amount of data that can be pinned
func WithMaxPinnedData(maxPinnedData uint64) AddAccountOption {
	return func(opts *AddAccountOptions) {
		opts.MaxPinnedData = maxPinnedData
	}
}

type (
	// QueryAccountsOptions holds options for querying accounts.
	QueryAccountsOptions struct {
		ConnectKey *string
		Sorting    []AccountSortOpt
	}

	// QueryAccountsOpt is a functional option for querying accounts.
	QueryAccountsOpt func(o *QueryAccountsOptions)

	// AccountSortOpt specifies a sorting option for querying accounts.
	AccountSortOpt struct {
		Field      string
		Descending bool
	}
)

// WithConnectKey filters the accounts by the connect key they are associated
// with.
func WithConnectKey(connectKey string) QueryAccountsOpt {
	return func(opt *QueryAccountsOptions) {
		opt.ConnectKey = &connectKey
	}
}

// WithSorting adds a sorting option to the accounts query. Multiple sorting
// options can be provided and will be applied in the order they were added.
func WithSorting(field string, descending bool) QueryAccountsOpt {
	return func(opt *QueryAccountsOptions) {
		opt.Sorting = append(opt.Sorting, AccountSortOpt{
			Field:      field,
			Descending: descending,
		})
	}
}

type (
	// Account represents an account in the indexer.
	Account struct {
		AccountKey           proto.Account `json:"accountKey"`
		ConnectKey           string        `json:"connectKey"`
		MaxPinnedData        uint64        `json:"maxPinnedData"`
		QuotaMaxPinnedData   uint64        `json:"quotaMaxPinnedData"`
		ConnectKeyPinnedData uint64        `json:"connectKeyPinnedData"`
		Ready                bool          `json:"ready"`
		PinnedData           uint64        `json:"pinnedData"`
		PinnedSize           uint64        `json:"pinnedSize"`
		App                  AppMeta       `json:"app"`
		FriendlyName         string        `json:"friendlyName"`
		FriendlyDescription  string        `json:"friendlyDescription"`
		LastUsed             time.Time     `json:"lastUsed"`
	}

	// HostAccount represents an ephemeral account on a host.
	HostAccount struct {
		AccountKey             proto.Account
		HostKey                types.PublicKey
		ConsecutiveFailedFunds int
		NextFund               time.Time
		FullStorage            bool
	}

	// HostPool represents a balance pool on a host.
	HostPool struct {
		HostKey                types.PublicKey
		PoolKey                types.PrivateKey
		ConsecutiveFailedFunds int
		NextFund               time.Time
		FullStorage            bool
	}

	// PendingAttachment represents an account that needs to be attached to a
	// pool on a specific host.
	PendingAttachment struct {
		AccountKey proto.Account
		PoolKey    types.PrivateKey
	}

	// UpdateAccountRequest is the request body for the
	// [PATCH] /account/:accountkey endpoint. Only non-nil fields are updated.
	//
	// FriendlyName and FriendlyDescription are admin-assigned labels, separate
	// from the app-provided [AppMeta], for telling similar accounts apart. An
	// empty string clears them.
	UpdateAccountRequest struct {
		MaxPinnedData       *uint64 `json:"maxPinnedData"`
		FriendlyName        *string `json:"friendlyName"`
		FriendlyDescription *string `json:"friendlyDescription"`
	}

	// QuotaFundInfo contains funding info for a quota. Active is the number
	// of active funding units and FullStorage is the subset of those that
	// have reached their storage limit.
	QuotaFundInfo struct {
		QuotaName       string
		FundTargetBytes uint64
		Active          uint64
		FullStorage     uint64
	}
)

// Validate checks that the update request's fields are within bounds.
func (r UpdateAccountRequest) Validate() error {
	switch {
	case r.FriendlyName != nil && len(*r.FriendlyName) > MaxFriendlyNameSize:
		return fmt.Errorf("%w: friendly name exceeds %d bytes", ErrInvalidRequest, MaxFriendlyNameSize)
	case r.FriendlyDescription != nil && len(*r.FriendlyDescription) > MaxFriendlyDescriptionSize:
		return fmt.Errorf("%w: friendly description exceeds %d bytes", ErrInvalidRequest, MaxFriendlyDescriptionSize)
	}
	return nil
}
