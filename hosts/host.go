package hosts

import (
	"errors"
	"time"

	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/chain"
	"go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/indexd/geoip"
)

const (
	blocksPerMonth = 144 * 30
	oneTB          = 1e12
)

var (
	// ErrNotFound is returned by database operations that fail due to a host
	// not being found.
	ErrNotFound = errors.New("host not found")

	// ErrInvalidSortField is returned when we don't support sorting by the
	// requested field.
	ErrInvalidSortField = errors.New("invalid sort field")

	// ErrInvalidAddress is returned when a host import contains an invalid set
	// of network addresses.
	ErrInvalidAddress = errors.New("invalid host address")

	// ErrInvalidHostKey is returned when a host import does not specify a
	// public key.
	ErrInvalidHostKey = errors.New("invalid host key")
)
var (
	// DefaultHostsQueryOpts are the default options applied when querying hosts. By
	// default no hosts are filtered out.
	DefaultHostsQueryOpts = hostsQueryOpts{}

	// DefaultUsabilitySettings are the default settings used to determine
	// whether a host is usable or not. These settings are configured in the
	// database as defaults when the global settings are initialized.
	DefaultUsabilitySettings = UsabilitySettings{
		MaxEgressPrice:     types.Siacoins(3000).Div64(oneTB),                       // 3000 SC / TB
		MaxIngressPrice:    types.Siacoins(3000).Div64(oneTB),                       // 3000 SC / TB
		MaxStoragePrice:    types.Siacoins(3000).Div64(oneTB).Div64(blocksPerMonth), // 3000 SC / TB / month
		MinCollateral:      types.Siacoins(100).Div64(oneTB).Div64(blocksPerMonth),  // 100 SC / TB / month
		MinProtocolVersion: rhp.ProtocolVersion510,
	}
)

type (
	// HostQueryOpt is a functional option for querying hosts.
	HostQueryOpt func(*hostsQueryOpts)

	// HostSortOpt specifies a sorting option for querying hosts.
	HostSortOpt struct {
		Field      string
		Descending bool
	}

	hostsQueryOpts struct {
		ActiveContracts *bool             // return hosts that have active contracts or not
		Blocked         *bool             // return (un)blocked hosts
		Usable          *bool             // return usable hosts
		PublicKeys      []types.PublicKey // do not return hosts with public keys outside of this list
		Sorting         []HostSortOpt     // return hosts sorted by the provided options
	}
)

// WithSorting adds a sorting option to the host query. Multiple sorting options
// can be provided and will be applied in the order they were added.
func WithSorting(field string, descending bool) HostQueryOpt {
	return func(opts *hostsQueryOpts) {
		opts.Sorting = append(opts.Sorting, HostSortOpt{
			Field:      field,
			Descending: descending,
		})
	}
}

// WithUsable causes only usable or unusable hosts being returned depending on
// whether 'usable' is true or false.
func WithUsable(usable bool) HostQueryOpt {
	return func(opts *hostsQueryOpts) {
		opts.Usable = &usable
	}
}

// WithBlocked causes only blocked or unblocked hosts being returned depending
// on whether 'blocked' is true or false.
func WithBlocked(blocked bool) HostQueryOpt {
	return func(opts *hostsQueryOpts) {
		opts.Blocked = &blocked
	}
}

// WithActiveContracts causes only hosts with contracts in the provided state
// being returned
func WithActiveContracts(activeContracts bool) HostQueryOpt {
	return func(opts *hostsQueryOpts) {
		opts.ActiveContracts = &activeContracts
	}
}

// WithPublicKeys limits the set of returned to hosts to those with a public
// key in the provided slice.
func WithPublicKeys(hks []types.PublicKey) HostQueryOpt {
	return func(opts *hostsQueryOpts) {
		opts.PublicKeys = hks
	}
}

type (
	// Host is a host on the network.
	Host struct {
		PublicKey              types.PublicKey     `json:"publicKey"`
		LastAnnouncement       time.Time           `json:"lastAnnouncement"`
		LastFailedScan         time.Time           `json:"lastFailedScan"`
		LastSuccessfulScan     time.Time           `json:"lastSuccessfulScan"`
		NextScan               time.Time           `json:"nextScan"`
		ConsecutiveFailedScans int                 `json:"consecutiveFailedScans"`
		RecentUptime           float64             `json:"recentUptime"`
		Addresses              []chain.NetAddress  `json:"addresses"`
		CountryCode            string              `json:"countryCode"`
		Latitude               float64             `json:"latitude"`
		Longitude              float64             `json:"longitude"`
		Settings               proto4.HostSettings `json:"settings"`
		Usability              Usability           `json:"usability"`
		Blocked                bool                `json:"blocked"`
		BlockedReasons         []string            `json:"blockedReasons"`
		LostSectors            uint64              `json:"lostSectors"`
		UnpinnedSectors        uint64              `json:"unpinnedSectors"`
		AccountFunding         types.Currency      `json:"accountFunding"`
		TotalSpent             types.Currency      `json:"totalSpent"`
		StuckSince             time.Time           `json:"stuckSince,omitempty"`
	}
)

// HasRefreshSupport reports whether the host allows refreshing contracts while
// not accepting new ones.
func (h Host) HasRefreshSupport() bool {
	return h.Settings.ProtocolVersion.Cmp(rhp.ProtocolVersion520) >= 0
}

// HasPoolSupport reports whether the host supports RHP4 balance pools.
func (h Host) HasPoolSupport() bool {
	return h.Settings.ProtocolVersion.Cmp(rhp.ProtocolVersion510) >= 0
}

type (
	// HostInfo is a subset of the Host struct that contains only the public
	// key and addresses. It is used for listing usable hosts in the
	// application API.
	HostInfo struct {
		PublicKey     types.PublicKey    `json:"publicKey"`
		Addresses     []chain.NetAddress `json:"addresses"`
		CountryCode   string             `json:"countryCode"`
		Latitude      float64            `json:"latitude"`
		Longitude     float64            `json:"longitude"`
		GoodForUpload bool               `json:"goodForUpload"`
	}

	// StuckHost contains the public key of a stuck host and the time it
	// became stuck.
	StuckHost struct {
		PublicKey       types.PublicKey `json:"publicKey"`
		StuckSince      time.Time       `json:"stuckSince"`
		UnpinnedSectors uint64          `json:"unpinnedSectors"`
	}

	// Usability represents a series of host checks that can be used to
	// determine whether the host is usable or not.
	Usability struct {
		Uptime              bool `json:"uptime"`
		MaxContractDuration bool `json:"maxContractDuration"`
		MaxCollateral       bool `json:"maxCollateral"`
		ProtocolVersion     bool `json:"protocolVersion"`
		PriceValidity       bool `json:"priceValidity"`
		AcceptingContracts  bool `json:"acceptingContracts"` // informational, not part of Usable

		QUIC   bool `json:"quic"`
		Siamux bool `json:"siamux"`

		ContractPrice   bool `json:"contractPrice"`
		Collateral      bool `json:"collateral"`
		StoragePrice    bool `json:"storagePrice"`
		IngressPrice    bool `json:"ingressPrice"`
		EgressPrice     bool `json:"egressPrice"`
		FreeSectorPrice bool `json:"freeSectorPrice"`
	}

	// UsabilitySettings contains the settings that are used to check if a host
	// is usable.
	UsabilitySettings struct {
		// MaxEgressPrice is the maximum egress price in Hastings per byte that
		// a host can charge before we consider the host bad.
		MaxEgressPrice types.Currency `json:"maxEgressPrice"`

		// MaxIngressPrice is the maximum ingress price in Hastings per byte that
		// a host can charge before we consider the host bad.
		MaxIngressPrice types.Currency `json:"maxIngressPrice"`

		// MaxStoragePrice is the maximum storage price in Hastings per byte
		// per block that a host can charge before we consider the host bad.
		MaxStoragePrice types.Currency `json:"maxStoragePrice"`

		// MinCollateral is the minimum collateral in Hastings per byte per
		// block a host needs to allocate to be considered good in addition to a
		// 2x minimum ratio between storage price and collateral.
		// The minimum collateral protects us against hosts with a very low
		// storage price not having incentive to keep our data stored while the
		// ratio makes sure that a host burns more funds for losing data than
		// the renter paid for storing it.
		MinCollateral types.Currency `json:"minCollateral"`

		// MinProtocolVersion is the minimum protocol version that a host must
		// support to be considered good.
		MinProtocolVersion proto4.ProtocolVersion `json:"minProtocolVersion"`
	}
)

// IsGood returns true if the host is considered good for storing data.
func (h *Host) IsGood() bool {
	return h.Usability.Usable() && !h.Blocked
}

// GoodForUpload returns true if the host is good and can receive new sectors.
// It mirrors the host-level checks of the store's good_for_upload predicate
// except for the check on whether the host has a contract with capacity > size.
func (h *Host) GoodForUpload() bool {
	return h.IsGood() && h.Settings.AcceptingContracts && h.StuckSince.IsZero() && h.Settings.RemainingStorage > 0
}

// Location returns the geoip location of the host.
func (h *Host) Location() geoip.Location {
	return geoip.Location{
		CountryCode: h.CountryCode,
		Latitude:    h.Latitude,
		Longitude:   h.Longitude,
	}
}

// Location returns the geoip location of the host.
func (hi *HostInfo) Location() geoip.Location {
	return geoip.Location{
		CountryCode: hi.CountryCode,
		Latitude:    hi.Latitude,
		Longitude:   hi.Longitude,
	}
}

// GoodUsability is the usability struct indicating that all checks passed.
var GoodUsability = Usability{
	Uptime:              true,
	MaxContractDuration: true,
	MaxCollateral:       true,
	ProtocolVersion:     true,
	PriceValidity:       true,
	AcceptingContracts:  true,

	QUIC:   true,
	Siamux: true,

	ContractPrice:   true,
	Collateral:      true,
	StoragePrice:    true,
	IngressPrice:    true,
	EgressPrice:     true,
	FreeSectorPrice: true,
}

// Usable returns true if all checks passed. Hosts that don't accept contracts
// are still usable for reads.
func (u Usability) Usable() bool {
	u.AcceptingContracts = true
	return u == GoodUsability
}

// FailedChecks returns a string representing all failed Usability checks.
func (u Usability) FailedChecks() []string {
	var reasons []string
	if !u.Uptime {
		reasons = append(reasons, "Uptime")
	}
	if !u.MaxContractDuration {
		reasons = append(reasons, "MaxContractDuration")
	}
	if !u.MaxCollateral {
		reasons = append(reasons, "MaxCollateral")
	}
	if !u.ProtocolVersion {
		reasons = append(reasons, "ProtocolVersion")
	}
	if !u.PriceValidity {
		reasons = append(reasons, "PriceValidity")
	}
	if !u.QUIC {
		reasons = append(reasons, "QUIC")
	}
	if !u.Siamux {
		reasons = append(reasons, "Siamux")
	}
	if !u.ContractPrice {
		reasons = append(reasons, "ContractPrice")
	}
	if !u.Collateral {
		reasons = append(reasons, "Collateral")
	}
	if !u.StoragePrice {
		reasons = append(reasons, "StoragePrice")
	}
	if !u.IngressPrice {
		reasons = append(reasons, "IngressPrice")
	}
	if !u.EgressPrice {
		reasons = append(reasons, "EgressPrice")
	}
	if !u.FreeSectorPrice {
		reasons = append(reasons, "FreeSectorPrice")
	}
	return reasons
}
