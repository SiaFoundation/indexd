package admin

import (
	"context"
	"fmt"
	"net/url"
	"sync"

	"go.sia.tech/core/consensus"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/chain"
	"go.sia.tech/coreutils/wallet"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/alerts"
	"go.sia.tech/indexd/api"
	"go.sia.tech/indexd/contracts"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/pins"
	"go.sia.tech/indexd/slabs"
	"go.sia.tech/jape"
)

// A Client provides methods for interacting with the admin API of the
// indexer.
type Client struct {
	c jape.Client

	mu      sync.Mutex
	network *consensus.Network
}

// NewClient returns a new client that can be used to interact with the admin
// API of the indexer.
func NewClient(addr, password string) *Client {
	return &Client{
		c: jape.Client{
			BaseURL:  addr,
			Password: password,
		},
	}
}

// AppConnectKeys retrieves a paginated list of application connection keys.
func (c *Client) AppConnectKeys(ctx context.Context, offset, limit int, opts ...api.URLQueryParameterOption) (keys []accounts.ConnectKey, err error) {
	values := url.Values{}
	values.Set("offset", fmt.Sprintf("%d", offset))
	values.Set("limit", fmt.Sprintf("%d", limit))
	for _, opt := range opts {
		opt(values)
	}
	err = c.c.GET(ctx, "/apps/connect/keys?"+values.Encode(), &keys)
	return
}

// ConsensusNetwork retrieves information about the consensus network.
func (c *Client) ConsensusNetwork(ctx context.Context) (*consensus.Network, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.network == nil {
		var network consensus.Network
		if err := c.c.GET(ctx, "/consensus/network", &network); err != nil {
			return nil, fmt.Errorf("failed to get consensus network: %w", err)
		}
		c.network = &network
	}
	return c.network, nil
}

// ConsensusState retrieves the current consensus state.
func (c *Client) ConsensusState(ctx context.Context) (state consensus.State, err error) {
	if err = c.c.GET(ctx, "/consensus/state", &state); err != nil {
		return consensus.State{}, fmt.Errorf("failed to get consensus state: %w", err)
	}
	state.Network, err = c.ConsensusNetwork(ctx)
	if err != nil {
		return consensus.State{}, fmt.Errorf("failed to get consensus network: %w", err)
	}
	return
}

// AppConnectKey retrieves the given application key.
func (c *Client) AppConnectKey(ctx context.Context, key string) (connectKey accounts.ConnectKey, err error) {
	err = c.c.GET(ctx, fmt.Sprintf("/apps/connect/keys/%s", key), &connectKey)
	return
}

// DeleteAppConnectKey removes the application connection key with the given key.
func (c *Client) DeleteAppConnectKey(ctx context.Context, key string) (err error) {
	err = c.c.DELETE(ctx, fmt.Sprintf("/apps/connect/keys/%s", key))
	return
}

// AddAppConnectKey adds a new application connection key.
// If the key field in the request is empty, a random key will be generated.
func (c *Client) AddAppConnectKey(ctx context.Context, req accounts.AppConnectKeyRequest) (key accounts.ConnectKey, err error) {
	err = c.c.POST(ctx, "/apps/connect/keys", req, &key)
	return
}

// UpdateAppConnectKey updates an existing application connection key.
func (c *Client) UpdateAppConnectKey(ctx context.Context, req accounts.AppConnectKeyRequest) error {
	return c.c.PUT(ctx, "/apps/connect/keys", req)
}

// PreAuthorizedKeys retrieves a paginated list of pre-authorized keys.
func (c *Client) PreAuthorizedKeys(ctx context.Context, offset, limit int) (keys []accounts.PreAuthorizedKey, err error) {
	values := url.Values{}
	values.Set("offset", fmt.Sprintf("%d", offset))
	values.Set("limit", fmt.Sprintf("%d", limit))
	err = c.c.GET(ctx, "/apps/preauthorized/keys?"+values.Encode(), &keys)
	return
}

// PreAuthorizedKey retrieves a pre-authorized key by its public key.
func (c *Client) PreAuthorizedKey(ctx context.Context, publicKey types.PublicKey) (preAuthorizedKey accounts.PreAuthorizedKey, err error) {
	err = c.c.GET(ctx, fmt.Sprintf("/apps/preauthorized/keys/%s", publicKey), &preAuthorizedKey)
	return
}

// AddPreAuthorizedKey registers a client-generated pre-authorized public key.
func (c *Client) AddPreAuthorizedKey(ctx context.Context, req accounts.PreAuthorizedKeyRequest) (key accounts.PreAuthorizedKey, err error) {
	err = c.c.POST(ctx, "/apps/preauthorized/keys", req, &key)
	return
}

// DeletePreAuthorizedKey deletes a pre-authorized key by its public key.
func (c *Client) DeletePreAuthorizedKey(ctx context.Context, publicKey types.PublicKey) error {
	return c.c.DELETE(ctx, fmt.Sprintf("/apps/preauthorized/keys/%s", publicKey))
}

// RegisterAppKey registers an app key with the given connect key.
func (c *Client) RegisterAppKey(ctx context.Context, req RegisterAppKeyRequest) error {
	return c.c.POST(ctx, "/apps/register", req, nil)
}

// Quotas retrieves a paginated list of quotas.
func (c *Client) Quotas(ctx context.Context, offset, limit int) (quotas []accounts.Quota, err error) {
	values := url.Values{}
	values.Set("offset", fmt.Sprintf("%d", offset))
	values.Set("limit", fmt.Sprintf("%d", limit))
	err = c.c.GET(ctx, "/quotas?"+values.Encode(), &quotas)
	return
}

// Quota retrieves a single quota by its key.
func (c *Client) Quota(ctx context.Context, key string) (quota accounts.Quota, err error) {
	err = c.c.GET(ctx, fmt.Sprintf("/quotas/%s", url.PathEscape(key)), &quota)
	return
}

// PutQuota creates or updates a quota.
func (c *Client) PutQuota(ctx context.Context, key string, req accounts.PutQuotaRequest) error {
	return c.c.PUT(ctx, fmt.Sprintf("/quotas/%s", url.PathEscape(key)), req)
}

// DeleteQuota deletes a quota by its key.
func (c *Client) DeleteQuota(ctx context.Context, key string) (err error) {
	err = c.c.DELETE(ctx, fmt.Sprintf("/quotas/%s", url.PathEscape(key)))
	return
}

// Account returns the account with the given public key.
func (c *Client) Account(ctx context.Context, ak types.PublicKey) (account accounts.Account, err error) {
	err = c.c.GET(ctx, fmt.Sprintf("/account/%s", ak), &account)
	return
}

// DeleteAccount removes the account with the given public key.
func (c *Client) DeleteAccount(ctx context.Context, acc proto.Account) (err error) {
	err = c.c.DELETE(ctx, fmt.Sprintf("/account/%s", acc))
	return
}

// UpdateAccount updates the non-nil fields of the given account.
func (c *Client) UpdateAccount(ctx context.Context, ak types.PublicKey, updates accounts.UpdateAccountRequest) error {
	return c.c.PATCH(ctx, fmt.Sprintf("/account/%s", ak), updates, nil)
}

// PruneSlabs prunes all pinned slabs of the given account not currently
// connected to an object. Use api.WithBefore to override the default cutoff
// (72 hours ago).
func (c *Client) PruneSlabs(ctx context.Context, ak types.PublicKey, opts ...api.URLQueryParameterOption) error {
	values := url.Values{}
	for _, opt := range opts {
		opt(values)
	}
	path := fmt.Sprintf("/account/%s/slabs/prune", ak)
	if q := values.Encode(); q != "" {
		path += "?" + q
	}
	return c.c.POST(ctx, path, nil, nil)
}

// Accounts returns all accounts registered in the indexer.
func (c *Client) Accounts(ctx context.Context, opts ...api.URLQueryParameterOption) (accounts []accounts.Account, err error) {
	values := url.Values{}
	for _, opt := range opts {
		opt(values)
	}
	err = c.c.GET(ctx, "/accounts?"+values.Encode(), &accounts)
	return
}

// Alerts returns registered alerts.
func (c *Client) Alerts(ctx context.Context, opts ...AlertQueryParameterOption) (alerts []alerts.Alert, err error) {
	values := url.Values{}
	for _, opt := range opts {
		opt(values)
	}
	err = c.c.GET(ctx, "/alerts?"+values.Encode(), &alerts)
	return
}

// Alert returns an individual alert.
func (c *Client) Alert(ctx context.Context, id types.Hash256) (alert alerts.Alert, err error) {
	err = c.c.GET(ctx, fmt.Sprintf("/alerts/%s", id), &alert)
	return
}

// DismissAlerts dismisses registered alerts.
func (c *Client) DismissAlerts(ctx context.Context, ids ...types.Hash256) (err error) {
	err = c.c.POST(ctx, "/alerts/dismiss", ids, nil)
	return
}

// Contract returns the contract with the given ID.
func (c *Client) Contract(ctx context.Context, contractID types.FileContractID) (contract contracts.Contract, err error) {
	err = c.c.GET(ctx, fmt.Sprintf("/contract/%s", contractID), &contract)
	return
}

// DeleteContract deletes the contract with the given ID.
func (c *Client) DeleteContract(ctx context.Context, contractID types.FileContractID) (err error) {
	err = c.c.DELETE(ctx, fmt.Sprintf("/contract/%s", contractID))
	return
}

// Contracts returns all contracts known to the indexer, optionally filtered by
// the given query options.
func (c *Client) Contracts(ctx context.Context, opts ...ContractQueryParameterOption) (contracts []contracts.Contract, err error) {
	values := url.Values{}
	for _, opt := range opts {
		opt(values)
	}
	err = c.c.GET(ctx, "/contracts?"+values.Encode(), &contracts)
	return
}

// SyncerConnect adds the address as a peer of the syncer.
func (c *Client) SyncerConnect(addr string) (err error) {
	err = c.c.POST(context.Background(), "/syncer/connect", addr, nil)
	return
}

// TxpoolRecommendedFee returns the recommended fee (per weight unit) to ensure
// a high probability of inclusion in the next block.
func (c *Client) TxpoolRecommendedFee() (resp types.Currency, err error) {
	err = c.c.GET(context.Background(), "/txpool/recommendedfee", &resp)
	return
}

// State returns the current state of the indexer.
func (c *Client) State(ctx context.Context) (state State, err error) {
	err = c.c.GET(ctx, "/state", &state)
	return
}

// ExplorerSiacoinExchangeRate returns the exchange rate for the given currency.
func (c *Client) ExplorerSiacoinExchangeRate(ctx context.Context, currency string) (rate float64, err error) {
	err = c.c.GET(ctx, fmt.Sprintf("/explorer/exchange-rate/siacoin/%s", currency), &rate)
	return
}

// Host returns information about a particular host known to the indexer.
func (c *Client) Host(ctx context.Context, hostKey types.PublicKey) (h hosts.Host, err error) {
	err = c.c.GET(ctx, fmt.Sprintf("/host/%s", hostKey), &h)
	return
}

// ImportHost adds a host and its network addresses to the indexer, replacing
// the addresses of a host that is already known and queueing it for the next
// scan.
func (c *Client) ImportHost(ctx context.Context, hostKey types.PublicKey, addresses []chain.NetAddress) (h hosts.Host, err error) {
	err = c.c.POST(ctx, "/hosts", HostImportRequest{
		PublicKey: hostKey,
		Addresses: addresses,
	}, &h)
	return
}

// ScanHost triggers a manual host scan.
func (c *Client) ScanHost(ctx context.Context, hostKey types.PublicKey) (resp hosts.Host, err error) {
	err = c.c.POST(ctx, fmt.Sprintf("/host/%s/scan", hostKey), nil, &resp)
	return
}

// ScanHosts triggers a scan of the hosts that are due to be scanned. If force
// is true, all hosts are scanned regardless of when their next scan is
// scheduled.
func (c *Client) ScanHosts(ctx context.Context, force bool) error {
	values := url.Values{}
	values.Set("force", fmt.Sprint(force))
	return c.c.POST(ctx, "/hosts/scan?"+values.Encode(), nil, nil)
}

// ResetHostLostSectors resets the lost sectors count for the given host.
func (c *Client) ResetHostLostSectors(ctx context.Context, hostKey types.PublicKey) (err error) {
	err = c.c.POST(ctx, fmt.Sprintf("/host/%s/lostsectors/reset", hostKey), nil, nil)
	return
}

// Hosts returns all hosts known to the indexer.
func (c *Client) Hosts(ctx context.Context, opts ...HostQueryParameterOption) (hosts []hosts.Host, err error) {
	values := url.Values{}
	for _, opt := range opts {
		opt(values)
	}
	err = c.c.GET(ctx, "/hosts?"+values.Encode(), &hosts)
	return
}

// HostsBlocklist returns the host key of all hosts on the blocklist.
func (c *Client) HostsBlocklist(ctx context.Context, opts ...api.URLQueryParameterOption) (blocklist []types.PublicKey, err error) {
	values := url.Values{}
	for _, opt := range opts {
		opt(values)
	}
	err = c.c.GET(ctx, "/hosts/blocklist?"+values.Encode(), &blocklist)
	return
}

// HostsBlocklistAdd adds the given host keys to the blocklist.
func (c *Client) HostsBlocklistAdd(ctx context.Context, hostKeys []types.PublicKey, reasons []string) (err error) {
	err = c.c.PUT(ctx, "/hosts/blocklist", HostsBlocklistRequest{
		HostKeys: hostKeys,
		Reasons:  reasons,
	})
	return
}

// HostsBlocklistRemove removes the host with given host key from the blocklist.
func (c *Client) HostsBlocklistRemove(ctx context.Context, hostKey types.PublicKey) (err error) {
	err = c.c.DELETE(ctx, fmt.Sprintf("/hosts/blocklist/%s", hostKey))
	return
}

// ObjectAccounts returns the accounts that have pinned an object with the given
// key, along with their connect keys. Space pins include the space key and its
// owner's account.
func (c *Client) ObjectAccounts(ctx context.Context, objectKey types.Hash256, opts ...api.URLQueryParameterOption) (objectAccounts []slabs.ObjectAccount, err error) {
	values := url.Values{}
	for _, opt := range opts {
		opt(values)
	}
	err = c.c.GET(ctx, fmt.Sprintf("/object/%s/accounts?%s", objectKey, values.Encode()), &objectAccounts)
	return
}

// ObjectsBlocklist returns the objects on the blocklist.
func (c *Client) ObjectsBlocklist(ctx context.Context, opts ...api.URLQueryParameterOption) (blocklist []slabs.BlockedObject, err error) {
	values := url.Values{}
	for _, opt := range opts {
		opt(values)
	}
	err = c.c.GET(ctx, "/objects/blocklist?"+values.Encode(), &blocklist)
	return
}

// ObjectBlocklistAdd adds the given object key to the blocklist.
func (c *Client) ObjectBlocklistAdd(ctx context.Context, objectKey types.Hash256, reason string) (err error) {
	err = c.c.PUT(ctx, fmt.Sprintf("/objects/blocklist/%s", objectKey), ObjectBlocklistRequest{
		Reason: reason,
	})
	return
}

// ObjectBlocklistEntry returns the blocklist entry for the given object key.
func (c *Client) ObjectBlocklistEntry(ctx context.Context, objectKey types.Hash256) (blocked slabs.BlockedObject, err error) {
	err = c.c.GET(ctx, fmt.Sprintf("/objects/blocklist/%s", objectKey), &blocked)
	return
}

// ObjectBlocklistSlabs returns the slab slices of a blocked object.
func (c *Client) ObjectBlocklistSlabs(ctx context.Context, objectKey types.Hash256) (objectSlabs []slabs.SlabSlice, err error) {
	err = c.c.GET(ctx, fmt.Sprintf("/objects/blocklist/%s/slabs", objectKey), &objectSlabs)
	return
}

// ObjectBlocklistRemove removes the object with the given key from the blocklist.
func (c *Client) ObjectBlocklistRemove(ctx context.Context, objectKey types.Hash256) (err error) {
	err = c.c.DELETE(ctx, fmt.Sprintf("/objects/blocklist/%s", objectKey))
	return
}

// SettingsContracts returns the contract settings used by the contract manager.
func (c *Client) SettingsContracts(ctx context.Context) (s contracts.MaintenanceSettings, err error) {
	err = c.c.GET(ctx, "/settings/contracts", &s)
	return
}

// SettingsContractsUpdate updates the contract settings used by the contract manager.
func (c *Client) SettingsContractsUpdate(ctx context.Context, s contracts.MaintenanceSettings) (err error) {
	err = c.c.PUT(ctx, "/settings/contracts", s)
	return
}

// SettingsHosts returns the settings used by the hosts manager.
func (c *Client) SettingsHosts(ctx context.Context) (s hosts.UsabilitySettings, err error) {
	err = c.c.GET(ctx, "/settings/hosts", &s)
	return
}

// SettingsHostsUpdate updates the settings used by the hosts manager.
func (c *Client) SettingsHostsUpdate(ctx context.Context, s hosts.UsabilitySettings) (err error) {
	err = c.c.PUT(ctx, "/settings/hosts", s)
	return
}

// SettingsPricePinning returns the price pinning settings used by the pins manager.
func (c *Client) SettingsPricePinning(ctx context.Context) (s pins.PinnedSettings, err error) {
	err = c.c.GET(ctx, "/settings/pricepinning", &s)
	return
}

// SettingsPricePinningUpdate updates the price pinning settings used by the pins manager.
func (c *Client) SettingsPricePinningUpdate(ctx context.Context, s pins.PinnedSettings) (err error) {
	err = c.c.PUT(ctx, "/settings/pricepinning", s)
	return
}

// Wallet returns the state of the wallet.
func (c *Client) Wallet(ctx context.Context) (resp WalletResponse, err error) {
	err = c.c.GET(ctx, "/wallet", &resp)
	return
}

// WalletPending returns transactions that are not yet confirmed.
func (c *Client) WalletPending(ctx context.Context) (events []wallet.Event, err error) {
	err = c.c.GET(ctx, "/wallet/pending", &events)
	return
}

// WalletEvents returns all events relevant to the wallet.
func (c *Client) WalletEvents(ctx context.Context, opts ...api.URLQueryParameterOption) (events []wallet.Event, err error) {
	values := url.Values{}
	for _, opt := range opts {
		opt(values)
	}
	err = c.c.GET(ctx, "/wallet/events?"+values.Encode(), &events)
	return
}

// WalletEvent returns the event with the given ID.
func (c *Client) WalletEvent(ctx context.Context, id types.Hash256) (resp wallet.Event, err error) {
	err = c.c.GET(ctx, fmt.Sprintf("/wallet/events/%s", id), &resp)
	return
}

// WalletSendSiacoins sends siacoins to the specified address. If subtractFee is
// true, the miner fee is subtracted from the amount. If useUnconfirmedTxns the
// transaction might be funded with outputs that have not yet been confirmed.
func (c *Client) WalletSendSiacoins(ctx context.Context, address types.Address, amount types.Currency, subtractFee, useUnconfirmed bool) (id types.TransactionID, err error) {
	err = c.c.POST(ctx, "/wallet/send", WalletSendSiacoinsRequest{
		Address:          address,
		Amount:           amount,
		SubtractMinerFee: subtractFee,
		UseUnconfirmed:   useUnconfirmed,
	}, &id)
	return
}

// DeleteSlab deletes all objects referencing the given slab. Only available in
// debug mode.
func (c *Client) DeleteSlab(ctx context.Context, slabID slabs.SlabID) error {
	return c.c.DELETE(ctx, fmt.Sprintf("/debug/slab/%s", slabID))
}

// PruneAccounts prunes orphaned slabs for all accounts. Only available in
// debug mode. Use api.WithBefore to override the default cutoff (72 hours ago).
func (c *Client) PruneAccounts(ctx context.Context, opts ...api.URLQueryParameterOption) error {
	values := url.Values{}
	for _, opt := range opts {
		opt(values)
	}
	path := "/debug/slabs/prune"
	if q := values.Encode(); q != "" {
		path += "?" + q
	}
	return c.c.POST(ctx, path, nil, nil)
}

// StatsAccounts returns statistics about the accounts registered on the
// indexer.
func (c *Client) StatsAccounts(ctx context.Context) (resp AccountStatsResponse, err error) {
	err = c.c.GET(ctx, "/stats/accounts", &resp)
	return
}

// StatsConnectKeys returns statistics about the connect keys registered on the
// indexer.
func (c *Client) StatsConnectKeys(ctx context.Context) (resp ConnectKeyStatsResponse, err error) {
	err = c.c.GET(ctx, "/stats/connectkeys", &resp)
	return
}

// StatsApps returns per-app statistics for all apps.
func (c *Client) StatsApps(ctx context.Context, offset, limit int) (resp AppStatsResponse, err error) {
	values := url.Values{}
	values.Set("offset", fmt.Sprintf("%d", offset))
	values.Set("limit", fmt.Sprintf("%d", limit))
	err = c.c.GET(ctx, "/stats/apps?"+values.Encode(), &resp)
	return
}

// StatsContracts returns statistics about the contracts managed by the indexer.
func (c *Client) StatsContracts(ctx context.Context) (resp ContractsStatsResponse, err error) {
	err = c.c.GET(ctx, "/stats/contracts", &resp)
	return
}

// StatsHosts returns aggregated statistics about all hosts.
func (c *Client) StatsHosts(ctx context.Context) (resp AggregatedHostStatsResponse, err error) {
	err = c.c.GET(ctx, "/stats/hosts", &resp)
	return
}

// StatsHostsDetailed returns statistics about the hosts managed by the indexer.
func (c *Client) StatsHostsDetailed(ctx context.Context, offset, limit int) (resp HostStatsResponse, err error) {
	values := url.Values{}
	values.Set("offset", fmt.Sprintf("%d", offset))
	values.Set("limit", fmt.Sprintf("%d", limit))
	err = c.c.GET(ctx, "/stats/hosts/detailed?"+values.Encode(), &resp)
	return
}

// StatsObjects returns statistics about the objects tracked by the indexer.
func (c *Client) StatsObjects(ctx context.Context) (resp ObjectStatsResponse, err error) {
	err = c.c.GET(ctx, "/stats/objects", &resp)
	return
}

// StatsSectors returns statistics about the sectors managed by the indexer.
func (c *Client) StatsSectors(ctx context.Context) (resp SectorsStatsResponse, err error) {
	err = c.c.GET(ctx, "/stats/sectors", &resp)
	return
}

// MigrationBatch fetches a batch of unhealthy slabs together with the
// migration state needed to migrate them, starting from the given cursor. A
// returned NextCursor of 0 means there are no more unhealthy slabs to migrate.
// It is a POST because fetching a batch claims the returned slabs for the
// duration of the repair backoff. It is used by remote nodes.
func (c *Client) MigrationBatch(ctx context.Context, cursor int64, limit int) (batch slabs.MigrationBatch, err error) {
	if limit > api.MaxLimit {
		limit = api.MaxLimit
	}
	values := url.Values{}
	values.Set("cursor", fmt.Sprintf("%d", cursor))
	values.Set("limit", fmt.Sprintf("%d", limit))
	err = c.c.POST(ctx, "/migrations/batch?"+values.Encode(), nil, &batch)
	return
}

// ApplyMigrationResults reports the outcomes of migrations to the primary node
// so it can persist them. It is used by remote nodes.
func (c *Client) ApplyMigrationResults(ctx context.Context, results []slabs.MigrationResult) error {
	return c.c.POST(ctx, "/migrations/results", results, nil)
}
