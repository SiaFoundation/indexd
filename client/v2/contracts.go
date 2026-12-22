package client

import (
	"context"
	"fmt"
	"time"

	"go.sia.tech/core/consensus"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/rhp/v4"
)

// A ChainManager provides access to the current consensus state
// and mempool.
type ChainManager interface {
	BestIndex(height uint64) (types.ChainIndex, bool)
	State(id types.BlockID) (consensus.State, bool)
	TipState() consensus.State
	// V2TransactionSet returns the full transaction set and basis necessary
	// for broadcasting a transaction. The transaction will be updated if
	// the provided basis does not match the current tip. The transaction set
	// includes the parents and the transaction itself in an order valid
	// for broadcasting.
	V2TransactionSet(basis types.ChainIndex, txn types.V2Transaction) (types.ChainIndex, []types.V2Transaction, error)
}

type (
	// FormContractParams contains the parameters for forming a new contract.
	FormContractParams struct {
		// Prices must be the same prices used to calculate the allowance and
		// collateral.
		Prices  proto.HostPrices
		HostKey types.PublicKey
		proto.RPCFormContractParams
	}

	// RefreshContractParams contains the parameters for refreshing an existing contract.
	RefreshContractParams struct {
		// Prices must be the same prices used to calculate the allowance and
		// collateral.
		Prices     proto.HostPrices
		Contract   rhp.ContractRevision
		Allowance  types.Currency
		Collateral types.Currency
	}

	// RenewContractParams contains the parameters for renewing an existing contract.
	RenewContractParams struct {
		// Prices must be the same prices used to calculate the allowance and
		// collateral.
		Prices      proto.HostPrices
		Contract    rhp.ContractRevision
		Allowance   types.Currency
		Collateral  types.Currency
		ProofHeight uint64
	}
)

// FormContract forms a new contract with the specified host.
func (c *Client) FormContract(ctx context.Context, chain ChainManager, signer rhp.FormContractSigner, params FormContractParams) (result rhp.RPCFormContractResult, err error) {
	// validate before dialing so expired or invalidly signed prices don't
	// count as a failed RPC
	if err := params.Prices.Validate(params.HostKey); err != nil {
		return rhp.RPCFormContractResult{}, fmt.Errorf("invalid host prices: %w", err)
	}

	done, err := c.tg.Add()
	if err != nil {
		return rhp.RPCFormContractResult{}, err
	}
	defer done()

	err = c.rpcFn(ctx, params.HostKey, func(ctx context.Context, transport rhp.TransportClient) error {
		// the wallet address isn't covered by the prices and doesn't affect
		// the allowance or collateral, use the host's current one so both
		// sides build the same contract
		settings, err := c.refreshSettings(ctx, params.HostKey, transport)
		if err != nil {
			return fmt.Errorf("failed to refresh host settings: %w", err)
		}
		result, err = rhp.RPCFormContract(ctx, transport, chain, signer, chain.TipState(), params.Prices, params.HostKey, settings.WalletAddress, params.RPCFormContractParams)
		return err
	})
	return
}

// RefreshContract refreshes an existing contract with the specified host.
func (c *Client) RefreshContract(ctx context.Context, chain ChainManager, signer rhp.FormContractSigner, params RefreshContractParams) (result rhp.RPCRefreshContractResult, err error) {
	// validate before dialing so expired or invalidly signed prices don't
	// count as a failed RPC
	revision := params.Contract.Revision
	if err := params.Prices.Validate(revision.HostPublicKey); err != nil {
		return rhp.RPCRefreshContractResult{}, fmt.Errorf("invalid host prices: %w", err)
	}

	done, err := c.tg.Add()
	if err != nil {
		return rhp.RPCRefreshContractResult{}, err
	}
	defer done()

	rpcParams := proto.RPCRefreshContractParams{
		ContractID: params.Contract.ID,
		Allowance:  params.Allowance,
		Collateral: params.Collateral,
	}

	err = c.rpcFn(ctx, revision.HostPublicKey, func(ctx context.Context, transport rhp.TransportClient) error {
		// the wallet address isn't covered by the prices and doesn't affect
		// the allowance or collateral, use the host's current one so both
		// sides build the same contract
		settings, err := c.refreshSettings(ctx, revision.HostPublicKey, transport)
		if err != nil {
			return fmt.Errorf("failed to refresh host settings: %w", err)
		}
		result, err = rhp.RPCRefreshContractPartialRollover(ctx, transport, chain, signer, chain.TipState(), params.Prices, settings.WalletAddress, revision, rpcParams)
		return err
	})
	return
}

// RenewContract renews an existing contract with the specified host.
func (c *Client) RenewContract(ctx context.Context, chain ChainManager, signer rhp.FormContractSigner, params RenewContractParams) (result rhp.RPCRenewContractResult, err error) {
	// validate before dialing so expired or invalidly signed prices don't
	// count as a failed RPC
	revision := params.Contract.Revision
	if err := params.Prices.Validate(revision.HostPublicKey); err != nil {
		return rhp.RPCRenewContractResult{}, fmt.Errorf("invalid host prices: %w", err)
	}

	done, err := c.tg.Add()
	if err != nil {
		return rhp.RPCRenewContractResult{}, err
	}
	defer done()

	rpcParams := proto.RPCRenewContractParams{
		ContractID:  params.Contract.ID,
		Allowance:   params.Allowance,
		Collateral:  params.Collateral,
		ProofHeight: params.ProofHeight,
	}

	err = c.rpcFn(ctx, revision.HostPublicKey, func(ctx context.Context, transport rhp.TransportClient) error {
		// the wallet address isn't covered by the prices and doesn't affect
		// the allowance or collateral, use the host's current one so both
		// sides build the same contract
		settings, err := c.refreshSettings(ctx, revision.HostPublicKey, transport)
		if err != nil {
			return fmt.Errorf("failed to refresh host settings: %w", err)
		}
		result, err = rhp.RPCRenewContract(ctx, transport, chain, signer, chain.TipState(), params.Prices, settings.WalletAddress, revision, rpcParams)
		return err
	})
	return
}

// LatestRevision fetches the latest revision of the specified contract from the host.
func (c *Client) LatestRevision(ctx context.Context, chain ChainManager, hostKey, renterKey types.PublicKey, contractID types.FileContractID) (resp proto.RPCLatestRevisionResponse, err error) {
	done, err := c.tg.Add()
	if err != nil {
		return proto.RPCLatestRevisionResponse{}, err
	}
	defer done()

	err = c.rpcFn(ctx, hostKey, func(ctx context.Context, transport rhp.TransportClient) error {
		resp, err = rhp.RPCLatestRevision(ctx, transport, chain.TipState(), renterKey, contractID)
		return err
	})
	return
}

// SectorRoots fetches the sector roots from the contract on the host.
func (c *Client) SectorRoots(ctx context.Context, signer rhp.ContractSigner, chain ChainManager, contract rhp.ContractRevision, offset, length uint64) (result rhp.RPCSectorRootsResult, err error) {
	done, err := c.tg.Add()
	if err != nil {
		return rhp.RPCSectorRootsResult{}, err
	}
	defer done()

	err = c.rpcFn(ctx, contract.Revision.HostPublicKey, func(ctx context.Context, transport rhp.TransportClient) error {
		settings, _, err := c.settings(ctx, contract.Revision.HostPublicKey, transport)
		if err != nil {
			return fmt.Errorf("failed to get host prices: %w", err)
		}
		result, err = rhp.RPCSectorRoots(ctx, transport, chain.TipState(), settings.Prices, signer, contract, offset, length)
		return err
	})
	return
}

// FreeSectors frees the specified sectors from the contract on the host.
func (c *Client) FreeSectors(ctx context.Context, signer rhp.ContractSigner, chain ChainManager, contract rhp.ContractRevision, indices []uint64) (result rhp.RPCFreeSectorsResult, err error) {
	done, err := c.tg.Add()
	if err != nil {
		return rhp.RPCFreeSectorsResult{}, err
	}
	defer done()

	err = c.rpcFn(ctx, contract.Revision.HostPublicKey, func(ctx context.Context, transport rhp.TransportClient) error {
		settings, _, err := c.settings(ctx, contract.Revision.HostPublicKey, transport)
		if err != nil {
			return fmt.Errorf("failed to get host prices: %w", err)
		}
		result, err = rhp.RPCFreeSectors(ctx, transport, signer, chain.TipState(), settings.Prices, contract, indices)
		return err
	})
	return
}

// AppendSectors appends sectors to the specified contract on the host.
func (c *Client) AppendSectors(ctx context.Context, signer rhp.ContractSigner, chain ChainManager, revision rhp.ContractRevision, sectors []types.Hash256) (res rhp.RPCAppendSectorsResult, err error) {
	done, err := c.tg.Add()
	if err != nil {
		return rhp.RPCAppendSectorsResult{}, err
	}
	defer done()

	err = c.rpcFn(ctx, revision.Revision.HostPublicKey, func(ctx context.Context, transport rhp.TransportClient) error {
		hostKey := revision.Revision.HostPublicKey
		settings, _, err := c.settings(ctx, hostKey, transport)
		if err != nil {
			return fmt.Errorf("failed to get host prices: %w", err)
		}
		tipState := chain.TipState()
		if c.checkPricesHeight(settings.Prices, tipState.Index.Height) != nil {
			settings, err = c.refreshSettings(ctx, hostKey, transport)
			if err != nil {
				return fmt.Errorf("failed to refresh host prices: %w", err)
			}
		}
		if err := c.checkPricesHeight(settings.Prices, tipState.Index.Height); err != nil {
			return err
		}
		res, err = rhp.RPCAppendSectors(ctx, transport, signer, tipState, settings.Prices, revision, sectors)
		return err
	})
	return
}

// ReplenishAccounts replenishes the specified accounts on the host using the
// provided contract.
//
// The balance of each account will be topped up to the target balance and the
// amount of funds added to each account will be returned in the result in the
// same order as the provided accounts.
func (c *Client) ReplenishAccounts(ctx context.Context, signer rhp.ContractSigner, chain ChainManager, params rhp.RPCReplenishAccountsParams) (result rhp.RPCReplenishAccountsResult, err error) {
	done, err := c.tg.Add()
	if err != nil {
		return rhp.RPCReplenishAccountsResult{}, err
	}
	defer done()

	err = c.rpcFn(ctx, params.Contract.Revision.HostPublicKey, func(ctx context.Context, transport rhp.TransportClient) error {
		result, err = rhp.RPCReplenishAccounts(ctx, transport, params, chain.TipState(), signer)
		return err
	})
	return
}

// AttachPools attaches pools to accounts on the specified host.
func (c *Client) AttachPools(ctx context.Context, hostKey types.PublicKey, inputs []rhp.PoolAttachInput, validity time.Duration) error {
	done, err := c.tg.Add()
	if err != nil {
		return err
	}
	defer done()

	return c.rpcFn(ctx, hostKey, func(ctx context.Context, transport rhp.TransportClient) error {
		return rhp.RPCAttachPools(ctx, transport, inputs, validity)
	})
}

// ReplenishPools replenishes the specified pools on the host using the
// provided contract.
func (c *Client) ReplenishPools(ctx context.Context, signer rhp.ContractSigner, chain ChainManager, params rhp.RPCReplenishPoolsParams) (result rhp.RPCReplenishPoolsResult, err error) {
	done, err := c.tg.Add()
	if err != nil {
		return rhp.RPCReplenishPoolsResult{}, err
	}
	defer done()

	err = c.rpcFn(ctx, params.Contract.Revision.HostPublicKey, func(ctx context.Context, transport rhp.TransportClient) error {
		result, err = rhp.RPCReplenishPools(ctx, transport, params, chain.TipState(), signer)
		return err
	})
	return
}
