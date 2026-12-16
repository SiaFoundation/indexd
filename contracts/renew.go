package contracts

import (
	"context"
	"fmt"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/rhp/v4"
	client "go.sia.tech/indexd/client/v2"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
)

func (cm *ContractManager) performContractRenewals(ctx context.Context, period, renewWindow uint64, log *zap.Logger) error {
	bh := cm.chain.TipState().Index.Height
	minProofHeight := bh + renewWindow
	newProofHeight := bh + period

	var attempted, successful int

	// collect all contracts eligible for renewal and remember hosts that already have a retained
	// zero-size contract (renewing it would produce a zero-capacity contract); we only want to
	// keep around one such contract per host.
	var eligible []Contract
	hostsWithActiveEmptyContract := make(map[types.PublicKey]struct{})
	batchSize := 50
	for offset := 0; ; offset += batchSize {
		contracts, err := cm.store.Contracts(offset, batchSize, WithGood(true), WithRevisable(true))
		if err != nil {
			return fmt.Errorf("failed to fetch contracts for renewal: %w", err)
		}
		for _, contract := range contracts {
			if contract.ProofHeight > minProofHeight {
				// too early to renew; an empty one is the host's retained empty contract
				if contract.Size == 0 {
					hostsWithActiveEmptyContract[contract.HostKey] = struct{}{}
				}
				continue
			}
			eligible = append(eligible, contract)
		}

		if len(contracts) < batchSize {
			break
		}
	}

	// perform renewals on eligible contracts
	for _, contract := range eligible {
		log := log.With(zap.Stringer("contractID", contract.ID), zap.Stringer("host", contract.HostKey))
		if contract.Size == 0 {
			if _, ok := hostsWithActiveEmptyContract[contract.HostKey]; ok {
				log.Debug("skipping zero-size contract renewal, host already has a retained zero-size contract")
				continue
			}
		}
		attempted++
		if err := cm.renewContract(ctx, contract, newProofHeight, period, log); err != nil {
			log.Error("failed to renew contract", zap.Error(err))
			continue
		}

		// success
		successful++

		// remember that this host now has an active empty contract
		if contract.Size == 0 {
			hostsWithActiveEmptyContract[contract.HostKey] = struct{}{}
		}
	}

	log.Debug("renewals finished", zap.Int("eligible", len(eligible)), zap.Int("attempted", attempted), zap.Int("successful", successful))
	return nil
}

func (cm *ContractManager) renewContract(ctx context.Context, contract Contract, proofHeight, period uint64, log *zap.Logger) error {
	return cm.hosts.WithScannedHost(ctx, contract.HostKey, func(host hosts.Host) error {
		// calculate funding target
		fundTarget, err := cm.ContractFundTarget(ctx, host, minAllowance)
		if err != nil {
			return fmt.Errorf("failed to get fund target: %w", err)
		}
		settings := host.Settings
		if settings.Prices.TipHeight > proofHeight {
			return fmt.Errorf("cannot renew contract with proof height %d before tip height %d", proofHeight, settings.Prices.TipHeight)
		}
		duration := proofHeight + proto.ProofWindow - settings.Prices.TipHeight

		renewCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()

		lc, unlock, err := cm.cl.LockContract(renewCtx, contract.ID)
		if err != nil {
			return fmt.Errorf("failed to lock contract: %w", err)
		}
		defer unlock()

		var res rhp.RPCRenewContractResult
		var allowance, collateral types.Currency
		err = cm.rev.WithRevision(renewCtx, lc, func(rev rhp.ContractRevision) (rhp.ContractRevision, proto.Usage, error) {
			// use the revision's size, it might have changed since the contract was selected
			size := rev.Revision.Filesize

			// allowance is doubled to allow for two account funding cycles before next refresh
			var err error
			allowance, collateral, err = contractFunding(settings, size, fundTarget.Mul64(2), duration)
			if err != nil {
				return rhp.ContractRevision{}, proto.Usage{}, fmt.Errorf("failed to calculate contract funding: %w", err)
			}
			if size >= maxRenewableContractSize(settings, period) {
				// full contracts are replaced, only keep enough allowance for pruning
				// NOTE: When pruning becomes free, we can set allowance to 0
				// here and allow for funding accounts with full contracts
				// again.
				allowance, collateral = minAllowance.Mul64(2), types.ZeroCurrency
			}
			allowance = withPayoutSalt(allowance)

			cappedCollateral := collateral
			estimatedRenewal, _, err := proto.RenewContract(rev.Revision, settings.Prices, settings.WalletAddress, proto.RPCRenewContractParams{
				Allowance:   allowance,
				Collateral:  cappedCollateral,
				ContractID:  contract.ID,
				ProofHeight: proofHeight,
			})
			if err != nil {
				return rhp.ContractRevision{}, proto.Usage{}, fmt.Errorf("failed to prepare renewal: %w", err)
			}
			if estimatedRenewal.NewContract.TotalCollateral.Cmp(settings.MaxCollateral) > 0 {
				capped, underflow := settings.MaxCollateral.SubWithUnderflow(estimatedRenewal.NewContract.RiskedCollateral())
				if underflow {
					capped = types.ZeroCurrency
				}
				cappedCollateral = capped
			}

			res, err = cm.client.RenewContract(renewCtx, cm.chain, cm.signer, client.RenewContractParams{
				Prices:      settings.Prices,
				Contract:    rev,
				Allowance:   allowance,
				Collateral:  cappedCollateral,
				ProofHeight: proofHeight,
			})
			if err != nil {
				return rhp.ContractRevision{}, proto.Usage{}, err
			}

			// renewals return the old (or 'renewed') revision, the revision of the
			// renewal will be persisted in the database when the renewed contract
			// is added
			return rev, res.Usage, nil
		})
		if err != nil {
			return fmt.Errorf("failed to renew contract: %w", err)
		}

		log = log.With(zap.Stringer("newContractID", res.Contract.ID))
		if err := cm.wallet.BroadcastV2TransactionSet(res.RenewalSet.Basis, res.RenewalSet.Transactions); err != nil {
			// error is ignored as it is assumed the host has validated the transaction set.
			// It will eventually be mined or rejected. This is to prevent minor synchronization
			// differences from causing a renewal to not be registered in the database but later
			// confirmed.
			log.Warn("failed to broadcast contract renewal transaction set", zap.Error(err))
		}

		renewed := res.Contract
		minerFee := res.RenewalSet.Transactions[len(res.RenewalSet.Transactions)-1].MinerFee

		if err := cm.store.AddRenewedContract(contract.ID, renewed.ID, renewed.Revision, host.Settings.Prices.ContractPrice, minerFee, res.Usage); err != nil {
			return fmt.Errorf("failed to store renewed contract %q: %w", renewed.ID, err)
		}

		log.Info("successfully renewed contract",
			zap.Stringer("computedAllowance", allowance),
			zap.Stringer("computedCollateral", collateral),
			zap.Stringer("newRemainingAllowance", renewed.Revision.RemainingAllowance()),
			zap.Stringer("newRemainingCollateral", renewed.Revision.RemainingCollateral()))
		return nil
	})
}
