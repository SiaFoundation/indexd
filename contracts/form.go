package contracts

import (
	"context"
	"errors"
	"fmt"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/coreutils/wallet"
	client "go.sia.tech/indexd/client/v2"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
)

const (
	// minContractGrowthRate is the minimum expected growth rate
	// for contracts used when calculating funding. Lowering
	// this value will mean contracts will need to be refreshed
	// more frequently. 256 GiB is a good trade off between initial
	// cost to both parties and the frequency of refreshes.
	minContractGrowthRate = 256 << 30

	// maxContractGrowthRate is the maximum additional data
	// allowed when adding funds for refresh or renews. This
	// means contracts will not grow exponentially as more data
	// is uploaded. Decreasing this will mean contracts
	// will need to be refreshed more frequently. Increasing
	// this will mean large contracts will be more expensive.
	// 1 TiB is a good trade off between cost and frequency of
	// refreshes due to how long it would take to reasonably upload
	// that amount of data with a 10 Gbps connection.
	maxContractGrowthRate = 1 << 40
)

var (
	// minAllowance is the minimum allowance the
	// renter will use when forming, refreshing, or renewing a
	// contract. This is because account funding is done using
	// 1 SC increments.
	minAllowance = types.Siacoins(10) // 10 SC
	// minHostCollateral is the minimum collateral the
	// renter will request when forming, refreshing, or renewing a
	// contract.
	minHostCollateral = types.Siacoins(1)
	// maxContractAmount bounds the costs and collateral the renter
	// calculates when forming, refreshing, or renewing a contract.
	// It is far above the siacoin supply, so it never limits a
	// contract that can actually be funded, but it is low enough
	// that summing a contract's outputs can't overflow.
	maxContractAmount = types.Siacoins(1).Mul64(1e13) // 10 trillion SC
)

type (
	formContractSigner struct {
		renterKey types.PrivateKey
		w         Wallet
	}
)

// NewFormContractSigner implements the rhp.FormContractSigner interface by
// wrapping a wallet.
func NewFormContractSigner(w Wallet, renterKey types.PrivateKey) rhp.FormContractSigner {
	return &formContractSigner{
		renterKey: renterKey,
		w:         w,
	}
}

func (s *formContractSigner) FundV2Transaction(txn *types.V2Transaction, amount types.Currency) (types.ChainIndex, []int, error) {
	return s.w.FundV2Transaction(txn, amount, false)
}

func (s *formContractSigner) RecommendedFee() types.Currency {
	return s.w.RecommendedFee()
}

func (s *formContractSigner) ReleaseInputs(txns []types.V2Transaction) {
	s.w.ReleaseInputs(nil, txns)
}

func (s *formContractSigner) SignHash(h types.Hash256) types.Signature {
	return s.renterKey.SignHash(h)
}

func (s *formContractSigner) SignV2Inputs(txn *types.V2Transaction, toSign []int) {
	s.w.SignV2Inputs(txn, toSign)
}

func withinGougingLeeway(cost, limit types.Currency) bool {
	// cost must be 20% lower than the limit, a cost that overflows is
	// considered too high and a limit that overflows can't be reached
	scaledCost, overflow := cost.Mul64WithOverflow(10)
	if overflow {
		return true
	}
	scaledLimit, overflow := limit.Mul64WithOverflow(8)
	return !overflow && scaledCost.Cmp(scaledLimit) > 0
}

type candidateContract struct {
	host                  hosts.Host
	contract              Contract
	goodForRefresh        error
	goodForFundingRefresh error
	goodForFunding        error
	goodForAppend         error
}

func (cm *ContractManager) formContract(ctx context.Context, host types.PublicKey, period uint64, fundTarget types.Currency, log *zap.Logger) error {
	return cm.hosts.WithScannedHost(ctx, host, func(host hosts.Host) error {
		if !host.IsGood() {
			return errors.New("host is not good")
		}
		allowance, collateral, err := contractFunding(host.Settings, 0, fundTarget, period+proto.ProofWindow) // duration should be extended until expiration height
		if err != nil {
			return fmt.Errorf("failed to calculate contract funding: %w", err)
		}
		formationCtx, cancel := context.WithTimeout(ctx, 5*time.Minute) // note: broadcasting on the host-side can block for up to a minute by default
		defer cancel()

		res, err := cm.client.FormContract(formationCtx, cm.chain, cm.signer, client.FormContractParams{
			HostKey: host.PublicKey,
			Prices:  host.Settings.Prices,
			RPCFormContractParams: proto.RPCFormContractParams{
				RenterPublicKey: cm.renterKey,
				RenterAddress:   cm.wallet.Address(),
				Allowance:       allowance,
				Collateral:      collateral,
				ProofHeight:     cm.chain.TipState().Index.Height + period,
			},
		})
		if err != nil {
			return fmt.Errorf("failed to form contract: %w", err)
		}
		log := log.With(zap.Stringer("contractID", res.Contract.ID))
		if err := cm.wallet.BroadcastV2TransactionSet(res.FormationSet.Basis, res.FormationSet.Transactions); err != nil {
			// error is ignored as it is assumed the host has validated the transaction set.
			// It will eventually be mined or rejected. This is to prevent minor synchronization
			// differences from causing a renewal to not be registered in the database but later
			// confirmed.
			log.Warn("failed to broadcast contract formation transaction set", zap.Error(err))
		}

		contract := res.Contract
		minerFee := res.FormationSet.Transactions[len(res.FormationSet.Transactions)-1].MinerFee
		err = cm.store.AddFormedContract(host.PublicKey, contract.ID, contract.Revision, host.Settings.Prices.ContractPrice, allowance, minerFee, res.Usage)
		if err != nil {
			return fmt.Errorf("failed to add formed contract: %w", err)
		}

		log.Debug("successfully formed contract",
			zap.Stringer("allowance", contract.Revision.RemainingAllowance()),
			zap.Stringer("collateral", contract.Revision.RemainingCollateral()))
		return nil
	})
}

func (cm *ContractManager) refreshContract(ctx context.Context, contract Contract, fundTarget types.Currency, log *zap.Logger) error {
	return cm.hosts.WithScannedHost(ctx, contract.HostKey, func(host hosts.Host) error {
		if !host.IsGood() {
			return errors.New("host is not good")
		}
		refreshCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()

		if contract.ProofHeight <= host.Settings.Prices.TipHeight {
			return fmt.Errorf("contract is expired and cannot be refreshed")
		}

		duration := contract.ExpirationHeight - host.Settings.Prices.TipHeight

		lc, unlock, err := cm.cl.LockContract(refreshCtx, contract.ID)
		if err != nil {
			return fmt.Errorf("failed to lock contract: %w", err)
		}
		defer unlock()

		var res rhp.RPCRefreshContractResult
		err = cm.rev.WithRevision(refreshCtx, lc, func(rev rhp.ContractRevision) (rhp.ContractRevision, proto.Usage, error) {
			if host.Settings.ProtocolVersion.Cmp(rhp.ProtocolVersion500) < 0 {
				return rhp.ContractRevision{}, proto.Usage{}, fmt.Errorf("host does not support contract refresh, protocol version %s < %s", host.Settings.ProtocolVersion, rhp.ProtocolVersion500)
			}

			allowance, collateral, err := contractFunding(host.Settings, rev.Revision.Filesize, fundTarget, duration)
			if err != nil {
				return rhp.ContractRevision{}, proto.Usage{}, fmt.Errorf("failed to calculate contract funding: %w", err)
			}

			cappedCollateral := collateral
			var totalCollateral types.Currency
			if host.Settings.ProtocolVersion.Cmp(rhp.ProtocolVersion502) >= 0 {
				totalCollateral = rev.Revision.RiskedCollateral().Add(cappedCollateral)
			} else {
				totalCollateral = rev.Revision.TotalCollateral.Add(cappedCollateral)
			}
			if totalCollateral.Cmp(host.Settings.MaxCollateral) > 0 {
				capped, underflow := host.Settings.MaxCollateral.SubWithUnderflow(rev.Revision.RiskedCollateral())
				if underflow {
					capped = types.ZeroCurrency
				}
				cappedCollateral = capped
			}

			res, err = cm.client.RefreshContract(refreshCtx, cm.chain, cm.signer, client.RefreshContractParams{
				Prices:     host.Settings.Prices,
				Contract:   rev,
				Allowance:  allowance,
				Collateral: cappedCollateral,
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
			return fmt.Errorf("failed to refresh contract: %w", err)
		}
		log := log.With(zap.Stringer("newContractID", res.Contract.ID))
		if err := cm.wallet.BroadcastV2TransactionSet(res.RenewalSet.Basis, res.RenewalSet.Transactions); err != nil {
			// error is ignored as it is assumed the host has validated the transaction set.
			// It will eventually be mined or rejected. This is to prevent minor synchronization
			// differences from causing a renewal to not be registered in the database but later
			// confirmed.
			log.Warn("failed to broadcast contract refresh transaction set", zap.Error(err))
		}
		renewed := res.Contract
		minerFee := res.RenewalSet.Transactions[len(res.RenewalSet.Transactions)-1].MinerFee

		if err := cm.store.AddRenewedContract(contract.ID, renewed.ID, renewed.Revision, host.Settings.Prices.ContractPrice, minerFee, res.Usage); err != nil {
			return fmt.Errorf("failed to store refreshed contract %q: %w", renewed.ID, err)
		}

		log.Debug("successfully refreshed contract",
			zap.Stringer("allowance", renewed.Revision.RemainingAllowance()),
			zap.Stringer("collateral", renewed.Revision.RemainingCollateral()))
		return nil
	})
}

// performContractFormation ensures that the renter has enough good contracts to
// use for uploading and account funding by refreshing existing contracts and
// forming new contracts as necessary.
func (cm *ContractManager) performContractFormation(ctx context.Context, settings MaintenanceSettings, height uint64, log *zap.Logger) error {
	const batchSize = 100

	log.Debug("started", zap.Uint64("period", settings.Period), zap.Int64("wanted", int64(settings.WantedContracts)))
	// fetch usable, unblocked hosts; only accepting hosts are formation candidates
	hostMap := make(map[types.PublicKey]hosts.Host)
	hostsWithoutContracts := make(map[types.PublicKey]hosts.Host)
	for offset := 0; ; offset += batchSize {
		batch, err := cm.hosts.Hosts(ctx, offset, batchSize, hosts.WithUsable(true), hosts.WithBlocked(false))
		if err != nil {
			return fmt.Errorf("failed to fetch hosts to form contracts with: %w", err)
		}
		for _, h := range batch {
			hostMap[h.PublicKey] = h
			if h.Settings.AcceptingContracts {
				hostsWithoutContracts[h.PublicKey] = h
			}
		}
		if len(batch) < batchSize {
			break
		}
	}

	// evaluate all existing contracts to see which hosts do not
	// currently have a contract that is both good for uploading and
	// funding and determine the best candidate for refreshing.
	usableHostContracts := make(map[types.PublicKey]candidateContract)
	for offset := 0; ; offset += batchSize {
		batch, err := cm.store.Contracts(offset, batchSize, WithRevisable(true))
		if err != nil {
			return fmt.Errorf("failed to fetch active contracts: %w", err)
		}
		for _, contract := range batch {
			host, ok := hostMap[contract.HostKey]
			if !ok {
				continue // host is not usable or is blocked
			}
			delete(hostsWithoutContracts, contract.HostKey) // host has at least one contract

			accountFundTarget, err := cm.ContractFundTarget(ctx, host, minAllowance)
			if err != nil {
				return fmt.Errorf("failed to get fund target: %w", err)
			}

			// evaluate contract
			candidate := candidateContract{
				host:                  host,
				contract:              contract,
				goodForFundingRefresh: contract.GoodForFundingRefresh(host.Settings, accountFundTarget, settings.RenewWindow, height),
				goodForRefresh:        contract.GoodForRefresh(host.Settings, accountFundTarget, settings.RenewWindow, height, settings.Period),
				goodForFunding:        contract.GoodForAccountFunding(accountFundTarget),
				goodForAppend:         contract.GoodForAppend(host.Settings, settings.RenewWindow, height, settings.Period),
			}

			// determine which contract to use for maintenance with this host.
			current, ok := usableHostContracts[contract.HostKey]
			if !ok || shouldReplaceContract(current, candidate) {
				// set as the best candidate
				usableHostContracts[contract.HostKey] = candidate
			}
		}
		if len(batch) < batchSize {
			break
		}
	}

	var formed, refreshed uint32
	// track hosts that have failed/successful contract operations
	hasStuckContract := make(map[types.PublicKey]struct{})
	hasGoodContract := make(map[types.PublicKey]struct{})

	// formContract is a helper to form a contract with the given host
	// and log the result. It returns true if the formation was successful. It is not
	// thread-safe.
	formContract := func(ctx context.Context, host hosts.Host, existingHost bool, log *zap.Logger) bool {
		accountFundTarget, err := cm.ContractFundTarget(ctx, host, minAllowance)
		if err != nil {
			log.Warn("failed to get fund target", zap.Error(err))
			return false
		}

		// fund target is multiplied by 2 to have buffer for less frequent refreshes
		err = cm.formContract(ctx, host.PublicKey, settings.Period, accountFundTarget.Mul64(2), log)
		switch {
		case err == nil:
			formed++
			delete(hostsWithoutContracts, host.PublicKey) // only form one contract per host
			hasGoodContract[host.PublicKey] = struct{}{}
			return true
		case existingHost && errors.Is(err, wallet.ErrNotEnoughFunds):
			log.Debug("not enough funds to form contract with existing host", zap.Stringer("target", accountFundTarget), zap.Error(err))
			return true // ignore not enough funds errors for existing hosts since it is our fault
		default:
			log.Warn("failed to form contract", zap.Error(err))
			hasStuckContract[host.PublicKey] = struct{}{}
			return false
		}
	}

	// refreshContract is a helper to refresh the given contract
	// and log the result. It returns true if the refresh was successful. It is not
	// thread-safe.
	refreshContract := func(ctx context.Context, host hosts.Host, contract Contract, existingHost bool, log *zap.Logger) bool {
		if host.PublicKey != contract.HostKey {
			log.Panic("host key does not match contract host key") // sanity check
		}
		accountFundTarget, err := cm.ContractFundTarget(ctx, host, minAllowance)
		if err != nil {
			log.Warn("failed to get fund target", zap.Error(err))
			return false
		}
		// fund target is multiplied by 2 to have buffer for less frequent refreshes
		err = cm.refreshContract(ctx, contract, accountFundTarget.Mul64(2), log)
		switch {
		case err == nil:
			refreshed++
			delete(hostsWithoutContracts, host.PublicKey) // sanity check
			hasGoodContract[host.PublicKey] = struct{}{}
			return true
		case existingHost && errors.Is(err, wallet.ErrNotEnoughFunds):
			log.Debug("not enough funds to refresh contract with existing host")
			return true // ignore not enough funds errors for existing hosts since it is our fault
		default:
			log.Warn("failed to refresh contract", zap.Error(err))
			if host.Settings.AcceptingContracts {
				hasStuckContract[host.PublicKey] = struct{}{} // don't mark hosts we're migrating away from as stuck
			}
			return false
		}
	}

	// run maintenance on existing contracts and count number of contracts
	// that can be used for both uploading and funding
	var goodContracts int
	for hostKey, cc := range usableHostContracts {
		if !cc.host.Settings.AcceptingContracts {
			// not counted as good, only refreshed to keep accounts funded
			if cc.goodForFunding != nil && cc.goodForFundingRefresh == nil && cc.host.HasRefreshSupport() {
				log := log.With(zap.Stringer("hostKey", hostKey), zap.Stringer("contractID", cc.contract.ID))
				log.Debug("refreshing contract with host not accepting contracts", zap.NamedError("reason", cc.goodForFunding))
				refreshContract(ctx, cc.host, cc.contract, true, log)
			}
			continue
		} else if cc.goodForAppend == nil && cc.goodForFunding == nil {
			// contract is good
			goodContracts++
			hasGoodContract[hostKey] = struct{}{}
			continue
		} else if cc.goodForRefresh == nil {
			// contract can be refreshed to become good
			reason := cc.goodForAppend
			if reason == nil {
				reason = cc.goodForFunding
			}
			log := log.With(zap.Stringer("hostKey", hostKey), zap.Stringer("contractID", cc.contract.ID))
			log.Debug("refreshing existing contract", zap.NamedError("reason", reason))
			if refreshContract(ctx, cc.host, cc.contract, true, log) {
				goodContracts++
			}
		} else {
			// contract is full or cannot be refreshed, form a new contract
			reason := cc.goodForAppend
			if reason == nil {
				reason = cc.goodForFunding
			}
			log := log.With(zap.Stringer("hostKey", hostKey), zap.Stringer("existingContractID", cc.contract.ID))
			log.Debug("forming new contract with existing host", zap.NamedError("reason", reason), zap.NamedError("refresh", cc.goodForRefresh))
			if formContract(ctx, cc.host, true, log) {
				goodContracts++
			}
		}
	}

	// determine which hosts have unpinned sectors and no active contracts. We
	// always form contracts with these hosts to be able to pin the sectors
	// eventually
	hwus, err := cm.hosts.HostsWithUnpinnableSectors(ctx)
	if err != nil {
		return fmt.Errorf("failed to fetch hosts with unpinnable sectors: %w", err)
	}
	for _, hostKey := range hwus {
		// if the host already has a contract, the above logic will take
		// care of it. If the host is blocked, it will not be in the map
		// and should not form a contract with it.
		if host, ok := hostsWithoutContracts[hostKey]; ok {
			log.Debug("forming new contract with host with unpinnable sectors", zap.Stringer("hostKey", hostKey))
			if formContract(ctx, host, false, log) {
				// one more good contract
				goodContracts++
			}
		}
	}

	// form additional contracts if we are still below the target and have candidates
	if goodContracts < int(settings.WantedContracts) && len(hostsWithoutContracts) > 0 {
		log.Debug("forming additional contracts to reach contract target", zap.Int("goodContracts", goodContracts), zap.Uint64("wanted", settings.WantedContracts), zap.Int("candidates", len(hostsWithoutContracts)))
		usabilitySettings, err := cm.hosts.UsabilitySettings(ctx)
		if err != nil {
			return fmt.Errorf("failed to get usability settings: %w", err)
		}

		set := hosts.NewSpacedSet(cm.minHostDistanceKm)
		// add all existing hosts to the set to ensure spacing
		// with new hosts
		for _, cc := range usableHostContracts {
			if cc.host.Settings.AcceptingContracts {
				set.Add(cc.host)
			}
		}
		additional := int(settings.WantedContracts) - goodContracts
		for _, host := range hostsWithoutContracts {
			if additional <= 0 {
				break
			}
			log := log.With(zap.Stringer("hostKey", host.PublicKey))

			switch {
			case host.Settings.RemainingStorage < minRemainingStorage:
				log.Debug("candidate host is out of storage")
				continue // host should at least have 10GB of storage left
			case withinGougingLeeway(host.Settings.Prices.StoragePrice, usabilitySettings.MaxStoragePrice):
				log.Debug("candidate host is above storage price gouging threshold")
				continue // host should be sufficiently below price gouging setting
			case withinGougingLeeway(host.Settings.Prices.IngressPrice, usabilitySettings.MaxIngressPrice):
				log.Debug("candidate host is above ingress price gouging threshold")
				continue // host should be sufficiently below price gouging setting
			case withinGougingLeeway(host.Settings.Prices.EgressPrice, usabilitySettings.MaxEgressPrice):
				log.Debug("candidate host is above egress price gouging threshold")
				continue // host should be sufficiently below price gouging setting
			case !set.CanAddHost(host):
				log.Debug("candidate host is too close to existing host")
				continue // host must be sufficiently spaced from other hosts
			}
			log.Debug("forming contract with new host", zap.Int("remaining", additional))
			if formContract(ctx, host, false, log) {
				set.Add(host)
				additional--
			}
		}
		if additional > 0 {
			log.Debug("could not form enough additional contracts to reach target", zap.Int("remaining", additional))
		}
	}

	// update stuck hosts status - a host is stuck if it has a stuck contract
	// but no good contract
	var stuckHosts []types.PublicKey
	for hk := range hasStuckContract {
		if _, ok := hasGoodContract[hk]; !ok {
			stuckHosts = append(stuckHosts, hk)
		}
	}
	if err := cm.store.UpdateStuckHosts(stuckHosts); err != nil {
		log.Error("failed to update stuck hosts", zap.Error(err))
	}

	log.Debug("formation finished", zap.Uint32("formedContracts", formed), zap.Uint32("refreshedContracts", refreshed))
	return nil
}

// exceedsMaxContractAmount returns true if the price multiplied by all factors
// exceeds maxContractAmount.
func exceedsMaxContractAmount(price types.Currency, factors ...uint64) bool {
	amount := price
	for _, f := range factors {
		var overflow bool
		if amount, overflow = amount.Mul64WithOverflow(f); overflow {
			return true
		}
	}
	return amount.Cmp(maxContractAmount) > 0
}

// contractFunding is a helper that calculates the funding and collateral
// that go into forming, refreshing or renewing a contract. It returns an
// error if the host's prices are too high to fund the contract.
func contractFunding(settings proto.HostSettings, existingData uint64, minAllowance types.Currency, duration uint64) (allowance, collateral types.Currency, err error) {
	multiplier := 1 + (existingData / minContractGrowthRate)
	contractGrowth := min(minContractGrowthRate*multiplier, maxContractGrowthRate) / proto.SectorSize // 100% growth clamped to [256GiB, 1TiB]

	// the host's prices are untrusted and the proto cost helpers panic on
	// overflow, so make sure the cost of the existing data plus the growth
	// is within bounds before using them, this also covers the risked
	// collateral of the existing data when renewing
	prices := settings.Prices
	size := existingData + contractGrowth*proto.SectorSize
	storageDuration := max(duration, proto.TempSectorDuration) // writing a sector stores it for at least the temp sector duration
	switch {
	case exceedsMaxContractAmount(prices.ContractPrice):
		return types.ZeroCurrency, types.ZeroCurrency, fmt.Errorf("contract price %s is too high", prices.ContractPrice)
	case exceedsMaxContractAmount(minAllowance):
		return types.ZeroCurrency, types.ZeroCurrency, fmt.Errorf("fund target %s is too high", minAllowance)
	case exceedsMaxContractAmount(prices.StoragePrice, size, storageDuration):
		return types.ZeroCurrency, types.ZeroCurrency, fmt.Errorf("storage price %s is too high to store %d bytes for %d blocks", prices.StoragePrice, size, storageDuration)
	case exceedsMaxContractAmount(prices.Collateral, size, duration):
		return types.ZeroCurrency, types.ZeroCurrency, fmt.Errorf("collateral %s is too high to store %d bytes for %d blocks", prices.Collateral, size, duration)
	case exceedsMaxContractAmount(prices.IngressPrice, size):
		return types.ZeroCurrency, types.ZeroCurrency, fmt.Errorf("ingress price %s is too high to upload %d bytes", prices.IngressPrice, size)
	case exceedsMaxContractAmount(prices.EgressPrice, size):
		return types.ZeroCurrency, types.ZeroCurrency, fmt.Errorf("egress price %s is too high to download %d bytes", prices.EgressPrice, size)
	}

	uploadCost := prices.RPCWriteSectorCost(proto.SectorSize).RenterCost().Mul64(contractGrowth)
	downloadCost := prices.RPCReadSectorCost(proto.SectorSize).RenterCost().Mul64(contractGrowth)
	storeCost := prices.RPCAppendSectorsCost(contractGrowth, duration).RenterCost()
	allowance = uploadCost.Add(storeCost).Add(downloadCost)
	if allowance.Cmp(minAllowance) < 0 {
		allowance = minAllowance // ensure we have at least the minimum allowance
	}

	// hosts can announce an arbitrarily high max collateral, so it is capped
	// to avoid overflows when the contract's outputs are summed up
	maxCollateral := settings.MaxCollateral
	if maxCollateral.Cmp(maxContractAmount) > 0 {
		maxCollateral = maxContractAmount
	}

	// collateral is based on store cost because uploads do not require
	// collateral, it's calculated like proto.MaxHostCollateral but without
	// panicking if the host's collateral to storage price ratio overflows it
	collateral = maxCollateral
	if !prices.StoragePrice.IsZero() {
		if c, overflow := prices.Collateral.MulWithOverflow(storeCost.Div(prices.StoragePrice)); !overflow && c.Cmp(maxCollateral) < 0 {
			collateral = c
		}
	}
	if collateral.Cmp(minHostCollateral) < 0 {
		collateral = minHostCollateral // ensure we have at least the minimum collateral
	}
	return
}

// Helper to determine if a candidate contract is better than the current best
// candidate for this host. The priority is to have a contract that is as good
// as possible for both uploading and funding. A contract that can be refreshed
// is preferred over one that cannot to prevent forming unnecessary extra
// contracts.
func shouldReplaceContract(current, candidate candidateContract) bool {
	switch {
	case current.goodForAppend == nil && current.goodForFunding == nil:
		// current contract is already good for both uploading and funding
		return false
	case current.goodForRefresh == nil && candidate.goodForRefresh != nil && (candidate.goodForAppend != nil || candidate.goodForFunding != nil):
		// current contract can be refreshed to become good, candidate cannot
		// and is not good for both upload and funding.
		return false
	case current.goodForAppend == nil && candidate.goodForAppend != nil && candidate.goodForRefresh != nil:
		// current contract is only good for uploading, candidate is not and
		// can't be refreshed.
		return false
	case current.goodForFunding == nil && candidate.goodForFunding != nil && candidate.goodForRefresh != nil:
		// current contract is only good for funding, candidate is not and can't
		// be refreshed.
		return false
	case current.goodForFundingRefresh == nil && candidate.goodForFundingRefresh != nil && candidate.goodForFunding != nil:
		// current contract can be refreshed for funding, candidate cannot and
		// is not good for funding.
		return false
	}
	return true
}
