package contracts

import (
	"context"
	"fmt"
	"sync"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
)

func (cm *ContractManager) performContractPruning(ctx context.Context, log *zap.Logger) error {
	start := time.Now()

	// fetch hosts for pruning, a host is eligible for pruning if it is not
	// blocked and has active contracts that haven't been pruned in the last 24
	// hours
	hfp, err := cm.hosts.HostsForPruning(ctx)
	if err != nil {
		return fmt.Errorf("failed to fetch hosts for pruning: %w", err)
	} else if len(hfp) == 0 {
		log.Debug("no hosts for pruning")
		return nil
	}

	var wg sync.WaitGroup
	sema := make(chan struct{}, 50)
	defer close(sema)

loop:
	for _, hostKey := range hfp {
		select {
		case <-ctx.Done():
			break loop
		case sema <- struct{}{}:
		}

		wg.Add(1)
		go func(ctx context.Context, hostKey types.PublicKey, hostLog *zap.Logger) {
			ctx, cancel := context.WithTimeout(ctx, pruneTimeout)
			defer func() {
				<-sema
				wg.Done()
				cancel()
			}()

			if err := cm.hosts.WithScannedHost(ctx, hostKey, func(host hosts.Host) error {
				hostLog = hostLog.With(zap.Stringer("protocolVersion", host.Settings.ProtocolVersion))
				return cm.performContractPruningOnHost(ctx, host, hostLog)
			}); err != nil {
				hostLog.Debug("failed to prune contracts", zap.Error(err))
			}
		}(ctx, hostKey, log.With(zap.Stringer("hostKey", hostKey)))
	}

	wg.Wait()

	log.Debug("pruning finished", zap.Duration("duration", time.Since(start)))
	return ctx.Err()
}

func (cm *ContractManager) performContractPruningOnHost(ctx context.Context, host hosts.Host, hostLog *zap.Logger) error {
	// fetch contract ids
	contracts, err := cm.store.ContractsForPruning(host.PublicKey)
	if err != nil {
		return fmt.Errorf("failed to fetch contracts for pruning: %w", err)
	} else if len(contracts) == 0 {
		hostLog.Debug("no contracts for pruning")
		return nil
	}

	hostLog.Debug("pruning contracts on host", zap.Int("contracts", len(contracts)))
loop:
	for _, contract := range contracts {
		select {
		case <-ctx.Done():
			break loop
		default:
		}

		// claim must outlast pruneTimeout, it doubles as the failure retry
		claimed, err := cm.store.ClaimContractForPruning(contract, time.Now().Add(cm.pruneIntervalFailure))
		if err != nil {
			hostLog.Debug("failed to claim contract for pruning", zap.Stringer("contractID", contract), zap.Error(err))
			continue
		} else if !claimed {
			continue
		}

		n, err := cm.pruneContract(ctx, contract)
		if err != nil {
			// the claim already scheduled the retry
			hostLog.Debug("failed to prune contract", zap.Error(err))
			continue
		} else if n > 0 {
			hostLog.Debug("pruned contract", zap.Stringer("contractID", contract), zap.Int("sectors", n), zap.Int("bytes", n*proto.SectorSize))
		}

		err = cm.store.UpdateNextPrune(contract, time.Now().Add(cm.pruneIntervalSuccess))
		if err != nil {
			hostLog.Debug("failed to update contract", zap.Error(err))
		}
	}

	return nil
}

func (cm *ContractManager) pruneContract(ctx context.Context, contractID types.FileContractID) (int, error) {
	var pruned int
	for offset := uint64(0); ; offset += cm.sectorRootsBatchSize {
		n, done, err := cm.pruneContractBatch(ctx, contractID, offset)
		pruned += n
		if err != nil || done {
			return pruned, err
		}
	}
}

// pruneContractBatch prunes the batch of sectors starting at offset. The
// contract is only locked for the duration of the batch.
func (cm *ContractManager) pruneContractBatch(ctx context.Context, contractID types.FileContractID, offset uint64) (int, bool, error) {
	const dbRootsBatchSize = 10000

	lc, unlock, err := cm.cl.LockContract(ctx, contractID)
	if err != nil {
		return 0, false, fmt.Errorf("failed to lock contract: %w", err)
	}
	defer unlock()

	contract, renewed, err := cm.store.ContractRevision(contractID)
	if err != nil {
		return 0, false, fmt.Errorf("failed to fetch contract revision: %w", err)
	} else if renewed {
		cm.log.Debug("skipping pruning of renewed contract", zap.Stringer("contractID", contractID))
		return 0, true, nil
	}
	contractSectors := contract.Revision.Filesize / proto.SectorSize
	if offset >= contractSectors {
		return 0, true, nil
	}
	length := min(cm.sectorRootsBatchSize, contractSectors-offset)
	done := offset+length >= contractSectors

	var roots []types.Hash256
	err = cm.rev.WithRevision(ctx, lc, func(rev rhp.ContractRevision) (rhp.ContractRevision, proto.Usage, error) {
		res, err := cm.client.SectorRoots(ctx, cm.signer, cm.chain, rev, offset, length)
		if err != nil {
			return rhp.ContractRevision{}, proto.Usage{}, err
		}
		roots = res.Roots
		rev.Revision = res.Revision
		return rev, res.Usage, nil
	})
	if err != nil {
		return 0, false, fmt.Errorf("failed to fetch contract sectors: %w", err)
	}

	prunable := make(map[types.Hash256]struct{}, len(roots))
	for start := 0; start < len(roots); start += dbRootsBatchSize {
		end := min(start+dbRootsBatchSize, len(roots))
		batch, err := cm.store.PrunableContractRoots(contractID, roots[start:end])
		if err != nil {
			return 0, false, fmt.Errorf("failed to fetch prunable contract roots: %w", err)
		}
		for _, root := range batch {
			prunable[root] = struct{}{}
		}
	}

	var indices []uint64
	for i, root := range roots {
		if _, found := prunable[root]; found {
			indices = append(indices, offset+uint64(i))
		}
	}
	if len(indices) == 0 {
		return 0, done, nil
	}

	err = cm.rev.WithRevision(ctx, lc, func(rev rhp.ContractRevision) (rhp.ContractRevision, proto.Usage, error) {
		res, err := cm.client.FreeSectors(ctx, cm.signer, cm.chain, rev, indices)
		if err != nil {
			return rhp.ContractRevision{}, proto.Usage{}, err
		}
		rev.Revision = res.Revision
		return rev, res.Usage, nil
	})
	if err != nil {
		return 0, false, fmt.Errorf("failed to prune contract sectors: %w", err)
	}
	return len(indices), done, nil
}
