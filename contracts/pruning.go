package contracts

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
)

const (
	// pruneTrashLimit caps the trashed roots held in memory per pass.
	pruneTrashLimit = 1 << 18 // 262,144 roots

	// backfillRootsBatchSize caps the batch size of backfill passes, which
	// persist their progress after every batch.
	backfillRootsBatchSize = 1 << 15 // 32,768 roots

	// dbRootsBatchSize caps the number of roots per database call.
	dbRootsBatchSize = 10000
)

// pruneState is shared by all batches of a single pruning pass.
type pruneState struct {
	// trash maps trashed roots to their IDs, removed roots stay trashed.
	trash map[types.Hash256]int64
	// backfill makes every root a candidate, not just the trashed ones.
	backfill bool
	// kept holds pinned trashed roots that already kept one copy.
	kept map[types.Hash256]struct{}
}

func (cm *ContractManager) performContractPruning(ctx context.Context, log *zap.Logger) error {
	start := time.Now()

	// fetch hosts with trashed sectors on contracts due for pruning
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
		claimed, err := cm.store.ClaimContractForPruning(contract, cm.pruneIntervalFailure)
		if err != nil {
			hostLog.Debug("failed to claim contract for pruning", zap.Stringer("contractID", contract), zap.Error(err))
			continue
		} else if !claimed {
			continue
		}

		n, more, err := cm.pruneContract(ctx, contract)
		if err != nil {
			// the claim already scheduled the retry
			hostLog.Debug("failed to prune contract", zap.Error(err))
			continue
		} else if n > 0 {
			hostLog.Debug("pruned contract", zap.Stringer("contractID", contract), zap.Int("sectors", n), zap.Int("bytes", n*proto.SectorSize))
		}

		nextPrune := time.Now().Add(cm.pruneIntervalSuccess)
		if more {
			// the pass was capped, continue on the next maintenance run
			nextPrune = time.Now()
		}
		err = cm.store.UpdateNextPrune(contract, nextPrune)
		if err != nil {
			hostLog.Debug("failed to update contract", zap.Error(err))
		}
	}

	return nil
}

// pruneContract runs one pruning pass over the contract and reports whether
// it needs another pass right away.
func (cm *ContractManager) pruneContract(ctx context.Context, contractID types.FileContractID) (int, bool, error) {
	backfillEnd, err := cm.store.PruneBackfillEnd(contractID)
	if err != nil {
		return 0, false, fmt.Errorf("failed to fetch prune backfill progress: %w", err)
	}

	state := &pruneState{
		backfill: backfillEnd > 0,
		kept:     make(map[types.Hash256]struct{}),
	}
	start := uint64(math.MaxUint64)
	var more bool
	if state.backfill {
		// resume the backfill, the roots below its end never move since
		// FreeSectors only fills holes from the tail
		start = backfillEnd
	} else {
		state.trash, err = cm.store.ContractSectorTrash(contractID, pruneTrashLimit+1)
		if err != nil {
			return 0, false, fmt.Errorf("failed to fetch contract sector trash: %w", err)
		} else if len(state.trash) == 0 {
			return 0, false, nil
		} else if more = len(state.trash) > pruneTrashLimit; more {
			// leave one entry to the next pass
			for root := range state.trash {
				delete(state.trash, root)
				break
			}
		}
	}

	// walk backwards, FreeSectors fills holes from the tail with roots that
	// were checked already or got a fresh trash ID
	var pruned int
	for end := start; end > 0; {
		n, next, err := cm.pruneContractBatch(ctx, contractID, end, state)
		pruned += n
		if errors.Is(err, ErrContractRenewed) {
			// the renewed contract inherits the trash, don't clear it after a
			// partial scan
			return pruned, false, nil
		} else if err != nil {
			return pruned, false, err
		}
		end = next

		// renewals keep root indices, so the progress stays valid
		if state.backfill {
			if err := cm.store.UpdatePruneBackfillEnd(contractID, next); err != nil {
				return pruned, false, fmt.Errorf("failed to update prune backfill progress: %w", err)
			}
		}
	}
	if state.backfill {
		return pruned, true, nil
	}

	// a full scan also clears trashed roots that are gone from the host
	if len(state.trash) > 0 {
		if err := cm.store.ClearSectorTrash(slices.Collect(maps.Values(state.trash))); err != nil {
			return pruned, false, fmt.Errorf("failed to clear contract trash: %w", err)
		}
	}
	return pruned, more, nil
}

// pruneContractBatch locks the contract for one batch ending at or before end.
// It returns the exclusive end of the next batch.
func (cm *ContractManager) pruneContractBatch(ctx context.Context, contractID types.FileContractID, end uint64, state *pruneState) (int, uint64, error) {
	lc, unlock, err := cm.cl.LockContract(ctx, contractID)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to lock contract: %w", err)
	}
	defer unlock()

	batchSize := cm.sectorRootsBatchSize
	if state.backfill {
		batchSize = min(batchSize, backfillRootsBatchSize)
	}

	var offset, length, filesize uint64
	var merkleRoot types.Hash256
	var roots []types.Hash256
	err = cm.rev.WithRevision(ctx, lc, func(rev rhp.ContractRevision) (rhp.ContractRevision, proto.Usage, error) {
		filesize = rev.Revision.Filesize
		batchEnd := min(end, filesize/proto.SectorSize)
		length = min(batchSize, batchEnd)
		offset = batchEnd - length
		if length == 0 {
			return rev, proto.Usage{}, nil
		}
		merkleRoot = rev.Revision.FileMerkleRoot
		res, err := cm.client.SectorRoots(ctx, cm.signer, cm.chain, rev, offset, length)
		if err != nil {
			return rhp.ContractRevision{}, proto.Usage{}, err
		}
		roots = res.Roots
		rev.Revision = res.Revision
		return rev, res.Usage, nil
	})
	if err != nil {
		return 0, 0, fmt.Errorf("failed to fetch contract sectors: %w", err)
	}

	if uint64(len(roots)) != length {
		return 0, 0, fmt.Errorf("expected %d contract roots, got %d", length, len(roots))
	}

	// a root can occupy several indices but is only checked once
	candidates := make(map[types.Hash256]struct{})
	for _, root := range roots {
		if _, trashed := state.trash[root]; trashed || state.backfill {
			candidates[root] = struct{}{}
		}
	}

	prunable := make(map[types.Hash256]struct{})
	var unpinned []types.Hash256
	for batch := range slices.Chunk(slices.Collect(maps.Keys(candidates)), dbRootsBatchSize) {
		prunableRoots, unpinnedRoots, err := cm.store.ClassifyContractRoots(contractID, batch)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to classify contract roots: %w", err)
		}
		for _, root := range prunableRoots {
			prunable[root] = struct{}{}
			// the kept copy was unpinned, a later copy isn't a duplicate
			delete(state.kept, root)
		}
		// unpinned roots stay trashed until they are pinned again
		for _, root := range unpinnedRoots {
			delete(state.trash, root)
		}
		unpinned = append(unpinned, unpinnedRoots...)
	}
	if state.backfill && len(unpinned) > 0 {
		// backfilled roots usually have no trash entry yet
		if err := cm.store.AddSectorTrash(contractID, unpinned); err != nil {
			return 0, 0, fmt.Errorf("failed to trash unpinned roots: %w", err)
		}
	}

	var indices []uint64
	for i, root := range roots {
		if _, ok := prunable[root]; ok {
			indices = append(indices, offset+uint64(i))
			continue
		}

		// a pinned root that is also trashed was appended again after a failed
		// pin, free every copy but one
		if _, trashed := state.trash[root]; !trashed {
			continue
		} else if _, ok := state.kept[root]; ok {
			indices = append(indices, offset+uint64(i))
		} else {
			state.kept[root] = struct{}{}
		}
	}
	if len(indices) == 0 {
		return 0, offset, nil
	}

	err = cm.rev.WithRevision(ctx, lc, func(rev rhp.ContractRevision) (rhp.ContractRevision, proto.Usage, error) {
		// WithRevision may retry after a sync, the indices are only valid for
		// the fetched roots
		if rev.Revision.FileMerkleRoot != merkleRoot || rev.Revision.Filesize != filesize {
			return rhp.ContractRevision{}, proto.Usage{}, errors.New("contract roots changed during pruning")
		}
		res, err := cm.client.FreeSectors(ctx, cm.signer, cm.chain, rev, indices)
		if err != nil {
			return rhp.ContractRevision{}, proto.Usage{}, err
		}
		rev.Revision = res.Revision
		return rev, res.Usage, nil
	})
	if err != nil {
		return 0, 0, fmt.Errorf("failed to prune contract sectors: %w", err)
	}
	return len(indices), offset, nil
}
