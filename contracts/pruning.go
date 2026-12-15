package contracts

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
)

const (
	// pruneTrashLimit caps the trashed roots held in memory per walk.
	pruneTrashLimit = 1 << 18 // 262,144 roots

	// backfillRootsBatchSize caps the batch size of backfill passes, which
	// persist their progress after every batch.
	backfillRootsBatchSize = 1 << 15 // 32,768 roots

	// dbRootsBatchSize caps the number of roots per database call.
	dbRootsBatchSize = 10000
)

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

	// drop walks of contracts that weren't retried, e.g. renewed ones
	cm.pruneWalksMu.Lock()
	maps.DeleteFunc(cm.pruneWalks, func(_ types.FileContractID, w pruneWalk) bool {
		return time.Since(w.updated) > 2*cm.pruneIntervalFailure
	})
	cm.pruneWalksMu.Unlock()

	var wg sync.WaitGroup
	sema := make(chan struct{}, pruneConcurrency)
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
			// continue on the next maintenance run
			nextPrune = time.Now()
		}
		err = cm.store.UpdateNextPrune(contract, nextPrune)
		if err != nil {
			hostLog.Debug("failed to update contract", zap.Error(err))
		}
	}

	return nil
}

// pruneWalk tracks a walk over a contract's roots so a failed pass resumes
// where it stopped. It's only kept in memory, a restart starts a fresh walk.
type pruneWalk struct {
	end      uint64  // exclusive end of the roots left to check
	trashIDs []int64 // sorted IDs of the trash covered by the walk
	updated  time.Time
}

// pruneContract runs one pruning pass over the contract and reports whether
// it needs another pass right away.
func (cm *ContractManager) pruneContract(ctx context.Context, contractID types.FileContractID) (int, bool, error) {
	backfillEnd, err := cm.store.PruneBackfillEnd(contractID)
	if err != nil {
		return 0, false, fmt.Errorf("failed to fetch prune backfill progress: %w", err)
	} else if backfillEnd > 0 {
		if err := cm.backfillContractTrash(ctx, contractID, backfillEnd); errors.Is(err, ErrContractRenewed) {
			return 0, false, nil
		} else if err != nil {
			return 0, false, err
		}
		// prune the backfilled trash right away
		return 0, true, nil
	}

	// resume the last walk, trash added since waits for the next one
	cm.pruneWalksMu.Lock()
	walk, resume := cm.pruneWalks[contractID]
	delete(cm.pruneWalks, contractID)
	cm.pruneWalksMu.Unlock()

	maxTrashID := int64(math.MaxInt64)
	if resume {
		maxTrashID = walk.trashIDs[len(walk.trashIDs)-1]
	} else {
		walk = pruneWalk{end: math.MaxUint64}
	}

	trash, err := cm.store.ContractSectorTrash(contractID, maxTrashID, pruneTrashLimit)
	if err != nil {
		return 0, false, fmt.Errorf("failed to fetch contract sector trash: %w", err)
	}
	if resume {
		// trash that wasn't in the snapshot wasn't checked against the
		// roots walked so far
		maps.DeleteFunc(trash, func(_ types.Hash256, id int64) bool {
			_, found := slices.BinarySearch(walk.trashIDs, id)
			return !found
		})
	} else {
		walk.trashIDs = slices.Sorted(maps.Values(trash))
	}
	full := len(walk.trashIDs) == pruneTrashLimit
	if len(trash) == 0 {
		return 0, full, nil
	}

	// walk backwards, FreeSectors fills holes from the tail with checked roots
	var pruned int
	for walk.end > 0 {
		n, next, err := cm.pruneContractBatch(ctx, contractID, walk.end, trash)
		pruned += n
		if errors.Is(err, ErrContractRenewed) {
			return pruned, false, nil
		} else if err != nil {
			// a walk without progress isn't worth resuming
			if walk.end != math.MaxUint64 {
				walk.updated = time.Now()
				cm.pruneWalksMu.Lock()
				cm.pruneWalks[contractID] = walk
				cm.pruneWalksMu.Unlock()
			}
			return pruned, false, err
		}
		walk.end = next
	}

	// a full walk also clears trashed roots that are gone from the host,
	// trash re-added during the walk has a new ID and stays
	if err := cm.store.DeleteSectorTrash(contractID, slices.Collect(maps.Values(trash))); err != nil {
		return pruned, false, fmt.Errorf("failed to delete sector trash: %w", err)
	}
	return pruned, full, nil
}

// backfillContractTrash trashes the roots of a contract that predates the
// sector trash, except the ones pinned to it. Pruning skips the contract until
// the backfill is done, so the root indices don't move.
func (cm *ContractManager) backfillContractTrash(ctx context.Context, contractID types.FileContractID, end uint64) error {
	batchSize := min(cm.sectorRootsBatchSize, backfillRootsBatchSize)
	for end > 0 {
		offset, roots, err := func() (uint64, []types.Hash256, error) {
			lc, unlock, err := cm.cl.LockContract(ctx, contractID)
			if err != nil {
				return 0, nil, fmt.Errorf("failed to lock contract: %w", err)
			}
			defer unlock()
			offset, roots, _, err := cm.fetchContractRoots(ctx, lc, end, batchSize)
			return offset, roots, err
		}()
		if err != nil {
			return err
		}
		for batch := range slices.Chunk(roots, dbRootsBatchSize) {
			if err := cm.store.AddSectorTrash(contractID, batch); err != nil {
				return fmt.Errorf("failed to backfill contract trash: %w", err)
			}
		}
		// renewals keep root indices, so the progress stays valid
		if err := cm.store.UpdatePruneBackfillEnd(contractID, offset); err != nil {
			return fmt.Errorf("failed to update prune backfill progress: %w", err)
		}
		end = offset
	}
	return nil
}

// fetchContractRoots fetches the batch of roots ending at or before end. It
// returns the batch's offset and the revision the roots belong to.
func (cm *ContractManager) fetchContractRoots(ctx context.Context, lc *LockedContract, end, batchSize uint64) (offset uint64, roots []types.Hash256, fc types.V2FileContract, err error) {
	var length uint64
	fetch := func() error {
		return cm.rev.WithRevision(ctx, lc, func(rev rhp.ContractRevision) (rhp.ContractRevision, proto.Usage, error) {
			fc = rev.Revision
			batchEnd := min(end, fc.Filesize/proto.SectorSize)
			length = min(batchSize, batchEnd)
			offset = batchEnd - length
			if length == 0 {
				// hosts reject empty requests before checking the signature,
				// so a stale revision can't be detected here
				return rev, proto.Usage{}, nil
			}
			res, err := cm.client.SectorRoots(ctx, cm.signer, cm.chain, rev, offset, length)
			if err != nil {
				return rhp.ContractRevision{}, proto.Usage{}, err
			}
			roots = res.Roots
			rev.Revision = res.Revision
			return rev, res.Usage, nil
		})
	}

	err = fetch()
	if (err == nil && length == 0) || (proto.ErrorCode(err) == proto.ErrorCodeBadRequest && strings.Contains(err.Error(), "range exceeds contract sectors")) {
		// the local revision might be stale, sync and retry
		if err := cm.rev.SyncRevision(ctx, lc); err != nil {
			return 0, nil, types.V2FileContract{}, fmt.Errorf("failed to sync contract revision: %w", err)
		}
		err = fetch()
	}
	if err != nil {
		return 0, nil, types.V2FileContract{}, fmt.Errorf("failed to fetch contract sectors: %w", err)
	} else if uint64(len(roots)) != length {
		return 0, nil, types.V2FileContract{}, fmt.Errorf("expected %d contract roots, got %d", length, len(roots))
	}
	return offset, roots, fc, nil
}

// pruneContractBatch locks the contract for one batch ending at or before end
// and prunes its trashed roots. It returns the exclusive end of the next batch.
func (cm *ContractManager) pruneContractBatch(ctx context.Context, contractID types.FileContractID, end uint64, trash map[types.Hash256]int64) (int, uint64, error) {
	lc, unlock, err := cm.cl.LockContract(ctx, contractID)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to lock contract: %w", err)
	}
	defer unlock()

	offset, roots, fc, err := cm.fetchContractRoots(ctx, lc, end, cm.sectorRootsBatchSize)
	if err != nil {
		return 0, 0, err
	}

	// a root can occupy several indices but is only checked once
	candidates := make(map[types.Hash256]struct{})
	for _, root := range roots {
		if _, trashed := trash[root]; trashed {
			candidates[root] = struct{}{}
		}
	}

	prunable := make(map[types.Hash256]struct{})
	for batch := range slices.Chunk(slices.Collect(maps.Keys(candidates)), dbRootsBatchSize) {
		prunableRoots, err := cm.store.PrunableContractRoots(contractID, batch)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to fetch prunable contract roots: %w", err)
		}
		for _, root := range prunableRoots {
			prunable[root] = struct{}{}
		}
	}

	var indices []uint64
	for i, root := range roots {
		if _, ok := prunable[root]; ok {
			indices = append(indices, offset+uint64(i))
		}
	}
	if len(indices) == 0 {
		return 0, offset, nil
	}

	err = cm.rev.WithRevision(ctx, lc, func(rev rhp.ContractRevision) (rhp.ContractRevision, proto.Usage, error) {
		// the roots were fetched under the same lock, so this should never
		// happen
		if rev.Revision.FileMerkleRoot != fc.FileMerkleRoot || rev.Revision.Filesize != fc.Filesize {
			cm.log.Error("contract roots changed during pruning",
				zap.Stringer("contractID", contractID),
				zap.Stringer("expectedRoot", fc.FileMerkleRoot),
				zap.Stringer("actualRoot", rev.Revision.FileMerkleRoot),
				zap.Uint64("expectedFilesize", fc.Filesize),
				zap.Uint64("actualFilesize", rev.Revision.Filesize))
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
