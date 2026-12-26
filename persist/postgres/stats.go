package postgres

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/slabs"
)

const (
	statContractTax        = "contract_tax"
	statSlabs              = "num_slabs"
	statMigratedSectors    = "num_migrated_sectors"
	statPinnedSectors      = "num_pinned_sectors"
	statUnpinnableSectors  = "num_unpinnable_sectors"
	statUnpinnedSectors    = "num_unpinned_sectors"
	statTrashedSectors     = "num_trashed_sectors"
	statSectorsChecked     = "num_sectors_checked"
	statSectorsLost        = "num_sectors_lost"
	statSectorsCheckFailed = "num_sectors_check_failed"
	statAccountsRegistered = "num_accounts_registered"
	statScans              = "num_scans"
	statScansFailed        = "num_scans_failed"
	statUnrecoverableSlabs = "num_unrecoverable_slabs"
	statStuckSlabs         = "num_stuck_slabs"
)

// sqlStatSelect returns a SELECT query that reads the effective values of the
// given stats by adding any unflushed deltas to the checkpoint in the stats table.
func sqlStatSelect(names ...string) string {
	cols := make([]string, len(names))
	for i, name := range names {
		cols[i] = `(SELECT stat_value + COALESCE((SELECT SUM(stat_delta) FROM stats_deltas WHERE stat_name = '` + name + `'), 0) FROM stats WHERE stat_name = '` + name + `')`
	}
	return "SELECT " + strings.Join(cols, ", ")
}

func incrementStat(ctx context.Context, tx *txn, name string, delta int64) error {
	if delta == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, "INSERT INTO stats_deltas (stat_name, stat_delta) VALUES ($1, $2)", name, delta)
	return err
}

// incrementContractTax adds delta to the accumulated file contract tax.
func incrementContractTax(ctx context.Context, tx *txn, delta types.Currency) error {
	if delta.IsZero() {
		return nil
	}
	_, err := tx.Exec(ctx, "INSERT INTO stats_deltas (stat_name, stat_delta) VALUES ($1, $2)", statContractTax, sqlCurrency(delta))
	return err
}

// decrementContractTax subtracts delta from the accumulated file contract tax.
// Currency is unsigned, so the delta is negated by the database.
func decrementContractTax(ctx context.Context, tx *txn, delta types.Currency) error {
	if delta.IsZero() {
		return nil
	}
	_, err := tx.Exec(ctx, "INSERT INTO stats_deltas (stat_name, stat_delta) VALUES ($1, -$2::NUMERIC)", statContractTax, sqlCurrency(delta))
	return err
}

func incrementNumAccounts(ctx context.Context, tx *txn, delta int64) error {
	return incrementStat(ctx, tx, statAccountsRegistered, delta)
}

func incrementNumSlabs(ctx context.Context, tx *txn, delta int64) error {
	return incrementStat(ctx, tx, statSlabs, delta)
}

func incrementNumMigratedSectors(ctx context.Context, tx *txn) error {
	return incrementStat(ctx, tx, statMigratedSectors, 1)
}

func incrementNumPinnedSectors(ctx context.Context, tx *txn, delta int64) error {
	return incrementStat(ctx, tx, statPinnedSectors, delta)
}

func incrementNumUnpinnableSectors(ctx context.Context, tx *txn, delta int64) error {
	return incrementStat(ctx, tx, statUnpinnableSectors, delta)
}

func incrementNumUnpinnedSectors(ctx context.Context, tx *txn, delta int64) error {
	return incrementStat(ctx, tx, statUnpinnedSectors, delta)
}

func incrementNumSectorsLost(ctx context.Context, tx *txn, delta uint64) error {
	return incrementStat(ctx, tx, statSectorsLost, int64(delta))
}

func incrementNumSectorsChecked(ctx context.Context, tx *txn, delta uint64) error {
	return incrementStat(ctx, tx, statSectorsChecked, int64(delta))
}

func incrementNumSectorsFailed(ctx context.Context, tx *txn, delta uint64) error {
	return incrementStat(ctx, tx, statSectorsCheckFailed, int64(delta))
}

func incrementNumScans(ctx context.Context, tx *txn, success bool) error {
	if err := incrementStat(ctx, tx, statScans, 1); err != nil {
		return err
	}
	if !success {
		return incrementStat(ctx, tx, statScansFailed, 1)
	}
	return nil
}

func incrementHostUnpinnedSectors(ctx context.Context, tx *txn, hostID int64, delta int64) error {
	_, err := tx.Exec(ctx, `UPDATE hosts SET unpinned_sectors = unpinned_sectors + $1 WHERE id = $2`, delta, hostID)
	return err
}

type unpinnedDelta struct {
	hostID int64
	delta  int64
}

func incrementHostsUnpinnedSectors(ctx context.Context, tx *txn, deltas []unpinnedDelta) error {
	if len(deltas) == 0 {
		return nil
	}
	// sort by hostID to ensure consistent lock ordering and prevent deadlocks
	slices.SortFunc(deltas, func(a, b unpinnedDelta) int {
		return int(a.hostID - b.hostID)
	})
	batch := &pgx.Batch{}
	for _, delta := range deltas {
		batch.Queue(`UPDATE hosts SET unpinned_sectors = unpinned_sectors + $1 WHERE id = $2`, delta.delta, delta.hostID)
	}
	return tx.SendBatch(ctx, batch).Close()
}

func initStats(ctx context.Context, tx *txn) error {
	_, err := tx.Exec(ctx, `INSERT INTO stats (stat_name) SELECT unnest($1::text[]) ON CONFLICT (stat_name) DO NOTHING`,
		[]string{
			statSlabs, statMigratedSectors, statPinnedSectors, statUnpinnableSectors, statUnpinnedSectors, statTrashedSectors,
			statSectorsChecked, statSectorsLost, statSectorsCheckFailed,
			statAccountsRegistered,
			statScans, statScansFailed,
			statUnrecoverableSlabs, statStuckSlabs, statContractTax,
		})
	return err
}

// FlushStatsDelta aggregates up to limit pending stat deltas and applies
// them to the stats table atomically. It returns true if there may be
// more rows to flush.
//
// This is safe because we apply the updates in the order they were inserted
// (we order by ID). BIGSERIAL never reuses IDs even when a transaction is
// rolled back, and only a single thread (the stats manager) ever calls
// FlushStatsDelta. This prevents underflows from out-of-order application.
func (s *Store) FlushStatsDelta(limit int) (more bool, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		_, err := tx.Exec(ctx, `
			WITH batch AS (
				SELECT id FROM stats_deltas
				ORDER BY id
				LIMIT $1
				FOR UPDATE
			),
			deleted AS (
				DELETE FROM stats_deltas
				USING batch
				WHERE stats_deltas.id = batch.id
				RETURNING stat_name, stat_delta
			),
			aggregated AS (
				SELECT stat_name, SUM(stat_delta) AS total_delta
				FROM deleted
				GROUP BY stat_name
			)
			UPDATE stats
			SET stat_value = stats.stat_value + aggregated.total_delta
			FROM aggregated
			WHERE stats.stat_name = aggregated.stat_name
		`, limit)
		if err != nil {
			return err
		}

		return tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM stats_deltas LIMIT 1)`).Scan(&more)
	})
	return
}

// ObjectStats reports statistics about the objects tracked by this instance.
func (s *Store) ObjectStats() (slabs.ObjectStats, error) {
	var stats slabs.ObjectStats
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		return tx.QueryRow(ctx, `SELECT
	(SELECT COUNT(*) FROM object_events WHERE updated_at IS NULL) +
	(SELECT COUNT(*) FROM space_object_events WHERE updated_at IS NULL)`).Scan(&stats.UnpublishedEvents)
	})
	return stats, err
}

// SectorStats reports statistics about the sectors and slabs stored in the
// database.
func (s *Store) SectorStats() (slabs.SectorsStats, error) {
	var stats slabs.SectorsStats
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		return tx.QueryRow(ctx, sqlStatSelect(statSlabs, statMigratedSectors, statPinnedSectors, statUnpinnableSectors, statUnpinnedSectors, statTrashedSectors, statSectorsLost, statSectorsChecked, statSectorsCheckFailed, statUnrecoverableSlabs, statStuckSlabs)).
			Scan(&stats.Slabs, &stats.Migrated, &stats.Pinned, &stats.Unpinnable, &stats.Unpinned, &stats.Trashed, &stats.Lost, &stats.Checked, &stats.CheckFailed,
				&stats.UnrecoverableSlabs, &stats.StuckSlabs)
	})
	return stats, err
}

// AppStats reports per-app statistics including total accounts, active
// accounts, and total pinned data for all apps.
func (s *Store) AppStats(offset, limit int) ([]accounts.AppStats, error) {
	var stats []accounts.AppStats
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		stats = stats[:0] // reuse same slice if transaction retries
		rows, err := tx.Query(ctx, `
SELECT
	app_id,
	ANY_VALUE(name),
	COUNT(*),
	COUNT(*) FILTER (WHERE last_used >= $1),
	COALESCE(SUM(pinned_data), 0),
	COALESCE(SUM(pinned_size), 0)
FROM accounts
WHERE deleted_at IS NULL
GROUP BY app_id
ORDER BY COUNT(*) DESC
OFFSET $2 LIMIT $3`,
			time.Now().Add(-accounts.AccountActivityThreshold), offset, limit,
		)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var as accounts.AppStats
			if err := rows.Scan((*sqlHash256)(&as.AppID), &as.Name, &as.Accounts, &as.Active, &as.PinnedData, &as.PinnedSize); err != nil {
				return err
			}
			stats = append(stats, as)
		}
		return rows.Err()
	})
	return stats, err
}

// AccountStats reports statistics about the accounts stored in the database.
func (s *Store) AccountStats() (accounts.AccountStats, error) {
	var stats accounts.AccountStats
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		err := tx.QueryRow(ctx, sqlStatSelect(statAccountsRegistered)).Scan(&stats.Registered)
		if err != nil {
			return fmt.Errorf("failed to get number of registered accounts: %w", err)
		}

		err = tx.QueryRow(ctx,
			`SELECT
				COUNT(*) FILTER (WHERE a.last_used >= $1),
				COALESCE(SUM(a.pinned_data), 0),
				COALESCE(SUM(a.pinned_size), 0),
				COUNT(*) FILTER (WHERE a.last_used >= $1 AND NOT `+sqlAccountReady("$2")+`)
			FROM accounts a WHERE a.deleted_at IS NULL;`,
			time.Now().Add(-accounts.AccountActivityThreshold), accounts.ReadyHostThreshold,
		).Scan(&stats.Active, &stats.PinnedData, &stats.PinnedSize, &stats.PendingFunding)
		if err != nil {
			return fmt.Errorf("failed to get account stats: %w", err)
		}
		stats.Ready = stats.Active - stats.PendingFunding
		return nil
	})
	return stats, err
}

// ConnectKeyStats reports statistics about connect keys, including the total
// number of keys and the breakdown by quota.
func (s *Store) ConnectKeyStats() (stats accounts.ConnectKeyStats, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		rows, err := tx.Query(ctx, `
			SELECT
				ack.quota_name,
				COUNT(*),
				COUNT(*) FILTER (WHERE ack.last_used >= $1 OR EXISTS (
					SELECT 1 FROM accounts a
					WHERE a.connect_key_id = ack.id AND a.deleted_at IS NULL AND a.last_used >= $1
				))
			FROM app_connect_keys ack
			GROUP BY ack.quota_name
			ORDER BY ack.quota_name`,
			time.Now().Add(-accounts.AccountActivityThreshold))
		if err != nil {
			return fmt.Errorf("failed to get connect key stats: %w", err)
		}
		defer rows.Close()

		stats = accounts.ConnectKeyStats{}
		for rows.Next() {
			var qs accounts.ConnectKeyQuotaStats
			if err := rows.Scan(&qs.Quota, &qs.Total, &qs.Active); err != nil {
				return err
			}
			stats.Total += qs.Total
			stats.Active += qs.Active
			stats.Quotas = append(stats.Quotas, qs)
		}
		return rows.Err()
	})
	return
}

// AggregatedHostStats reports aggregated statistics about all hosts, including the
// number of active hosts and scan counts.
func (s *Store) AggregatedHostStats() (stats hosts.AggregatedHostStats, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		if err := tx.QueryRow(ctx, sqlStatSelect(statScans, statScansFailed)).
			Scan(&stats.TotalScans, &stats.FailedScans); err != nil {
			return fmt.Errorf("failed to get scan stats: %w", err)
		}
		if err := tx.QueryRow(ctx, `
			WITH globals AS (
				SELECT scanned_height FROM global_settings
			)
			SELECT
				COUNT(DISTINCT c.host_id),
				COUNT(DISTINCT c.host_id) FILTER (WHERE h.settings_remaining_storage > 0)
			FROM contracts c
			INNER JOIN hosts h ON c.host_id = h.id
			CROSS JOIN globals
			WHERE
				c.good = TRUE AND
				c.state IN (0,1) AND
				c.renewed_to IS NULL AND
				c.proof_height > globals.scanned_height AND
				h.stuck_since IS NULL
		`).Scan(&stats.Active, &stats.GoodForUpload); err != nil {
			return fmt.Errorf("failed to get active hosts: %w", err)
		}
		return nil
	})
	return
}

// HostStats reports statistics about used hosts. We consider a host to be used
// as soon as we spent any funds on it.
func (s *Store) HostStats(offset, limit int) ([]hosts.HostStats, error) {
	var stats []hosts.HostStats
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		stats = stats[:0] // reuse same slice if transaction retries

		rows, err := tx.Query(ctx, `
			WITH `+sqlGlobalsCTE+`,
			selected_hosts AS (
				SELECT
					host.*,
					COALESCE(NOT host.blocked AND (`+sqlUsabilityFilter+`
					) AND EXISTS (
						SELECT 1
						FROM contracts
						WHERE host_id = host.id
							AND state IN (0,1)
							AND renewed_to IS NULL
							AND good
							AND proof_height > globals.scanned_height
					), FALSE) AS usable
				FROM (
					SELECT
						h.id,
						h.public_key,
						h.lost_sectors,
						h.unpinned_sectors,
						h.usage_account_funding,
						h.usage_total_spent,
						h.usage_lost_revisions,
						h.settings_protocol_version,
						h.settings_release,
						h.scans,
						h.scans_failed,
						hb.public_key IS NOT NULL AS blocked,
						COALESCE(hb.reasons, ARRAY[]::TEXT[]) AS blocked_reasons,
						h.stuck_since,
						h.settings_remaining_storage,
						h.last_successful_scan IS NOT NULL AS has_settings,
						(get_byte(h.settings_protocol_version, 0) << 16) + (get_byte(h.settings_protocol_version, 1) << 8) + (get_byte(h.settings_protocol_version, 2)) AS settings_version,
						h.has_quic, h.has_siamux,
						h.recent_uptime,
						h.settings_max_contract_duration,
						h.settings_max_collateral,
						h.settings_collateral,
						h.settings_valid_until,
						h.last_successful_scan,
						h.settings_accepting_contracts,
						h.settings_contract_price,
						h.settings_storage_price,
						h.settings_ingress_price,
						h.settings_egress_price,
						h.settings_free_sector_price
					FROM hosts h
					LEFT JOIN hosts_blocklist hb ON hb.public_key = h.public_key
					WHERE h.usage_total_spent > 0
					ORDER BY h.usage_total_spent DESC
					OFFSET $1
					LIMIT $2
				) host
				CROSS JOIN globals
			)
			SELECT
				h.public_key,
				h.lost_sectors,
				h.unpinned_sectors,
				COALESCE(cs.active_contracts_size, 0) AS active_contracts_size,
				COALESCE(cs.locked_allowance, 0) AS locked_allowance,
				COALESCE(cs.remaining_allowance, 0) AS remaining_allowance,
				h.usage_account_funding,
				h.usage_total_spent,
				h.usage_lost_revisions,
				h.settings_protocol_version,
				h.settings_release,
				h.scans,
				h.scans_failed,
				h.blocked,
				h.blocked_reasons,
				h.stuck_since,
				h.usable,
				h.usable AND h.stuck_since IS NULL AND h.settings_remaining_storage > 0 AS good_for_upload
			FROM selected_hosts h
			LEFT JOIN LATERAL (
			SELECT
				SUM(size) AS active_contracts_size,
				SUM(initial_allowance) AS locked_allowance,
				SUM(remaining_allowance) AS remaining_allowance
			FROM contracts
			WHERE host_id = h.id
				AND state IN (0,1)
				AND renewed_to IS NULL
				AND proof_height > (SELECT scanned_height FROM globals)
			) cs ON TRUE
			ORDER BY h.usage_total_spent DESC;
		`, offset, limit)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var hs hosts.HostStats
			var stuckSince pgtype.Timestamp
			if err := rows.Scan(
				(*sqlPublicKey)(&hs.PublicKey),
				&hs.LostSectors,
				&hs.UnpinnedSectors,
				&hs.ActiveContractsSize,
				(*sqlCurrency)(&hs.LockedAllowance),
				(*sqlCurrency)(&hs.RemainingAllowance),
				(*sqlCurrency)(&hs.AccountUsage),
				(*sqlCurrency)(&hs.TotalUsage),
				(*sqlCurrency)(&hs.LostRevisionUsage),
				(*sqlProtocolVersion)(&hs.ProtocolVersion),
				&hs.Release,
				&hs.Scans,
				&hs.ScansFailed,
				&hs.Blocked,
				&hs.BlockedReasons,
				&stuckSince,
				&hs.Usable,
				&hs.GoodForUpload,
			); err != nil {
				return err
			}
			if stuckSince.Valid {
				hs.StuckSince = &stuckSince.Time
			}
			stats = append(stats, hs)
		}
		return rows.Err()
	})
	return stats, err
}
