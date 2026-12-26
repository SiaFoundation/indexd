package admin

import (
	"strings"
	"time"

	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/internal/prometheus"
)

// PrometheusMetric implements the prometheus.Marshaller interface for the
// account stats response.
func (s AccountStatsResponse) PrometheusMetric() (metrics []prometheus.Metric) {
	return []prometheus.Metric{
		{
			Name:  "indexd_num_registered_accounts",
			Value: float64(s.Registered),
		},
		{
			Name:  "indexd_num_active_accounts",
			Value: float64(s.Active),
		},
		{
			Name:  "indexd_num_ready_accounts",
			Value: float64(s.Ready),
		},
		{
			Name:  "indexd_num_accounts_pending_funding",
			Value: float64(s.PendingFunding),
		},
		{
			Name:  "indexd_accounts_pinned_data_bytes",
			Value: float64(s.PinnedData),
		},
		{
			Name:  "indexd_accounts_pinned_size_bytes",
			Value: float64(s.PinnedSize),
		},
	}
}

// PrometheusMetric implements the prometheus.Marshaller interface for the
// connect key stats response.
func (s ConnectKeyStatsResponse) PrometheusMetric() (metrics []prometheus.Metric) {
	metrics = append(metrics, prometheus.Metric{
		Name:  "indexd_connect_keys_total",
		Value: float64(s.Total),
	})
	metrics = append(metrics, prometheus.Metric{
		Name:  "indexd_connect_keys_active",
		Value: float64(s.Active),
	})
	for _, q := range s.Quotas {
		metrics = append(metrics, prometheus.Metric{
			Name:   "indexd_connect_keys_quota",
			Labels: map[string]any{"quota": q.Quota},
			Value:  float64(q.Total),
		})
		metrics = append(metrics, prometheus.Metric{
			Name:   "indexd_connect_keys_active_quota",
			Labels: map[string]any{"quota": q.Quota},
			Value:  float64(q.Active),
		})
	}
	return
}

// PrometheusMetric implements the prometheus.Marshaller interface for the
// app stats response.
func (s AppStatsResponse) PrometheusMetric() (metrics []prometheus.Metric) {
	for _, a := range s {
		metrics = append(metrics, appStatsMetrics(a)...)
	}
	return
}

func appStatsMetrics(a accounts.AppStats) []prometheus.Metric {
	labels := map[string]any{
		"app_id":   a.AppID.String(),
		"app_name": a.Name,
	}
	return []prometheus.Metric{
		{
			Name:   "indexd_app_num_accounts",
			Labels: labels,
			Value:  float64(a.Accounts),
		},
		{
			Name:   "indexd_app_num_active_accounts",
			Labels: labels,
			Value:  float64(a.Active),
		},
		{
			Name:   "indexd_app_pinned_data_bytes",
			Labels: labels,
			Value:  float64(a.PinnedData),
		},
		{
			Name:   "indexd_app_pinned_size_bytes",
			Labels: labels,
			Value:  float64(a.PinnedSize),
		},
	}
}

// PrometheusMetric implements the prometheus.Marshaller interface for the
// aggregated hosts stats response.
func (s AggregatedHostStatsResponse) PrometheusMetric() (metrics []prometheus.Metric) {
	return []prometheus.Metric{
		{
			Name:  "indexd_hosts_active",
			Value: float64(s.Active),
		},
		{
			Name:  "indexd_hosts_good_for_upload",
			Value: float64(s.GoodForUpload),
		},
		{
			Name:  "indexd_total_host_scans",
			Value: float64(s.TotalScans),
		},
		{
			Name:  "indexd_total_host_scans_failed",
			Value: float64(s.FailedScans),
		},
	}
}

// PrometheusMetric implements the prometheus.Marshaller interface for the
// contracts stats response.
func (s ContractsStatsResponse) PrometheusMetric() (metrics []prometheus.Metric) {
	return []prometheus.Metric{
		{
			Name:  "indexd_contracts_total",
			Value: float64(s.Contracts),
		},
		{
			Name:  "indexd_contracts_bad",
			Value: float64(s.BadContracts),
		},
		{
			Name:  "indexd_contracts_renewing",
			Value: float64(s.Renewing),
		},
		{
			Name:  "indexd_contracts_pending_prune_backfills",
			Value: float64(s.PendingPruneBackfills),
		},
		{
			Name:  "indexd_contracts_tax",
			Value: s.ContractTax.Siacoins(),
		},
		{
			Name:  "indexd_contracts_locked_allowance",
			Value: s.LockedAllowance.Siacoins(),
		},
		{
			Name:  "indexd_contracts_remaining_allowance",
			Value: s.RemainingAllowance.Siacoins(),
		},
		{
			Name:  "indexd_contracts_total_capacity",
			Value: float64(s.TotalCapacity),
		},
		{
			Name:  "indexd_contracts_total_size",
			Value: float64(s.TotalSize),
		},
	}
}

// PrometheusMetric implements the prometheus.Marshaller interface for the
// host stats response.
func (h HostStatsResponse) PrometheusMetric() (metrics []prometheus.Metric) {
	for _, s := range h {
		metrics = append(metrics, hostStatsMetrics(s)...)
	}
	return
}

func hostStatsMetrics(h hosts.HostStats) []prometheus.Metric {
	release := strings.TrimSpace(h.Release)
	if release == "" {
		release = "unknown"
	}

	labels := map[string]any{
		"public_key":       h.PublicKey.String(),
		"protocol_version": h.ProtocolVersion.String(),
		"release":          release,
	}

	metrics := []prometheus.Metric{
		{
			Name:   "indexd_host_account_usage",
			Labels: labels,
			Value:  h.AccountUsage.Siacoins(),
		},
		{
			Name:   "indexd_host_total_usage",
			Labels: labels,
			Value:  h.TotalUsage.Siacoins(),
		},
		{
			Name:   "indexd_host_lost_revision_usage",
			Labels: labels,
			Value:  h.LostRevisionUsage.Siacoins(),
		},
		{
			Name:   "indexd_host_locked_allowance",
			Labels: labels,
			Value:  h.LockedAllowance.Siacoins(),
		},
		{
			Name:   "indexd_host_remaining_allowance",
			Labels: labels,
			Value:  h.RemainingAllowance.Siacoins(),
		},
		{
			Name:   "indexd_host_scans",
			Labels: labels,
			Value:  float64(h.Scans),
		},
		{
			Name:   "indexd_host_scans_failed",
			Labels: labels,
			Value:  float64(h.ScansFailed),
		},
		{
			Name:   "indexd_host_lost_sectors",
			Labels: labels,
			Value:  float64(h.LostSectors),
		},
		{
			Name:   "indexd_host_unpinned_sectors",
			Labels: labels,
			Value:  float64(h.UnpinnedSectors),
		},
		{
			Name:   "indexd_host_active_contracts_size",
			Labels: labels,
			Value:  float64(h.ActiveContractsSize),
		},
		{
			Name:   "indexd_host_blocked",
			Labels: labels,
			Value: func() float64 {
				if h.Blocked {
					return 1
				}
				return 0
			}(),
		},
		{
			Name:   "indexd_host_stuck",
			Labels: labels,
			Value: func() float64 {
				if h.StuckSince != nil {
					return 1
				}
				return 0
			}(),
		},
		{
			Name:   "indexd_host_stuck_since",
			Labels: labels,
			Value: func() float64 {
				if h.StuckSince != nil {
					return float64(time.Since(*h.StuckSince).Milliseconds())
				}
				return 0
			}(),
		},
		{
			Name:   "indexd_host_usable",
			Labels: labels,
			Value: func() float64 {
				if h.Usable {
					return 1
				}
				return 0
			}(),
		},
		{
			Name:   "indexd_host_good_for_upload",
			Labels: labels,
			Value: func() float64 {
				if h.GoodForUpload {
					return 1
				}
				return 0
			}(),
		},
	}

	for _, reason := range h.BlockedReasons {
		metrics = append(metrics, prometheus.Metric{
			Name: "indexd_host_blocked_reason",
			Labels: map[string]any{
				"public_key": h.PublicKey.String(),
				"reason":     reason,
			},
			Value: 1,
		})
	}

	if h.Blocked && len(h.BlockedReasons) == 0 {
		metrics = append(metrics, prometheus.Metric{
			Name: "indexd_host_blocked_reason",
			Labels: map[string]any{
				"public_key": h.PublicKey.String(),
				"reason":     "Unknown",
			},
			Value: 1,
		})
	}

	return metrics
}

// PrometheusMetric implements the prometheus.Marshaller interface for the
// object stats response.
func (s ObjectStatsResponse) PrometheusMetric() (metrics []prometheus.Metric) {
	return []prometheus.Metric{
		{
			Name:  "indexd_num_unpublished_object_events",
			Value: float64(s.UnpublishedEvents),
		},
	}
}

// PrometheusMetric implements the prometheus.Marshaller interface for the
// sector stats response.
func (s SectorsStatsResponse) PrometheusMetric() (metrics []prometheus.Metric) {
	return []prometheus.Metric{
		{
			Name:  "indexd_num_slabs",
			Value: float64(s.Slabs),
		},
		{
			Name:  "indexd_num_migrated_sectors",
			Value: float64(s.Migrated),
		},
		{
			Name:  "indexd_num_pinned_sectors",
			Value: float64(s.Pinned),
		},
		{
			Name:  "indexd_num_unpinnable_sectors",
			Value: float64(s.Unpinnable),
		},
		{
			Name:  "indexd_num_unpinned_sectors",
			Value: float64(s.Unpinned),
		},
		{
			Name:  "indexd_num_trashed_sectors",
			Value: float64(s.Trashed),
		},
		{
			Name:  "indexd_num_lost_sectors",
			Value: float64(s.Lost),
		},
		{
			Name:  "indexd_num_checked_sectors",
			Value: float64(s.Checked),
		},
		{
			Name:  "indexd_num_failed_check_sectors",
			Value: float64(s.CheckFailed),
		},
		{
			Name:  "indexd_num_unrecoverable_slabs",
			Value: float64(s.UnrecoverableSlabs),
		},
		{
			Name:  "indexd_num_stuck_slabs",
			Value: float64(s.StuckSlabs),
		},
	}
}

// PrometheusMetric implements the prometheus.Marshaller interface for the state
// response.
func (s State) PrometheusMetric() (metrics []prometheus.Metric) {
	labels := map[string]any{
		"version":    s.Version,
		"commit":     s.Commit,
		"os":         s.OS,
		"build_time": s.BuildTime.String(),

		"network": s.Network,
	}
	return []prometheus.Metric{
		{
			Name:   "indexd_state",
			Labels: labels,
			Value:  1,
		},
		{
			Name:  "indexd_scan_height",
			Value: float64(s.ScanHeight),
		},
		{
			Name:  "indexd_sync_height",
			Value: float64(s.SyncHeight),
		},
		{
			Name:  "indexd_runtime",
			Value: float64(time.Since(s.StartTime).Milliseconds()),
		},
	}
}

// PrometheusMetric implements the prometheus.Marshaller interface for the
// wallet response.
func (w WalletResponse) PrometheusMetric() (metrics []prometheus.Metric) {
	return []prometheus.Metric{
		{
			Name:  "indexd_wallet_spendable",
			Value: w.Spendable.Siacoins(),
		},
		{
			Name:  "indexd_wallet_confirmed",
			Value: w.Confirmed.Siacoins(),
		},
		{
			Name:  "indexd_wallet_unconfirmed",
			Value: w.Unconfirmed.Siacoins(),
		},
		{
			Name:  "indexd_wallet_immature",
			Value: w.Immature.Siacoins(),
		}}
}
