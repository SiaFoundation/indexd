package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/contracts"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/slabs"
	"go.uber.org/zap/zaptest"
)

// nolint:misspell
const initialSchema = `
CREATE TABLE quotas (
    name TEXT PRIMARY KEY CHECK (LENGTH(name) > 0 AND LENGTH(name) <= 32), -- unique, human-readable key
    description TEXT NOT NULL,
    max_pinned_data BIGINT NOT NULL CHECK (max_pinned_data >= 0), -- max pinned data in bytes
    total_uses INTEGER NOT NULL CHECK (total_uses >= 0),
    fund_target_bytes BIGINT NOT NULL CHECK (fund_target_bytes >= 0) -- funding target in bytes per host (0 means no funding)
);

-- insert default quota: 1TB max data, 5 total uses, 16 GB fund target
INSERT INTO quotas (name, description, max_pinned_data, total_uses, fund_target_bytes)
VALUES ('default', 'Default quota', 1000000000000, 5, 16000000000);

CREATE TABLE app_connect_keys (
    id SERIAL PRIMARY KEY,
    user_secret BYTEA UNIQUE NOT NULL CHECK (LENGTH(user_secret) = 32),
    app_key TEXT UNIQUE NOT NULL,
    use_description TEXT NOT NULL,
    quota_name TEXT NOT NULL REFERENCES quotas(name),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    last_used TIMESTAMP WITH TIME ZONE,
    pinned_data BIGINT NOT NULL DEFAULT 0 CHECK (pinned_data >= 0), -- total pinned data in bytes before redundancy
    pinned_size BIGINT NOT NULL DEFAULT 0 CHECK (pinned_size >= 0) -- total pinned data in bytes including redundancy
);
CREATE INDEX app_connect_keys_quota_name_idx ON app_connect_keys(quota_name);

CREATE TABLE accounts (
    id SERIAL PRIMARY KEY,
    public_key BYTEA UNIQUE NOT NULL CHECK (LENGTH(public_key) = 32),
    connect_key_id INTEGER NOT NULL REFERENCES app_connect_keys(id),

    pinned_data BIGINT NOT NULL DEFAULT 0 CHECK (pinned_data >= 0), -- total pinned data in bytes before redundancy
    pinned_size BIGINT NOT NULL DEFAULT 0 CHECK (pinned_size >= 0), -- total pinned data in bytes including redundancy
    max_pinned_data BIGINT NOT NULL CHECK (max_pinned_data >= 0), -- max pinned data in bytes
    app_id BYTEA NOT NULL DEFAULT '\x0000000000000000000000000000000000000000000000000000000000000000'::bytea CHECK (LENGTH(app_id) = 32), -- app identifier
    name TEXT NOT NULL DEFAULT '',
    description TEXT NOT NULL DEFAULT '',
    logo_url TEXT NOT NULL DEFAULT '',
    service_url TEXT NOT NULL DEFAULT '',
    last_used TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    deleted_at TIMESTAMP WITH TIME ZONE
);
CREATE INDEX accounts_last_used_idx ON accounts(last_used);
CREATE INDEX accounts_deleted_at_idx ON accounts(deleted_at);
CREATE INDEX accounts_connect_key_id_idx ON accounts(connect_key_id);
CREATE INDEX accounts_app_id_idx ON accounts(app_id) WHERE deleted_at IS NULL;

CREATE TABLE hosts (
    id SERIAL PRIMARY KEY,
    public_key BYTEA UNIQUE NOT NULL CHECK (LENGTH(public_key) = 32),
    consecutive_failed_scans INTEGER NOT NULL DEFAULT 0,
    recent_uptime DOUBLE PRECISION NOT NULL DEFAULT 0.9 CHECK (recent_uptime > 0 AND recent_uptime < 1),
    last_integrity_check TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    last_failed_scan TIMESTAMP WITH TIME ZONE,
    last_successful_scan TIMESTAMP WITH TIME ZONE,
    last_announcement TIMESTAMP WITH TIME ZONE NOT NULL,
    next_scan TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    country_code TEXT NOT NULL DEFAULT '',
    location POINT NOT NULL DEFAULT POINT(0.0, 0.0),
    lost_sectors INTEGER NOT NULL DEFAULT 0,
    unpinned_sectors INTEGER NOT NULL DEFAULT 0 CHECK (unpinned_sectors >= 0),
    stuck_since TIMESTAMP WITH TIME ZONE,

    scans INTEGER NOT NULL DEFAULT 0 CHECK (scans >= 0),
    scans_failed INTEGER NOT NULL DEFAULT 0 CHECK (scans_failed >= 0),

    usage_account_funding NUMERIC(50,0) NOT NULL DEFAULT 0,
    usage_total_spent NUMERIC(50,0) NOT NULL DEFAULT 0,

    settings_protocol_version BYTEA NOT NULL DEFAULT '\x000000'::bytea CHECK (LENGTH(settings_protocol_version) = 3),
    settings_release TEXT NOT NULL DEFAULT '',
    settings_wallet_address BYTEA NOT NULL DEFAULT '\x0000000000000000000000000000000000000000000000000000000000000000'::bytea CHECK (LENGTH(settings_wallet_address) = 32),
    settings_accepting_contracts BOOLEAN NOT NULL DEFAULT FALSE,
    settings_max_collateral NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_max_contract_duration BIGINT NOT NULL DEFAULT 0,
    settings_remaining_storage BIGINT NOT NULL DEFAULT 0,
    settings_total_storage BIGINT NOT NULL DEFAULT 0,
    settings_contract_price NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_collateral NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_storage_price NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_ingress_price NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_egress_price NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_free_sector_price NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_tip_height BIGINT NOT NULL DEFAULT 0,
    settings_valid_until TIMESTAMP WITH TIME ZONE,
    settings_signature BYTEA NOT NULL DEFAULT '\x00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000'::bytea CHECK (LENGTH(settings_signature) = 64)
);
CREATE INDEX hosts_next_scan_idx ON hosts(next_scan);

-- speed up querying for stuck hosts
CREATE INDEX hosts_stuck_since_idx ON hosts(stuck_since) WHERE stuck_since IS NOT NULL;

CREATE INDEX hosts_last_integrity_check_idx ON hosts(last_integrity_check ASC);
CREATE INDEX hosts_lost_sectors_idx ON hosts(lost_sectors);
CREATE INDEX hosts_usage_total_spent_idx ON hosts(usage_total_spent DESC);

-- speed up querying by country
CREATE INDEX hosts_country_code_idx ON hosts(country_code);

-- speed up ordering by distance to a location
CREATE INDEX hosts_location_gist_idx ON hosts USING GIST (location);

CREATE TABLE account_hosts (
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    next_fund TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    consecutive_failed_funds INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT account_hosts_pk PRIMARY KEY (account_id, host_id)
);
CREATE INDEX account_hosts_host_id_next_fund_idx ON account_hosts (host_id, next_fund);
CREATE INDEX account_hosts_account_id_consecutive_failed_funds_idx ON account_hosts (account_id, consecutive_failed_funds);

CREATE TABLE hosts_blocklist (
    public_key BYTEA PRIMARY KEY CHECK (LENGTH(public_key) = 32),
    added TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    reasons TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[]
);
CREATE INDEX hosts_blocklist_reasons_gin_idx ON hosts_blocklist USING GIN(reasons);

CREATE TABLE host_addresses (
    id SERIAL PRIMARY KEY,
    host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    net_address TEXT NOT NULL,
    protocol SMALLINT NOT NULL
);
CREATE INDEX host_addresses_host_id_idx ON host_addresses (host_id);

CREATE TABLE syncer_peers (
    ip_address INET NOT NULL,
    port INTEGER NOT NULL CHECK (port BETWEEN 1 AND 65535),
    first_seen TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    last_connect TIMESTAMP WITH TIME ZONE,
    synced_blocks INTEGER NOT NULL DEFAULT 0 CHECK (synced_blocks >= 0),
    sync_duration INTEGER NOT NULL DEFAULT 0 CHECK (sync_duration >= 0),
    PRIMARY KEY (ip_address, port)
);

CREATE TABLE syncer_bans (
    net_cidr CIDR PRIMARY KEY,
    expiration TIMESTAMP WITH TIME ZONE NOT NULL,
    reason TEXT NOT NULL
);
CREATE INDEX syncer_bans_expiration_idx ON syncer_bans (expiration);
CREATE INDEX syncer_bans_net_cidr_idx ON syncer_bans USING gist (net_cidr inet_ops); -- fast subnet matches

CREATE TABLE wallet_broadcasted_sets (
    id SERIAL PRIMARY KEY,
    chain_index BYTEA NOT NULL CHECK (LENGTH(chain_index) = 8+32),
    set_id BYTEA UNIQUE NOT NULL CHECK (LENGTH(set_id) = 32),
    transactions BYTEA NOT NULL,
    broadcasted_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE wallet_events (
    id SERIAL PRIMARY KEY,
    chain_index BYTEA NOT NULL CHECK (LENGTH(chain_index) = 8+32),
    maturity_height INTEGER NOT NULL,
    event_id BYTEA UNIQUE NOT NULL CHECK (LENGTH(event_id) = 32),
    event_type TEXT NOT NULL,
    event_data BYTEA NOT NULL
);
CREATE INDEX wallet_events_chain_index_idx ON wallet_events(chain_index);
CREATE INDEX wallet_events_maturity_height_id_idx ON wallet_events(maturity_height DESC, id DESC);

CREATE TABLE wallet_siacoin_elements (
    id SERIAL PRIMARY KEY,
    output_id BYTEA UNIQUE NOT NULL CHECK (LENGTH(output_id) = 32),
    value NUMERIC(50,0) NOT NULL,
    address BYTEA NOT NULL CHECK (LENGTH(address) = 32),
    merkle_proof BYTEA NOT NULL,
    leaf_index INTEGER NOT NULL,
    maturity_height INTEGER NOT NULL
);

CREATE TABLE global_settings (
    id INTEGER PRIMARY KEY NOT NULL DEFAULT 0 CHECK (id = 0), -- enforce a single row
    db_version INTEGER NOT NULL, -- used for migrations

    -- chain index of the last scanned block
    scanned_height BIGINT NOT NULL DEFAULT 0 CHECK(scanned_height >= 0),
    scanned_block_id BYTEA NOT NULL DEFAULT '\x0000000000000000000000000000000000000000000000000000000000000000'::bytea CHECK (LENGTH(scanned_block_id) = 32),

    -- wallet info
    wallet_hash BYTEA CHECK(wallet_hash IS NULL OR LENGTH(wallet_hash) = 32), -- used to prevent wallet seed changes

    -- contract manager settings
    contracts_maintenance_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    contracts_wanted INTEGER NOT NULL DEFAULT 50 CHECK(contracts_wanted > 0), -- number of contracts to maintain
    contracts_renew_window INTEGER NOT NULL DEFAULT 144 * 7 * 2 CHECK(contracts_renew_window > 0), -- 2 weeks
    contracts_period INTEGER NOT NULL DEFAULT 144 * 7 * 6 CHECK(contracts_period > contracts_renew_window), -- 6 weeks

    -- host manager settings
    hosts_min_protocol_version BYTEA, -- used for host checks
    hosts_min_collateral NUMERIC(50,0), -- hastings / byte / block
    hosts_max_storage_price NUMERIC(50,0), -- hastings / byte / block
    hosts_max_ingress_price NUMERIC(50,0), -- hastings / byte
    hosts_max_egress_price NUMERIC(50,0), -- hastings / byte

    -- pin manager settings
    pins_currency VARCHAR(3) NOT NULL DEFAULT '',
    pins_min_collateral DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (pins_min_collateral >= 0),
    pins_max_storage_price DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (pins_max_storage_price >= 0),
    pins_max_ingress_price DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (pins_max_ingress_price >= 0),
    pins_max_egress_price DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (pins_max_egress_price >= 0)
);

CREATE TABLE contracts (
  id SERIAL PRIMARY KEY,
  host_id INTEGER REFERENCES hosts(id) NOT NULL,
  contract_id BYTEA NOT NULL UNIQUE CHECK (LENGTH(contract_id) = 32),

  -- lifetime related columns
  formation TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
  proof_height BIGINT NOT NULL, -- start of proof window
  expiration_height BIGINT NOT NULL, -- end of proof window
  renewed_from BYTEA UNIQUE REFERENCES contracts(contract_id),
  renewed_to BYTEA UNIQUE REFERENCES contracts(contract_id),
  revision_number INTEGER NOT NULL DEFAULT 0 CHECK(revision_number >= 0),
  state SMALLINT NOT NULL DEFAULT 0, -- 0 = 'pending', 1 = 'active', 2 = 'resolved', 3 = 'expired', 4 = 'rejected'

  -- revision broadcast related columns
  last_broadcast_attempt TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),

  -- contract pruning
  next_prune TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW() + INTERVAL '1 day',

  -- metrics for visualization (not ACID)
  capacity BIGINT NOT NULL DEFAULT 0 CHECK(capacity >= size),
  size BIGINT NOT NULL DEFAULT 0 CHECK(size >= 0),

  -- costs
  contract_price DECIMAL(50, 0) NOT NULL, -- used to display cost of forming contract
  initial_allowance DECIMAL(50, 0) NOT NULL, -- used when refreshing contract to increase budget
  remaining_allowance DECIMAL(50, 0) NOT NULL DEFAULT 0 CHECK(remaining_allowance >= 0), -- remaining allowance
  miner_fee DECIMAL(50, 0) NOT NULL, -- miner fee added when forming/renewing contract
  used_collateral DECIMAL(50, 0) NOT NULL DEFAULT 0 CHECK(used_collateral <= total_collateral), -- collateral (allocated)
  total_collateral DECIMAL(50, 0) NOT NULL, -- total collateral (allocated+unallocated)

  -- contract state
  good BOOLEAN NOT NULL DEFAULT TRUE,

  -- spending (not ACID)
  append_sector_spending DECIMAL(50, 0) NOT NULL DEFAULT 0,
  free_sector_spending DECIMAL(50, 0) NOT NULL DEFAULT 0,
  fund_account_spending DECIMAL(50, 0) NOT NULL DEFAULT 0,
  sector_roots_spending DECIMAL(50, 0) NOT NULL DEFAULT 0,

  -- raw contract revision data
  raw_revision BYTEA NOT NULL
);

-- foreign key constraint index
CREATE INDEX contracts_host_id_idx ON contracts(host_id);

-- fetching contracts statistics
CREATE INDEX contracts_active_host_size_idx ON contracts(proof_height, host_id) INCLUDE (good, capacity, size) WHERE state IN (0,1) AND renewed_to IS NULL;

 -- listing contracts
CREATE INDEX contracts_host_id_active_good_idx ON contracts(host_id) WHERE state IN (0,1) AND renewed_to IS NULL AND good;
CREATE INDEX contracts_host_id_active_bad_idx ON contracts(host_id) WHERE state IN (0,1) AND renewed_to IS NULL AND NOT good;
CREATE INDEX contracts_host_id_inactive_good_idx ON contracts (host_id) WHERE state IN (2,3,4) AND good;
CREATE INDEX contracts_host_id_inactive_bad_idx ON contracts (host_id) WHERE state IN (2,3,4) AND NOT good;

-- contracts for broadcasting
CREATE INDEX contracts_last_broadcast_attempt_active_idx ON contracts (last_broadcast_attempt ASC, contract_id) WHERE state IN (0,1) AND renewed_to IS NULL;

-- contract elements for broadcasting
CREATE INDEX contracts_expiration_height_contract_id_idx ON contracts (expiration_height, contract_id) WHERE state = 1 AND renewed_to IS NULL;

-- contracts for funding
CREATE INDEX contracts_host_id_remaining_allowance_active_idx ON contracts (host_id, remaining_allowance DESC, contract_id) WHERE state IN (0,1) AND renewed_to IS NULL AND good AND remaining_allowance > 0;

-- contracts for pruning
CREATE INDEX contracts_size_contract_id_idx ON contracts (host_id, size DESC, contract_id) INCLUDE(next_prune) WHERE state IN (0,1) AND renewed_to IS NULL AND good AND remaining_allowance > 0;

-- hosts for pruning
CREATE INDEX contracts_next_prune_host_id_idx ON contracts (next_prune, host_id) WHERE state IN (0,1) AND renewed_to IS NULL AND good;

-- rejecting contracts
CREATE INDEX contracts_formation_pending_idx ON contracts(formation) WHERE state = 0;

CREATE TABLE contract_sectors_map (
    id SERIAL PRIMARY KEY,
    contract_id BYTEA UNIQUE REFERENCES contracts(contract_id) NOT NULL
);
CREATE INDEX contract_sectors_map_contract_id_idx ON contract_sectors_map(contract_id);

CREATE TABLE contract_elements (
    id SERIAL PRIMARY KEY,
    contract_id BYTEA NOT NULL UNIQUE REFERENCES contracts(contract_id) ON DELETE CASCADE,
    contract BYTEA NOT NULL,
    leaf_index INTEGER NOT NULL,
    merkle_proof BYTEA NOT NULL
);

CREATE TABLE slabs (
    id BIGSERIAL PRIMARY KEY, -- internal db id

    pinned_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(), -- allow sorting by pinned time
    digest BYTEA UNIQUE NOT NULL CHECK(LENGTH(digest) = 32), -- unique identifier for the slab derived from sector roots

    encryption_key BYTEA NOT NULL,
    min_shards SMALLINT NOT NULL CHECK(min_shards > 0),

    consecutive_failed_repairs SMALLINT NOT NULL DEFAULT 0 CHECK (consecutive_failed_repairs >= 0),
    next_repair_attempt TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()

);
CREATE INDEX slabs_pinned_at_idx ON slabs(pinned_at ASC);

-- speeds up lookup of unhealthy slabs
CREATE INDEX slabs_id_next_repair_attempt_idx ON slabs(next_repair_attempt ASC);

CREATE TABLE objects (
    id BIGSERIAL PRIMARY KEY,
    object_key BYTEA NOT NULL CHECK(LENGTH(object_key) = 32),
    encrypted_data_key BYTEA UNIQUE NOT NULL CHECK(LENGTH(encrypted_data_key) = 72), -- user provided, data encryption key (xchacha20 nonce + key + tag)
    encrypted_meta_key BYTEA UNIQUE CHECK(LENGTH(encrypted_meta_key) = 72), -- user provided, metadata encryption key (xchacha20 nonce + key + tag)
    account_id INTEGER REFERENCES accounts(id) NOT NULL, -- account that owns object
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(), -- allow sorting by update time
    encrypted_metadata BYTEA, -- user provided, encrypted metadata
    data_signature BYTEA UNIQUE NOT NULL CHECK(LENGTH(data_signature) = 64), -- signature of blake2b(object_key || encrypted_data_key)
    meta_signature BYTEA UNIQUE NOT NULL CHECK(LENGTH(meta_signature) = 64) -- signature of blake2b(object ID || metadata key || encrypted_metadata)
);

-- object_key is unique per account
CREATE UNIQUE INDEX objects_account_id_object_key_idx ON objects(account_id, object_key);

CREATE TABLE object_slabs (
    object_id BIGINT REFERENCES objects(id) ON DELETE CASCADE,
    slab_digest BYTEA REFERENCES slabs(digest) ON DELETE CASCADE,
    slab_index INTEGER NOT NULL, -- index within corresponding object to retrieve slabs in right order
    slab_offset INTEGER NOT NULL, -- offset within slab
    slab_length INTEGER NOT NULL, -- length of object data within slab
    PRIMARY KEY (object_id, slab_digest, slab_index)
);

-- foreign key constraint indices
-- CREATE INDEX object_slabs_object_id_idx ON object_slabs(object_id); -- covered by object_slabs_object_id_slab_index_idx
CREATE INDEX object_slabs_slab_digest_idx ON object_slabs(slab_digest);

-- speed up sorting by slab_index
CREATE INDEX object_slabs_object_id_slab_index_idx ON object_slabs(object_id, slab_index ASC);

CREATE TABLE object_events (
    object_key BYTEA NOT NULL CHECK(LENGTH(object_key) = 32), -- not a FK since deletions need to hang around
    account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    was_deleted BOOLEAN NOT NULL, -- true if deleted, false otherwise
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(), -- last time the object was created/updated/deleted
    PRIMARY KEY (account_id, object_key)
);

-- fast sorting by update time and key
CREATE INDEX object_events_updated_at_object_key_idx ON object_events(updated_at ASC, object_key ASC);

CREATE TABLE account_slabs (
    account_id INTEGER REFERENCES accounts(id) NOT NULL, -- account that owns slab
    slab_id BIGSERIAL REFERENCES slabs(id) NOT NULL,
    PRIMARY KEY (account_id, slab_id)
);

-- speed up query used when unpinning slabs
CREATE INDEX account_slabs_slab_id_idx ON account_slabs(slab_id);

CREATE TABLE sectors (
    id BIGSERIAL PRIMARY KEY,
    sector_root BYTEA UNIQUE NOT NULL,

    -- uploading
    -- NOTE: contract_sectors_map_id should always be NULL when host_id is NULL
    host_id INTEGER REFERENCES hosts(id), -- host that stores sector
    contract_sectors_map_id INTEGER REFERENCES contract_sectors_map(id) DEFAULT NULL CHECK((host_id IS NULL AND contract_sectors_map_id IS NULL) OR host_id IS NOT NULL), -- null if not pinned
    uploaded_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(), -- allow sorting by upload time

    -- data integrity
    next_integrity_check TIMESTAMP WITH TIME ZONE NOT NULL,
    consecutive_failed_checks SMALLINT NOT NULL DEFAULT 0,

    -- statistics
    num_migrated INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE stats (
    stat_name TEXT PRIMARY KEY NOT NULL,
    stat_value BIGINT NOT NULL DEFAULT 0 CHECK (stat_value >= 0)
);

-- quick lookup of sectors that failed the integrity checks too many times
CREATE INDEX sectors_consecutive_failed_checks_idx ON sectors(host_id, consecutive_failed_checks) WHERE consecutive_failed_checks > 0;

-- quick lookup of sectors to pin prioritized by upload time
CREATE INDEX sectors_contract_sectors_map_id_uploaded_at_idx ON sectors(contract_sectors_map_id, uploaded_at ASC);

-- speed up lookup of unpinned sectors
CREATE INDEX sectors_host_id_uploaded_at_idx ON sectors(host_id, uploaded_at ASC) WHERE contract_sectors_map_id IS NULL;

-- speed up prunable roots check
CREATE INDEX sectors_contract_sectors_map_id_sector_root_idx ON sectors(contract_sectors_map_id, sector_root);

-- foreign key constraint keys
CREATE INDEX sectors_host_id_idx ON sectors(host_id);
-- CREATE INDEX sectors_contract_sectors_map_id_idx ON sectors(contract_sectors_map_id); -- covered by sectors_contract_sectors_map_id_uploaded_at_idx

-- speed up integrity check query
CREATE INDEX sectors_host_id_next_integrity_check_idx ON sectors(host_id, next_integrity_check ASC);

-- speed up hosts for pinning query
CREATE INDEX sectors_host_id_null_contract_map_idx ON sectors(host_id) WHERE contract_sectors_map_id IS NULL;

-- speed up querying sectors of a host by root
CREATE INDEX sectors_host_id_sector_root_idx ON sectors(host_id, sector_root);

-- for pruning unpinned sectors
CREATE INDEX sectors_uploaded_at_unpinned_idx ON sectors(uploaded_at) WHERE host_id IS NOT NULL AND contract_sectors_map_id IS NULL;

CREATE TABLE slab_sectors (
    slab_id BIGINT REFERENCES slabs(id) ON DELETE CASCADE,
    sector_id BIGINT REFERENCES sectors(id) ON DELETE CASCADE,
    slab_index SMALLINT NOT NULL, -- index within corresponding slab to retrieve sectors in right order
    PRIMARY KEY (slab_id, sector_id)
);

-- speed up fetching sectors for slab ordered by their position within the slab
CREATE UNIQUE INDEX slab_sectors_slab_id_slab_index_idx ON slab_sectors(slab_id, slab_index ASC);

-- speeds up finding sectors for deletion when unpinning slabs
CREATE UNIQUE INDEX slab_sectors_sector_id_slab_id_idx ON slab_sectors(sector_id, slab_id);
`

// initV1Database brings up a database at the initial schema version, seeds it
// with seed, runs beforeOpen and returns it migrated to the current version.
func initV1Database(t *testing.T, ci ConnectionInfo, seed string, beforeOpen ...func(*pgxpool.Pool)) *Store {
	t.Helper()
	ctx := context.Background()
	t.Cleanup(func() {
		pool, err := pgxpool.New(ctx, ci.String())
		if err != nil {
			t.Fatal(err)
		} else if _, err := pool.Exec(ctx, `DROP SCHEMA public CASCADE;CREATE SCHEMA public;`); err != nil {
			t.Fatal(err)
		}
		pool.Close()
	})

	if err := ensureDatabase(ctx, ci); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, ci.String())
	if err != nil {
		t.Fatal(err)
	} else if _, err := pool.Exec(ctx, initialSchema); err != nil {
		t.Fatal(err)
	} else if _, err := pool.Exec(ctx, `INSERT INTO global_settings(id, db_version) VALUES (0, 1);`); err != nil {
		t.Fatal(err)
	} else if seed != "" {
		if _, err := pool.Exec(ctx, seed); err != nil {
			t.Fatal(err)
		}
	}
	for _, fn := range beforeOpen {
		fn(pool)
	}
	pool.Close()

	store, err := NewStore(ctx, ci, contracts.DefaultMaintenanceSettings, hosts.DefaultUsabilitySettings, zaptest.NewLogger(t))
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// TestMigrationCarriesOverUnrecoverableSlabs asserts unrecoverable slabs stay
// unrecoverable after the migration.
func TestMigrationCarriesOverUnrecoverableSlabs(t *testing.T) {
	ctx := context.Background()
	const previousVersion = 25 // last schema with the unrecoverable flag
	store := initV1Database(t, connectionInfoFromEnv(), "", func(pool *pgxpool.Pool) {
		old := &Store{pool: pool, log: zaptest.NewLogger(t)}
		if err := old.upgradeDatabase(1, previousVersion); err != nil {
			t.Fatal(err)
		} else if _, err := pool.Exec(ctx, `
			INSERT INTO slabs (digest, encryption_key, min_shards, consecutive_failed_repairs, unrecoverable, unrecoverable_reason)
			VALUES
				(sha256('healthy'), sha256('healthy'), 1, 0, FALSE, NULL),
				(sha256('stuck'), sha256('stuck'), 1, 2, FALSE, NULL),
				(sha256('unrecoverable'), sha256('unrecoverable'), 1, 2, TRUE, 'shard root mismatch')`); err != nil {
			t.Fatal(err)
		}
	})
	defer store.Close()

	tests := []struct {
		name   string
		since  sql.NullTime
		reason sql.NullString
	}{
		{name: "healthy"},
		{name: "stuck"},
		{name: "unrecoverable", since: sql.NullTime{Time: time.Unix(0, 0), Valid: true}, reason: sql.NullString{String: "shard root mismatch", Valid: true}},
	}
	for _, test := range tests {
		var since sql.NullTime
		var reason sql.NullString
		if err := store.pool.QueryRow(ctx, `SELECT unrecoverable_since, unrecoverable_reason FROM slabs WHERE digest = sha256($1::bytea)`, []byte(test.name)).Scan(&since, &reason); err != nil {
			t.Fatal(err)
		} else if since.Valid != test.since.Valid || !since.Time.Equal(test.since.Time) {
			t.Fatalf("expected %s slab unrecoverable since %v, got %v", test.name, test.since, since)
		} else if reason != test.reason {
			t.Fatalf("expected %s slab reason %v, got %v", test.name, test.reason, reason)
		}
	}

	assertStats := func(unrecoverable, stuck int64) {
		t.Helper()
		var gotUnrecoverable, gotStuck int64
		if err := store.pool.QueryRow(ctx, sqlStatSelect(statUnrecoverableSlabs, statStuckSlabs)).Scan(&gotUnrecoverable, &gotStuck); err != nil {
			t.Fatal(err)
		} else if gotUnrecoverable != unrecoverable {
			t.Fatalf("expected %d unrecoverable slabs, got %d", unrecoverable, gotUnrecoverable)
		} else if gotStuck != stuck {
			t.Fatalf("expected %d stuck slabs, got %d", stuck, gotStuck)
		}
	}
	assertStats(1, 1)

	// the recreated triggers continue from the carried over counters
	if _, err := store.pool.Exec(ctx, `DELETE FROM slabs`); err != nil {
		t.Fatal(err)
	}
	assertStats(0, 0)
}

// TestMigrationQueuesMarkedSlabs asserts the migration schedules a republish of
// the objects already on an unrecoverable slab.
func TestMigrationQueuesMarkedSlabs(t *testing.T) {
	ctx := context.Background()
	const previousVersion = 35 // last schema without the republish queue
	store := initV1Database(t, connectionInfoFromEnv(), "", func(pool *pgxpool.Pool) {
		old := &Store{pool: pool, log: zaptest.NewLogger(t)}
		if err := old.upgradeDatabase(1, previousVersion); err != nil {
			t.Fatal(err)
		} else if _, err := pool.Exec(ctx, `
			INSERT INTO quotas (name, description, max_pinned_data, total_uses, fund_target_bytes) VALUES ('test', 'test', 0, 0, 0);
			INSERT INTO app_connect_keys (user_secret, app_key, use_description, quota_name) VALUES (sha256('secret'), 'key', 'test', 'test');
			INSERT INTO accounts (public_key, connect_key_id, max_pinned_data) VALUES (sha256('account'), 1, 0);
			INSERT INTO slabs (digest, encryption_key, min_shards, unrecoverable_since, unrecoverable_reason)
			VALUES (sha256('marked'), sha256('marked'), 1, 'epoch', 'shard root mismatch'), (sha256('healthy'), sha256('healthy'), 1, NULL, NULL);
			INSERT INTO objects (object_key, account_id, encrypted_data_key, data_signature, meta_signature, size)
			SELECT sha256(k::bytea), 1, substring(sha512(k::bytea) || sha256(k::bytea) FROM 1 FOR 72), sha512(k::bytea), sha512(('meta' || k)::bytea), 0
			FROM (VALUES ('affected'), ('control')) v(k);
			INSERT INTO object_slabs (object_id, slab_digest, slab_index, slab_offset, slab_length)
			VALUES (1, sha256('marked'), 0, 0, 10), (2, sha256('healthy'), 0, 0, 10);
			INSERT INTO object_events (object_key, account_id, was_deleted, updated_at)
			VALUES
				(sha256('control'), 1, FALSE, date_trunc('second', NOW()) - INTERVAL '2 minutes'),
				(sha256('affected'), 1, FALSE, date_trunc('second', NOW()) - INTERVAL '1 minute');
			INSERT INTO spaces (space_key, owner_account_id, signature) VALUES (sha256('space'), 1, sha512('space'));
			INSERT INTO space_objects (space_id, object_key, encrypted_data_key, data_signature, meta_signature, size, pinned_data, pinned_size)
			SELECT 1, sha256(k::bytea), substring(sha512(k::bytea) || sha256(k::bytea) FROM 1 FOR 72), sha512(k::bytea), sha512(('meta' || k)::bytea), 0, 0, 0
			FROM (VALUES ('affected'), ('control')) v(k);
			INSERT INTO space_object_slabs (object_id, slab_digest, slab_index, slab_offset, slab_length)
			VALUES (1, sha256('marked'), 0, 0, 10), (2, sha256('healthy'), 0, 0, 10);
			INSERT INTO space_object_events (space_id, object_key, was_deleted, updated_at)
			VALUES
				(1, sha256('control'), FALSE, date_trunc('second', NOW()) - INTERVAL '2 minutes'),
				(1, sha256('affected'), FALSE, date_trunc('second', NOW()) - INTERVAL '1 minute')`); err != nil {
			t.Fatal(err)
		}
	})
	defer store.Close()

	assertPending := func(slab string, expected bool) {
		t.Helper()
		var pending bool
		if err := store.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM slab_republish_queue WHERE slab_digest = sha256($1::bytea))`, []byte(slab)).Scan(&pending); err != nil {
			t.Fatal(err)
		} else if pending != expected {
			t.Fatal("unexpected", slab, pending)
		}
	}
	assertPending("marked", true)
	assertPending("healthy", false)

	// the positions a client consumed before the upgrade
	var personal, inSpace time.Time
	if err := store.pool.QueryRow(ctx, `SELECT updated_at FROM object_events WHERE object_key = sha256('affected')`).Scan(&personal); err != nil {
		t.Fatal(err)
	} else if err := store.pool.QueryRow(ctx, `SELECT updated_at FROM space_object_events WHERE object_key = sha256('affected')`).Scan(&inSpace); err != nil {
		t.Fatal(err)
	}

	store.drainSlabEvents(t)
	assertPending("marked", false)

	account := proto.Account(sha256.Sum256([]byte("account")))
	space := types.PublicKey(sha256.Sum256([]byte("space")))
	affected := types.Hash256(sha256.Sum256([]byte("affected")))
	if events := store.listEvents(t, account, slabs.Cursor{After: personal, Key: affected}); len(events) != 1 {
		t.Fatal("objects: unexpected", len(events))
	} else if events[0].Key != affected || !events[0].Unrecoverable {
		t.Fatal("objects: unexpected", events[0].Key, events[0].Unrecoverable)
	}

	if events, err := store.ListSpaceObjects(account, space, slabs.Cursor{After: inSpace, Key: affected}, 10); err != nil {
		t.Fatal(err)
	} else if len(events) != 1 {
		t.Fatal("space objects: unexpected", len(events))
	} else if events[0].Key != affected || !events[0].Unrecoverable {
		t.Fatal("space objects: unexpected", events[0].Key, events[0].Unrecoverable)
	}
}

// TestMigrationSeedsRepairStats asserts the repair-state counters are seeded
// from the rows an older database already has.
func TestMigrationSeedsRepairStats(t *testing.T) {
	ctx := context.Background()
	store := initV1Database(t, connectionInfoFromEnv(), `
		INSERT INTO slabs (digest, encryption_key, min_shards, consecutive_failed_repairs)
		SELECT sha256(i::text::bytea), sha256(i::text::bytea), 1, i
		FROM generate_series(0, 3) i`)
	defer store.Close()

	// two of the four have more than one consecutive failure
	var stuck, unrecoverable int64
	if err := store.pool.QueryRow(ctx, sqlStatSelect(statStuckSlabs, statUnrecoverableSlabs)).Scan(&stuck, &unrecoverable); err != nil {
		t.Fatal(err)
	} else if stuck != 2 {
		t.Fatalf("expected 2 stuck slabs, got %d", stuck)
	} else if unrecoverable != 0 {
		t.Fatalf("expected 0 unrecoverable slabs, got %d", unrecoverable)
	}
}

// TestMigrationBackfillsContractTax asserts the contract tax is seeded from the
// wallet events an older database already has.
func TestMigrationBackfillsContractTax(t *testing.T) {
	ctx := context.Background()
	event := newTestContractEvent()
	encoded, err := (*sqlWalletEvent)(&event).Value()
	if err != nil {
		t.Fatal(err)
	}
	index, err := sqlChainIndex(event.Index).Value()
	if err != nil {
		t.Fatal(err)
	}
	store := initV1Database(t, connectionInfoFromEnv(), fmt.Sprintf(`
		INSERT INTO wallet_events (chain_index, maturity_height, event_id, event_type, event_data)
		VALUES ('\x%x', 1, '\x%x', '%s', '\x%x')`, index, event.ID[:], event.Type, encoded))
	defer store.Close()

	var tax types.Currency
	if err := store.pool.QueryRow(ctx, sqlStatSelect(statContractTax)).Scan((*sqlCurrency)(&tax)); err != nil {
		t.Fatal(err)
	} else if tax != types.Siacoins(6) {
		t.Fatalf("expected tax %v, got %v", types.Siacoins(6), tax)
	}
}

// TestMigrationBackfillsObjectSizes asserts existing objects' sizes are
// backfilled from their slab slices.
func TestMigrationBackfillsObjectSizes(t *testing.T) {
	ctx := context.Background()
	const previousVersion = 26 // last schema without the object size
	store := initV1Database(t, connectionInfoFromEnv(), "", func(pool *pgxpool.Pool) {
		old := &Store{pool: pool, log: zaptest.NewLogger(t)}
		if err := old.upgradeDatabase(1, previousVersion); err != nil {
			t.Fatal(err)
		} else if _, err := pool.Exec(ctx, `
			INSERT INTO quotas (name, description, max_pinned_data, total_uses, fund_target_bytes) VALUES ('test', 'test', 0, 0, 0);
			INSERT INTO app_connect_keys (user_secret, app_key, use_description, quota_name) VALUES (sha256('secret'), 'key', 'test', 'test');
			INSERT INTO accounts (public_key, connect_key_id, max_pinned_data) VALUES (sha256('account'), 1, 0);
			INSERT INTO slabs (digest, encryption_key, min_shards)
			VALUES (sha256('a'), sha256('a'), 1), (sha256('b'), sha256('b'), 1);
			INSERT INTO objects (object_key, account_id, encrypted_data_key, data_signature, meta_signature)
			SELECT sha256(k::bytea), 1, substring(sha512(k::bytea) || sha256(k::bytea) FROM 1 FOR 72), sha512(k::bytea), sha512(('meta' || k)::bytea)
			FROM (VALUES ('one'), ('two'), ('three')) v(k);
			INSERT INTO object_slabs (object_id, slab_digest, slab_index, slab_offset, slab_length)
			VALUES
				(1, sha256('a'), 0, 0, 10),
				(1, sha256('b'), 1, 0, 20),
				(1, sha256('a'), 2, 10, 30),
				(2, sha256('b'), 0, 20, 5)`); err != nil {
			t.Fatal(err)
		}
	})
	defer store.Close()

	tests := []struct {
		name string
		size uint64
	}{
		{name: "one", size: 60},
		{name: "two", size: 5},
		{name: "three", size: 0},
	}
	for _, test := range tests {
		var size uint64
		if err := store.pool.QueryRow(ctx, `SELECT size FROM objects WHERE object_key = sha256($1::bytea)`, []byte(test.name)).Scan(&size); err != nil {
			t.Fatal(err)
		} else if size != test.size {
			t.Fatalf("expected %s object to have size %d, got %d", test.name, test.size, size)
		}
	}
}

func TestMigrationBackfillsSpaceTotals(t *testing.T) {
	ctx := context.Background()
	const previousVersion = 30 // last schema without space totals
	store := initV1Database(t, connectionInfoFromEnv(), "", func(pool *pgxpool.Pool) {
		old := &Store{pool: pool, log: zaptest.NewLogger(t)}
		if err := old.upgradeDatabase(1, previousVersion); err != nil {
			t.Fatal(err)
		} else if _, err := pool.Exec(ctx, `
			INSERT INTO quotas (name, description, max_pinned_data, total_uses, fund_target_bytes) VALUES ('test', 'test', 0, 0, 0);
			INSERT INTO app_connect_keys (user_secret, app_key, use_description, quota_name) VALUES (sha256('secret'), 'key', 'test', 'test');
			INSERT INTO accounts (public_key, connect_key_id, max_pinned_data) VALUES (sha256('account'), 1, 0);
			INSERT INTO slabs (digest, encryption_key, min_shards)
			VALUES (sha256('a'), sha256('a'), 2), (sha256('b'), sha256('b'), 1);
			INSERT INTO sectors (sector_root, next_integrity_check)
			SELECT sha256(n::text::bytea), NOW() FROM generate_series(1, 5) n;
			INSERT INTO slab_sectors (slab_id, sector_id, slab_index)
			VALUES (1, 1, 0), (1, 2, 1), (1, 3, 2), (2, 4, 0), (2, 5, 1);
			INSERT INTO spaces (space_key, owner_account_id, signature)
			VALUES (sha256('space'), 1, sha512('space')), (sha256('empty'), 1, sha512('empty'));
			INSERT INTO space_objects (space_id, object_key, encrypted_data_key, data_signature, meta_signature, account_key, size)
			SELECT 1, sha256(k::bytea), substring(sha512(k::bytea) || sha256(k::bytea) FROM 1 FOR 72), sha512(k::bytea), sha512(('meta' || k)::bytea), sha256('account'), size
			FROM (VALUES ('one', 60), ('two', 5), ('three', 0)) v(k, size);
			INSERT INTO space_object_slabs (object_id, slab_digest, slab_index, slab_offset, slab_length)
			VALUES
				(1, sha256('a'), 0, 0, 10),
				(1, sha256('b'), 1, 0, 20),
				(1, sha256('a'), 2, 10, 30),
				(2, sha256('a'), 0, 40, 5)`); err != nil {
			t.Fatal(err)
		}
	})
	defer store.Close()

	for _, test := range []struct {
		name       string
		data, size uint64
	}{
		{"one", 3 * proto.SectorSize, 5 * proto.SectorSize},
		{"two", 2 * proto.SectorSize, 3 * proto.SectorSize},
		{"three", 0, 0},
	} {
		var data, size uint64
		if err := store.pool.QueryRow(ctx, `SELECT pinned_data, pinned_size FROM space_objects WHERE object_key = sha256($1::bytea)`, []byte(test.name)).Scan(&data, &size); err != nil {
			t.Fatal(err)
		} else if data != test.data || size != test.size {
			t.Fatalf("object %s footprint: got %d %d, want %d %d", test.name, data, size, test.data, test.size)
		}
	}
	assertTotals := func(name string, count, size, data, disk uint64) {
		t.Helper()
		var gotCount, gotSize, gotData, gotDisk uint64
		if err := store.pool.QueryRow(ctx, `SELECT object_count, size, pinned_data, pinned_size FROM spaces WHERE space_key = sha256($1::bytea)`, []byte(name)).Scan(&gotCount, &gotSize, &gotData, &gotDisk); err != nil {
			t.Fatal(err)
		} else if gotCount != count || gotSize != size || gotData != data || gotDisk != disk {
			t.Fatalf("space %s totals: got %d %d %d %d, want %d %d %d %d", name, gotCount, gotSize, gotData, gotDisk, count, size, data, disk)
		}
	}
	assertTotals("space", 3, 65, 5*proto.SectorSize, 8*proto.SectorSize)
	assertTotals("empty", 0, 0, 0, 0)
	if _, err := store.pool.Exec(ctx, `DELETE FROM space_objects WHERE object_key = sha256('one')`); err != nil {
		t.Fatal(err)
	}
	assertTotals("space", 2, 5, 2*proto.SectorSize, 3*proto.SectorSize)
}

func TestMigrationPreservesAccountSignedSpaceObjects(t *testing.T) {
	store := initPostgres(t, zaptest.NewLogger(t))
	ownerKey := types.GeneratePrivateKey()
	owner := proto.Account(ownerKey.PublicKey())
	store.addTestAccount(t, ownerKey.PublicKey())
	keys := []types.PublicKey{store.addTestSpace(t, owner).PublicKey(), store.addTestSpace(t, owner).PublicKey()}
	host := store.addTestHost(t)
	store.addTestContract(t, host)
	personal := store.pinTestObject(t, owner, host)
	spaceOnly := store.pinTestObject(t, owner, host)
	for _, key := range keys {
		for _, obj := range []slabs.SealedObject{personal, spaceOnly} {
			obj.Sign(ownerKey)
			if err := store.PinSpaceObject(owner, key, obj.PinRequest()); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := store.DeleteObject(owner, spaceOnly.ID()); err != nil {
		t.Fatal(err)
	}
	store.publishEvents(t)
	if _, err := store.pool.Exec(t.Context(), `
ALTER TABLE space_objects ADD COLUMN account_key BYTEA CHECK(LENGTH(account_key) = 32);
UPDATE space_objects o SET account_key = a.public_key
FROM spaces s JOIN accounts a ON a.id = s.owner_account_id WHERE s.id = o.space_id;
ALTER TABLE space_objects ALTER COLUMN account_key SET NOT NULL;`); err != nil {
		t.Fatal(err)
	} else if err := store.upgradeDatabase(31, 32); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"space_objects", "space_object_slabs", "space_slabs"} {
		var count int
		if err := store.pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM `+table).Scan(&count); err != nil {
			t.Fatal(err)
		} else if count != 4 {
			t.Fatalf("expected %s to retain four rows, got %d", table, count)
		}
	}
	if _, err := store.Object(owner, personal.ID()); err != nil {
		t.Fatalf("personal object lost: %v", err)
	}
	store.assertPinnedSlabs(t, owner, personal.Slabs[0].Digest(), spaceOnly.Slabs[0].Digest())
	store.publishEvents(t)
	for _, key := range keys {
		space, err := store.Space(owner, key)
		if err != nil {
			t.Fatal(err)
		} else if space.ObjectCount != 2 || space.ObjectSize != 200 || space.PinnedData != 2*proto.SectorSize || space.PinnedSize != 2*proto.SectorSize {
			t.Fatalf("space totals changed: %+v", space)
		}
		events, err := store.ListSpaceObjects(owner, key, slabs.Cursor{}, 10)
		if err != nil {
			t.Fatal(err)
		} else if len(events) != 2 {
			t.Fatalf("expected two object events, got %d", len(events))
		}
		for _, event := range events {
			if event.Deleted || event.Object == nil {
				t.Fatalf("expected live object event, got %+v", event)
			} else if err := event.Object.VerifySignatures(ownerKey.PublicKey()); err != nil {
				t.Fatalf("account signatures changed: %v", err)
			} else if err := event.Object.VerifySignatures(key); err == nil {
				t.Fatal("old object unexpectedly verifies with the space key")
			}
		}
	}
}

// TestMigrationAddsLostRevisionUsage asserts the usage of existing hosts is
// preserved and none of it is attributed to lost revisions.
func TestMigrationAddsLostRevisionUsage(t *testing.T) {
	ctx := context.Background()
	const previousVersion = 36 // last schema without the lost revisions usage
	hk := types.PublicKey{1}
	store := initV1Database(t, connectionInfoFromEnv(), "", func(pool *pgxpool.Pool) {
		old := &Store{pool: pool, log: zaptest.NewLogger(t)}
		if err := old.upgradeDatabase(1, previousVersion); err != nil {
			t.Fatal(err)
		} else if _, err := pool.Exec(ctx, `
			INSERT INTO hosts (public_key, last_announcement, usage_account_funding, usage_total_spent)
			VALUES ($1, NOW(), 3, 10)`, sqlPublicKey(hk)); err != nil {
			t.Fatal(err)
		}
	})
	defer store.Close()

	host, err := store.Host(hk)
	if err != nil {
		t.Fatal(err)
	} else if !host.AccountFunding.Equals(types.NewCurrency64(3)) {
		t.Fatalf("expected account funding 3, got %v", host.AccountFunding)
	} else if !host.TotalSpent.Equals(types.NewCurrency64(10)) {
		t.Fatalf("expected total spent 10, got %v", host.TotalSpent)
	} else if !host.LostRevisionSpending.IsZero() {
		t.Fatalf("expected no lost revision spending, got %v", host.LostRevisionSpending)
	}
}

func TestMigrationConsistency(t *testing.T) {
	// prepare 2 databases
	ci := connectionInfoFromEnv()
	ci2 := ci
	ci2.Database = "indexd2"

	// cleanup
	ctx := context.Background()
	t.Cleanup(func() {
		pool, err := pgxpool.New(ctx, ci.String())
		if err != nil {
			t.Fatal(err)
		} else if _, err := pool.Exec(ctx, `DROP SCHEMA public CASCADE;CREATE SCHEMA public;`); err != nil {
			t.Fatal(err)
		}
		pool.Close()

		pool, err = pgxpool.New(ctx, ci2.String())
		if err != nil {
			t.Fatal(err)
		} else if _, err := pool.Exec(ctx, `DROP SCHEMA public CASCADE;CREATE SCHEMA public;`); err != nil {
			t.Fatal(err)
		}
		pool.Close()
	})

	// init db
	ensureDatabase(ctx, ci)
	pool, err := pgxpool.New(ctx, ci.String())
	if err != nil {
		t.Fatal(err)
	} else if _, err := pool.Exec(ctx, initialSchema); err != nil {
		t.Fatal(err)
	} else if _, err := pool.Exec(ctx, "INSERT INTO global_settings(id, db_version) VALUES (0, 1);"); err != nil {
		t.Fatal(err)
	}
	pool.Close()

	expectedVersion := int64(len(migrations) + 1)
	log := zaptest.NewLogger(t)
	store, err := NewStore(ctx, ci, contracts.DefaultMaintenanceSettings, hosts.DefaultUsabilitySettings, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	v := getDBVersion(ctx, store.pool)
	if v != expectedVersion {
		t.Fatalf("expected version %d, got %d", expectedVersion, v)
	} else if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// ensure the database does not change version when opened again
	store, err = NewStore(ctx, ci, contracts.DefaultMaintenanceSettings, hosts.DefaultUsabilitySettings, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	v = getDBVersion(ctx, store.pool)
	if v != expectedVersion {
		t.Fatalf("expected version %d, got %d", expectedVersion, v)
	}

	// prepare the baseline database
	baseline, err := NewStore(ctx, ci2, contracts.DefaultMaintenanceSettings, hosts.DefaultUsabilitySettings, log)
	if err != nil {
		t.Fatal(err)
	}
	defer baseline.Close()

	getTableIndices := func(db *pgxpool.Pool) (map[string]bool, error) {
		// https://www.postgresql.org/docs/current/view-pg-indexes.html
		const query = `SELECT schemaname, tablename, indexname, tablespace, indexdef FROM pg_indexes`
		rows, err := db.Query(ctx, query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		indices := make(map[string]bool)
		for rows.Next() {
			var schema, table, index, def string
			var tablespaceStr sql.NullString // tablespace is null if default for database
			if err := rows.Scan(&schema, &table, &index, &tablespaceStr, &def); err != nil {
				return nil, err
			}
			indices[fmt.Sprintf("%s.%s.%s.%s.%s", schema, table, index, tablespaceStr.String, def)] = true
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return indices, nil
	}

	// ensure the migrated database has the same indices as the baseline
	baselineIndices, err := getTableIndices(baseline.pool)
	if err != nil {
		t.Fatal(err)
	}

	migratedIndices, err := getTableIndices(store.pool)
	if err != nil {
		t.Fatal(err)
	}

	for k := range baselineIndices {
		if !migratedIndices[k] {
			t.Errorf("missing index %s", k)
		}
	}

	for k := range migratedIndices {
		if !baselineIndices[k] {
			t.Errorf("unexpected index %s", k)
		}
	}

	getTables := func(db *pgxpool.Pool) (map[string]bool, error) {
		// https://www.postgresql.org/docs/current/infoschema-tables.html
		const query = `SELECT table_name FROM information_schema.tables`
		rows, err := db.Query(ctx, query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		tables := make(map[string]bool)
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return nil, err
			}
			tables[name] = true
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return tables, nil
	}

	// ensure the migrated database has the same tables as the baseline
	baselineTables, err := getTables(baseline.pool)
	if err != nil {
		t.Fatal(err)
	}

	migratedTables, err := getTables(store.pool)
	if err != nil {
		t.Fatal(err)
	}

	for k := range baselineTables {
		if !migratedTables[k] {
			t.Errorf("missing table %s", k)
		}
	}
	for k := range migratedTables {
		if !baselineTables[k] {
			t.Errorf("unexpected table %s", k)
		}
	}

	getTableColumns := func(db *pgxpool.Pool, table string) (map[string]bool, error) {
		// https://www.postgresql.org/docs/current/infoschema-columns.html
		const query = `SELECT column_name, data_type, column_default, is_nullable FROM information_schema.columns WHERE table_name = $1`
		rows, err := db.Query(ctx, query, table)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		columns := make(map[string]bool)
		for rows.Next() {
			var name, colType, nullable string
			var colDefaultStr sql.NullString
			if err := rows.Scan(&name, &colType, &colDefaultStr, &nullable); err != nil {
				return nil, err
			}
			key := fmt.Sprintf("%s.%s.%s.%s", name, colType, colDefaultStr.String, nullable)
			columns[key] = true
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return columns, nil
	}

	for k := range baselineTables {
		baselineColumns, err := getTableColumns(baseline.pool, k)
		if err != nil {
			t.Fatal(err)
		}
		migratedColumns, err := getTableColumns(store.pool, k)
		if err != nil {
			t.Fatal(err)
		}

		for c := range baselineColumns {
			if !migratedColumns[c] {
				t.Errorf("missing column %s.%s", k, c)
			}
		}

		for c := range migratedColumns {
			if !baselineColumns[c] {
				t.Errorf("unexpected column %s.%s", k, c)
			}
		}
	}
	getKeyConstraints := func(db *pgxpool.Pool) (map[string]bool, error) {
		// https://www.postgresql.org/docs/current/infoschema-key-column-usage.html
		const query = `SELECT constraint_schema, constraint_name, table_name, column_name FROM information_schema.key_column_usage`
		rows, err := db.Query(ctx, query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		constraints := make(map[string]bool)
		for rows.Next() {
			var schema, name, table, column string
			if err := rows.Scan(&schema, &name, &table, &column); err != nil {
				return nil, err
			}
			key := fmt.Sprintf("%s.%s.%s.%s", schema, name, table, column)
			constraints[key] = true
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}
		return constraints, nil
	}

	// ensure the migrated database has the same key constraints as the baseline
	baselineKeyConstraints, err := getKeyConstraints(baseline.pool)
	if err != nil {
		t.Fatal(err)
	}

	migratedKeyConstraints, err := getKeyConstraints(store.pool)
	if err != nil {
		t.Fatal(err)
	}

	for kc := range baselineKeyConstraints {
		if !migratedKeyConstraints[kc] {
			t.Errorf("missing key constraint %s", kc)
		}
	}

	for kc := range migratedKeyConstraints {
		if !baselineKeyConstraints[kc] {
			t.Errorf("unexpected key constraint %s", kc)
		}
	}

	getCheckConstraints := func(db *pgxpool.Pool) (map[string]bool, error) {
		// https://www.postgresql.org/docs/current/infoschema-check-constraints.html
		const query = `SELECT constraint_schema, constraint_name, check_clause FROM information_schema.check_constraints`
		rows, err := db.Query(ctx, query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		constraints := make(map[string]bool)
		for rows.Next() {
			var schema, name, clause string
			if err := rows.Scan(&schema, &name, &clause); err != nil {
				return nil, err
			}
			// ignoring the name since it doesn't match between databases
			key := fmt.Sprintf("%s.%s", schema, clause)
			constraints[key] = true
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return constraints, nil
	}

	// ensure the migrated database has the same check constraints as the baseline
	baselineCheckConstraints, err := getCheckConstraints(baseline.pool)
	if err != nil {
		t.Fatal(err)
	}

	migratedCheckConstraints, err := getCheckConstraints(store.pool)
	if err != nil {
		t.Fatal(err)
	}

	for cc := range baselineCheckConstraints {
		if !migratedCheckConstraints[cc] {
			t.Errorf("missing check constraint %s", cc)
		}
	}

	for cc := range migratedCheckConstraints {
		if !baselineCheckConstraints[cc] {
			t.Errorf("unexpected check constraint %s", cc)
		}
	}

	getDefinitions := func(db *pgxpool.Pool, query string) (map[string]bool, error) {
		rows, err := db.Query(ctx, query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		definitions := make(map[string]bool)
		for rows.Next() {
			var name, def string
			if err := rows.Scan(&name, &def); err != nil {
				return nil, err
			}
			definitions[fmt.Sprintf("%s.%s", name, def)] = true
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return definitions, nil
	}

	// ensure the migrated database has the same definitions as the baseline for
	// the schema objects information_schema does not fully describe
	for _, test := range []struct {
		kind  string
		query string
	}{
		{
			// https://www.postgresql.org/docs/current/catalog-pg-constraint.html
			// the definition covers the ON DELETE/UPDATE actions, which
			// information_schema.key_column_usage omits. the constraint name is
			// left out since it doesn't match between databases
			kind: "foreign key",
			query: `SELECT c.relname, pg_get_constraintdef(con.oid)
FROM pg_constraint con
INNER JOIN pg_class c ON (c.oid = con.conrelid)
INNER JOIN pg_namespace n ON (n.oid = c.relnamespace)
WHERE n.nspname = 'public' AND con.contype = 'f'`,
		},
		{
			// https://www.postgresql.org/docs/current/catalog-pg-proc.html
			// prokind filters out aggregates, which pg_get_functiondef rejects
			kind: "function",
			query: `SELECT p.proname, pg_get_functiondef(p.oid)
FROM pg_proc p
INNER JOIN pg_namespace n ON (n.oid = p.pronamespace)
WHERE n.nspname = 'public' AND p.prokind = 'f'`,
		},
		{
			// https://www.postgresql.org/docs/current/catalog-pg-trigger.html
			// tgisinternal excludes the triggers postgres creates to enforce
			// foreign keys
			kind: "trigger",
			query: `SELECT c.relname, pg_get_triggerdef(t.oid)
FROM pg_trigger t
INNER JOIN pg_class c ON (c.oid = t.tgrelid)
INNER JOIN pg_namespace n ON (n.oid = c.relnamespace)
WHERE n.nspname = 'public' AND NOT t.tgisinternal`,
		},
	} {
		baselineDefinitions, err := getDefinitions(baseline.pool, test.query)
		if err != nil {
			t.Fatal(err)
		}

		migratedDefinitions, err := getDefinitions(store.pool, test.query)
		if err != nil {
			t.Fatal(err)
		}

		for d := range baselineDefinitions {
			if !migratedDefinitions[d] {
				t.Errorf("missing %s %s", test.kind, d)
			}
		}

		for d := range migratedDefinitions {
			if !baselineDefinitions[d] {
				t.Errorf("unexpected %s %s", test.kind, d)
			}
		}
	}
}
