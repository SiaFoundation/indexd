package postgres

import (
	"context"
	"fmt"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.uber.org/zap"
)

var migrations = []func(context.Context, *txn, *zap.Logger) error{
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
			CREATE TABLE stats_deltas (
				id BIGSERIAL PRIMARY KEY,
				stat_name TEXT NOT NULL REFERENCES stats(stat_name),
				stat_delta BIGINT NOT NULL
			);
		`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `CREATE INDEX stats_deltas_stat_name_idx ON stats_deltas(stat_name);`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `ALTER TABLE hosts ADD COLUMN has_bad_quic_port BOOLEAN NOT NULL DEFAULT FALSE`); err != nil {
			return err
		}
		const query = `
UPDATE hosts SET has_bad_quic_port = TRUE
WHERE EXISTS (
	SELECT 1 FROM host_addresses
	WHERE host_id = hosts.id
	  AND protocol = $1
	  AND (substring(net_address from ':(\d+)$'))::integer IN (
		1, 7, 9, 11, 13, 15, 17, 19, 20, 21, 22, 23,
		25, 37, 42, 43, 53, 69, 77, 79, 87, 95, 101,
		102, 103, 104, 109, 110, 111, 113, 115, 117, 119,
		123, 135, 137, 139, 143, 161, 179, 389, 427, 465,
		512, 513, 514, 515, 526, 530, 531, 532, 540, 548,
		554, 556, 563, 587, 601, 636, 989, 990, 993, 995,
		1719, 1720, 1723, 2049, 3659, 4045, 4190, 5060, 5061,
		6000, 6566, 6665, 6666, 6667, 6668, 6669, 6679, 6697,
		10080
	)
)`
		_, err := tx.Exec(ctx, query, networkProtocolQUIC)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		// AccountFundInterval dropped from 1h to 15m, so accounts refill 4x as
		// often. Divide existing quota targets by 4 to preserve the bytes/hour
		// rate they were sized for.
		_, err := tx.Exec(ctx, `UPDATE quotas SET fund_target_bytes = fund_target_bytes / 4;`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `ALTER TABLE hosts ADD COLUMN has_quic BOOLEAN NOT NULL DEFAULT FALSE`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `ALTER TABLE hosts ADD COLUMN has_siamux BOOLEAN NOT NULL DEFAULT FALSE`); err != nil {
			return err
		}
		const setQUIC = `
UPDATE hosts SET has_quic = EXISTS (
	SELECT 1 FROM host_addresses
	WHERE host_id = hosts.id
	  AND protocol = $1
	  AND (substring(net_address from ':(\d+)$'))::integer NOT IN (
		1, 7, 9, 11, 13, 15, 17, 19, 20, 21, 22, 23,
		25, 37, 42, 43, 53, 69, 77, 79, 87, 95, 101,
		102, 103, 104, 109, 110, 111, 113, 115, 117, 119,
		123, 135, 137, 139, 143, 161, 179, 389, 427, 465,
		512, 513, 514, 515, 526, 530, 531, 532, 540, 548,
		554, 556, 563, 587, 601, 636, 989, 990, 993, 995,
		1719, 1720, 1723, 2049, 3659, 4045, 4190, 5060, 5061,
		6000, 6566, 6665, 6666, 6667, 6668, 6669, 6679, 6697,
		10080
	  )
)`
		if _, err := tx.Exec(ctx, setQUIC, networkProtocolQUIC); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE hosts SET has_siamux = EXISTS (SELECT 1 FROM host_addresses WHERE host_id = hosts.id AND protocol = $1)`, networkProtocolTCPSiaMux); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `ALTER TABLE hosts DROP COLUMN has_bad_quic_port`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `DROP INDEX IF EXISTS sectors_next_integrity_check_idx`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `DROP INDEX IF EXISTS slabs_digest_idx`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `
CREATE TABLE pools (
    id SERIAL PRIMARY KEY,
    connect_key_id INTEGER UNIQUE NOT NULL REFERENCES app_connect_keys(id) ON DELETE CASCADE,
    pool_key BYTEA UNIQUE NOT NULL CHECK (LENGTH(pool_key) = 64)
);

CREATE TABLE pool_hosts (
    pool_id INTEGER NOT NULL REFERENCES pools(id) ON DELETE CASCADE,
    host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    next_fund TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    consecutive_failed_funds INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT pool_hosts_pk PRIMARY KEY (pool_id, host_id)
);
CREATE INDEX pool_hosts_host_id_next_fund_idx ON pool_hosts (host_id, next_fund);

CREATE TABLE pool_attachments (
    pool_id INTEGER NOT NULL,
    host_id INTEGER NOT NULL,
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    CONSTRAINT pool_attachments_pk PRIMARY KEY (pool_id, host_id, account_id),
    CONSTRAINT pool_attachments_pool_host_fk FOREIGN KEY (pool_id, host_id) REFERENCES pool_hosts(pool_id, host_id) ON DELETE CASCADE
);
CREATE INDEX pool_attachments_account_id_host_id_idx ON pool_attachments (account_id, host_id);
`); err != nil {
			return err
		}

		// backfill a pool for every existing connect key
		rows, err := tx.Query(ctx, `SELECT id FROM app_connect_keys`)
		if err != nil {
			return err
		}
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}

		for _, id := range ids {
			poolKey := types.GeneratePrivateKey()
			if _, err := tx.Exec(ctx, `INSERT INTO pools (connect_key_id, pool_key) VALUES ($1, $2)`, id, []byte(poolKey)); err != nil {
				return fmt.Errorf("failed to create pool for connect key %d: %w", id, err)
			}
		}
		return nil
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `CREATE INDEX object_events_object_key_idx ON object_events(object_key);`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `ALTER TABLE pool_hosts ADD COLUMN sharing_attached BOOLEAN NOT NULL DEFAULT FALSE`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `CREATE INDEX pool_hosts_sharing_unattached_idx ON pool_hosts (host_id) WHERE sharing_attached = FALSE`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `CREATE INDEX IF NOT EXISTS sectors_lost_idx ON sectors(id) WHERE host_id IS NULL`); err != nil {
			return err
		} else if _, err := tx.Exec(ctx, `CREATE INDEX IF NOT EXISTS sectors_contract_sectors_map_id_id_idx ON sectors(contract_sectors_map_id, id)`); err != nil {
			return err
		} else if _, err := tx.Exec(ctx, `DROP INDEX IF EXISTS slabs_id_next_repair_attempt_idx`); err != nil {
			return err
		}
		return nil
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
CREATE TABLE slab_deletion_queue (
    id BIGSERIAL PRIMARY KEY,
    slab_id BIGINT NOT NULL
);`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `ALTER TABLE slabs ADD COLUMN version SMALLINT NOT NULL DEFAULT 0 CHECK (version >= 0)`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
DROP INDEX IF EXISTS contracts_active_host_size_idx;
CREATE INDEX contracts_active_host_size_idx ON contracts(proof_height, host_id) INCLUDE (good, capacity, size, initial_allowance, remaining_allowance) WHERE state IN (0,1) AND renewed_to IS NULL;
`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
CREATE TABLE preauthorized_keys (
    public_key BYTEA PRIMARY KEY CHECK (LENGTH(public_key) = 32),
    connect_key_id INTEGER NOT NULL REFERENCES app_connect_keys(id) ON DELETE CASCADE,
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
    total_uses INTEGER NOT NULL CHECK (total_uses > 0),
    remaining_uses INTEGER NOT NULL CHECK (remaining_uses >= 0 AND remaining_uses <= total_uses),
    allowed_app_id BYTEA CHECK (allowed_app_id IS NULL OR LENGTH(allowed_app_id) = 32),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    last_used TIMESTAMP WITH TIME ZONE
);
CREATE INDEX preauthorized_keys_connect_key_id_idx ON preauthorized_keys(connect_key_id);
CREATE INDEX preauthorized_keys_expires_at_idx ON preauthorized_keys(expires_at);
`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
ALTER TABLE object_slabs DROP CONSTRAINT object_slabs_slab_digest_fkey;
ALTER TABLE object_slabs ADD CONSTRAINT object_slabs_slab_digest_fkey FOREIGN KEY (slab_digest) REFERENCES slabs(digest) ON DELETE RESTRICT;
`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
CREATE TABLE sharing_keys (
    id BIGSERIAL PRIMARY KEY,
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    public_key BYTEA UNIQUE NOT NULL CHECK(LENGTH(public_key) = 32),
    nonce BYTEA UNIQUE NOT NULL CHECK(LENGTH(nonce) = 32), -- share_key = HKDF(app_key, nonce, "share key")
    use_description TEXT NOT NULL,
    expires_at TIMESTAMP WITH TIME ZONE, -- optional automatic expiration
    object_count BIGINT NOT NULL CHECK(object_count >= 0), -- number of attached objects, maintained by trigger
    size BIGINT NOT NULL CHECK(size >= 0), -- total logical size of attached objects (sum of object.Size())
    pinned_data BIGINT NOT NULL CHECK(pinned_data >= 0), -- total data size of attached objects before redundancy
    pinned_size BIGINT NOT NULL CHECK(pinned_size >= 0), -- total size of attached objects including redundancy
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW() -- allow sorting by update time
);
CREATE INDEX sharing_keys_account_id_idx ON sharing_keys(account_id);
CREATE INDEX sharing_keys_expires_at_idx ON sharing_keys(expires_at);

CREATE TABLE shared_objects (
    object_id BIGINT NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    sharing_key_id BIGINT NOT NULL REFERENCES sharing_keys(id) ON DELETE CASCADE,
    encrypted_data_key BYTEA UNIQUE NOT NULL CHECK(LENGTH(encrypted_data_key) = 72), -- user provided, data encryption key (xchacha20 nonce + key + tag)
    encrypted_meta_key BYTEA UNIQUE CHECK(LENGTH(encrypted_meta_key) = 72), -- user provided, metadata encryption key (xchacha20 nonce + key + tag)
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(), -- allow sorting by update time
    encrypted_metadata BYTEA, -- user provided, encrypted metadata
    data_signature BYTEA UNIQUE NOT NULL CHECK(LENGTH(data_signature) = 64), -- signature of blake2b(object_key || encrypted_data_key)
    meta_signature BYTEA UNIQUE NOT NULL CHECK(LENGTH(meta_signature) = 64), -- signature of blake2b(object ID || metadata key || encrypted_metadata)
    size BIGINT NOT NULL, -- logical size of the object (object.Size()), captured at attach time
    pinned_data BIGINT NOT NULL, -- data size of the object before redundancy, captured at attach time
    pinned_size BIGINT NOT NULL, -- size of the object including redundancy, captured at attach time
    PRIMARY KEY (object_id, sharing_key_id)
);
CREATE INDEX shared_objects_sharing_key_id_idx ON shared_objects(sharing_key_id);

CREATE FUNCTION shared_objects_maintain_totals() RETURNS TRIGGER AS $$
BEGIN
    IF (TG_OP = 'INSERT') THEN
        UPDATE sharing_keys SET
            object_count = sharing_keys.object_count + agg.object_count,
            size = sharing_keys.size + agg.size,
            pinned_data = sharing_keys.pinned_data + agg.pinned_data,
            pinned_size = sharing_keys.pinned_size + agg.pinned_size,
            updated_at = NOW()
        FROM (
            SELECT sharing_key_id,
                COUNT(*) AS object_count,
                SUM(size) AS size,
                SUM(pinned_data) AS pinned_data,
                SUM(pinned_size) AS pinned_size
            FROM new_rows
            GROUP BY sharing_key_id
        ) agg
        WHERE sharing_keys.id = agg.sharing_key_id;
    ELSIF (TG_OP = 'UPDATE') THEN
        UPDATE sharing_keys SET
            object_count = sharing_keys.object_count + agg.object_count,
            size = sharing_keys.size + agg.size,
            pinned_data = sharing_keys.pinned_data + agg.pinned_data,
            pinned_size = sharing_keys.pinned_size + agg.pinned_size,
            updated_at = NOW()
        FROM (
            SELECT sharing_key_id,
                SUM(object_count) AS object_count,
                SUM(size) AS size,
                SUM(pinned_data) AS pinned_data,
                SUM(pinned_size) AS pinned_size
            FROM (
                SELECT sharing_key_id, 1 AS object_count, size, pinned_data, pinned_size FROM new_rows
                UNION ALL
                SELECT sharing_key_id, -1, -size, -pinned_data, -pinned_size FROM old_rows
            ) deltas
            GROUP BY sharing_key_id
        ) agg
        WHERE sharing_keys.id = agg.sharing_key_id;
    ELSIF (TG_OP = 'DELETE') THEN
        UPDATE sharing_keys SET
            object_count = sharing_keys.object_count - agg.object_count,
            size = sharing_keys.size - agg.size,
            pinned_data = sharing_keys.pinned_data - agg.pinned_data,
            pinned_size = sharing_keys.pinned_size - agg.pinned_size,
            updated_at = NOW()
        FROM (
            SELECT sharing_key_id,
                COUNT(*) AS object_count,
                SUM(size) AS size,
                SUM(pinned_data) AS pinned_data,
                SUM(pinned_size) AS pinned_size
            FROM old_rows
            GROUP BY sharing_key_id
        ) agg
        WHERE sharing_keys.id = agg.sharing_key_id;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER shared_objects_maintain_totals_insert
AFTER INSERT ON shared_objects
REFERENCING NEW TABLE AS new_rows
FOR EACH STATEMENT EXECUTE FUNCTION shared_objects_maintain_totals();

CREATE TRIGGER shared_objects_maintain_totals_update
AFTER UPDATE ON shared_objects
REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
FOR EACH STATEMENT EXECUTE FUNCTION shared_objects_maintain_totals();

CREATE TRIGGER shared_objects_maintain_totals_delete
AFTER DELETE ON shared_objects
REFERENCING OLD TABLE AS old_rows
FOR EACH STATEMENT EXECUTE FUNCTION shared_objects_maintain_totals();
`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		// Inserts took the column default and kept microseconds, so a client
		// cursor, which carries milliseconds, could never advance past such a
		// row. The UPDATE paths already truncate.
		_, err := tx.Exec(ctx, `
			ALTER TABLE object_events
				ALTER COLUMN updated_at SET DEFAULT date_trunc('second', NOW());
		`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
CREATE INDEX IF NOT EXISTS object_events_account_id_updated_at_object_key_idx ON object_events(account_id, updated_at ASC, object_key ASC);
DROP INDEX IF EXISTS object_events_updated_at_object_key_idx;`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
			CREATE TABLE blocked_objects (
				object_key BYTEA PRIMARY KEY CHECK(LENGTH(object_key) = 32),
				reason TEXT NOT NULL,
				created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
			);

			CREATE INDEX blocked_objects_created_at_idx ON blocked_objects(created_at DESC, object_key ASC);
		`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
CREATE INDEX IF NOT EXISTS shared_objects_sharing_key_id_created_at_idx ON shared_objects(sharing_key_id, created_at DESC);`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
ALTER TABLE slabs
	ADD COLUMN unrecoverable BOOLEAN NOT NULL DEFAULT FALSE,
	ADD COLUMN unrecoverable_reason TEXT,
	ADD CONSTRAINT slabs_unrecoverable_reason_check CHECK (unrecoverable = (unrecoverable_reason IS NOT NULL));

-- maintain the slab repair-state counters; stuck means more than one
-- consecutive failed repair
CREATE FUNCTION slab_is_stuck(failures SMALLINT, unrecoverable BOOLEAN) RETURNS BOOLEAN
    LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$ SELECT failures > 1 AND NOT unrecoverable $$;

CREATE FUNCTION slabs_maintain_repair_stats() RETURNS TRIGGER AS $$
DECLARE
    old_unrecoverable INT := 0;
    old_stuck INT := 0;
    new_unrecoverable INT := 0;
    new_stuck INT := 0;
BEGIN
    IF (TG_OP <> 'INSERT') THEN
        old_unrecoverable := OLD.unrecoverable::int;
        old_stuck := slab_is_stuck(OLD.consecutive_failed_repairs, OLD.unrecoverable)::int;
    END IF;
    IF (TG_OP <> 'DELETE') THEN
        new_unrecoverable := NEW.unrecoverable::int;
        new_stuck := slab_is_stuck(NEW.consecutive_failed_repairs, NEW.unrecoverable)::int;
    END IF;

    INSERT INTO stats_deltas (stat_name, stat_delta)
    SELECT * FROM (
        SELECT 'num_unrecoverable_slabs', new_unrecoverable - old_unrecoverable
        UNION ALL
        SELECT 'num_stuck_slabs', new_stuck - old_stuck
    ) v(stat_name, stat_delta) WHERE stat_delta <> 0;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

-- the WHEN clauses keep the repair loop's next_repair_attempt bumps and the
-- pin upsert from reaching the function at all
CREATE TRIGGER slabs_maintain_repair_stats_insert
AFTER INSERT ON slabs FOR EACH ROW
WHEN (NEW.unrecoverable OR slab_is_stuck(NEW.consecutive_failed_repairs, NEW.unrecoverable))
EXECUTE FUNCTION slabs_maintain_repair_stats();

CREATE TRIGGER slabs_maintain_repair_stats_update
AFTER UPDATE OF unrecoverable, consecutive_failed_repairs ON slabs FOR EACH ROW
WHEN (OLD.unrecoverable IS DISTINCT FROM NEW.unrecoverable
   OR slab_is_stuck(OLD.consecutive_failed_repairs, OLD.unrecoverable)
      IS DISTINCT FROM slab_is_stuck(NEW.consecutive_failed_repairs, NEW.unrecoverable))
EXECUTE FUNCTION slabs_maintain_repair_stats();

CREATE TRIGGER slabs_maintain_repair_stats_delete
AFTER DELETE ON slabs FOR EACH ROW
WHEN (OLD.unrecoverable OR slab_is_stuck(OLD.consecutive_failed_repairs, OLD.unrecoverable))
EXECUTE FUNCTION slabs_maintain_repair_stats();

INSERT INTO stats (stat_name, stat_value) VALUES
	('num_unrecoverable_slabs', 0),
	('num_stuck_slabs', (SELECT COUNT(*) FROM slabs WHERE slab_is_stuck(consecutive_failed_repairs, unrecoverable)))
ON CONFLICT (stat_name) DO NOTHING;`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
ALTER TABLE object_events ALTER COLUMN updated_at DROP DEFAULT;
CREATE INDEX object_events_unpublished_idx ON object_events(account_id, object_key) WHERE updated_at IS NULL;
ALTER TABLE global_settings ADD COLUMN object_events_last_published TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT '-infinity';
UPDATE global_settings SET object_events_last_published = COALESCE((SELECT date_trunc('second', MAX(updated_at)) FROM object_events), '-infinity');`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `
ALTER TABLE stats ALTER COLUMN stat_value TYPE NUMERIC(50,0);
ALTER TABLE stats_deltas ALTER COLUMN stat_delta TYPE NUMERIC(50,0);`); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT event_data FROM wallet_events`)
		if err != nil {
			return err
		}
		tax, err := walletEventsContractTax(rows)
		if err != nil {
			return fmt.Errorf("failed to backfill contract tax: %w", err)
		}
		_, err = tx.Exec(ctx, `INSERT INTO stats (stat_name, stat_value) VALUES ('contract_tax', $1) ON CONFLICT (stat_name) DO NOTHING`, sqlCurrency(tax))
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
DROP TRIGGER slabs_maintain_repair_stats_insert ON slabs;
DROP TRIGGER slabs_maintain_repair_stats_update ON slabs;
DROP TRIGGER slabs_maintain_repair_stats_delete ON slabs;
ALTER TABLE slabs
	DROP CONSTRAINT slabs_unrecoverable_reason_check,
	ADD COLUMN unrecoverable_since TIMESTAMP WITH TIME ZONE;

-- existing unrecoverable slabs can never be fully repaired
UPDATE slabs SET unrecoverable_since = 'epoch' WHERE unrecoverable;
ALTER TABLE slabs
	DROP COLUMN unrecoverable,
	ADD CONSTRAINT slabs_unrecoverable_reason_check CHECK (unrecoverable_reason IS NULL OR unrecoverable_since IS NOT NULL);

CREATE OR REPLACE FUNCTION slabs_maintain_repair_stats() RETURNS TRIGGER AS $$
DECLARE
    old_unrecoverable INT := 0;
    old_stuck INT := 0;
    new_unrecoverable INT := 0;
    new_stuck INT := 0;
BEGIN
    IF (TG_OP <> 'INSERT') THEN
        old_unrecoverable := (OLD.unrecoverable_reason IS NOT NULL)::int;
        old_stuck := slab_is_stuck(OLD.consecutive_failed_repairs, OLD.unrecoverable_reason IS NOT NULL)::int;
    END IF;
    IF (TG_OP <> 'DELETE') THEN
        new_unrecoverable := (NEW.unrecoverable_reason IS NOT NULL)::int;
        new_stuck := slab_is_stuck(NEW.consecutive_failed_repairs, NEW.unrecoverable_reason IS NOT NULL)::int;
    END IF;

    INSERT INTO stats_deltas (stat_name, stat_delta)
    SELECT * FROM (
        SELECT 'num_unrecoverable_slabs', new_unrecoverable - old_unrecoverable
        UNION ALL
        SELECT 'num_stuck_slabs', new_stuck - old_stuck
    ) v(stat_name, stat_delta) WHERE stat_delta <> 0;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

-- the WHEN clauses keep the repair loop's next_repair_attempt bumps and the
-- pin upsert from reaching the function at all
CREATE TRIGGER slabs_maintain_repair_stats_insert
AFTER INSERT ON slabs FOR EACH ROW
WHEN (NEW.unrecoverable_reason IS NOT NULL OR slab_is_stuck(NEW.consecutive_failed_repairs, NEW.unrecoverable_reason IS NOT NULL))
EXECUTE FUNCTION slabs_maintain_repair_stats();

CREATE TRIGGER slabs_maintain_repair_stats_update
AFTER UPDATE OF unrecoverable_reason, consecutive_failed_repairs ON slabs FOR EACH ROW
WHEN ((OLD.unrecoverable_reason IS NULL) IS DISTINCT FROM (NEW.unrecoverable_reason IS NULL)
   OR slab_is_stuck(OLD.consecutive_failed_repairs, OLD.unrecoverable_reason IS NOT NULL)
      IS DISTINCT FROM slab_is_stuck(NEW.consecutive_failed_repairs, NEW.unrecoverable_reason IS NOT NULL))
EXECUTE FUNCTION slabs_maintain_repair_stats();

CREATE TRIGGER slabs_maintain_repair_stats_delete
AFTER DELETE ON slabs FOR EACH ROW
WHEN (OLD.unrecoverable_reason IS NOT NULL OR slab_is_stuck(OLD.consecutive_failed_repairs, OLD.unrecoverable_reason IS NOT NULL))
EXECUTE FUNCTION slabs_maintain_repair_stats();`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
ALTER TABLE pools ADD COLUMN accounts_seq BIGINT NOT NULL DEFAULT 1;
ALTER TABLE pool_hosts ADD COLUMN attached_seq BIGINT NOT NULL DEFAULT 0;`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
ALTER TABLE objects ADD COLUMN size BIGINT CHECK(size >= 0) DEFAULT 0;
UPDATE objects o SET size = s.size FROM (SELECT object_id, SUM(slab_length)::bigint AS size FROM object_slabs GROUP BY object_id) s WHERE s.object_id = o.id;
ALTER TABLE objects ALTER COLUMN size DROP DEFAULT;
ALTER TABLE objects ALTER COLUMN size SET NOT NULL;`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `CREATE INDEX objects_object_key_idx ON objects(object_key)`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
CREATE TABLE spaces (
    id BIGSERIAL PRIMARY KEY,
    space_key BYTEA UNIQUE NOT NULL CHECK(LENGTH(space_key) = 32),
    owner_account_id INTEGER NOT NULL REFERENCES accounts(id),
    signature BYTEA NOT NULL CHECK(LENGTH(signature) = 64),
    encrypted_name BYTEA,
    encrypted_metadata BYTEA,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);
CREATE INDEX spaces_owner_account_id_idx ON spaces(owner_account_id);

CREATE TABLE space_slabs (
    space_id BIGINT NOT NULL REFERENCES spaces(id) ON DELETE CASCADE,
    account_id INTEGER NOT NULL,
    slab_id BIGINT NOT NULL,
    uploader_account_id INTEGER REFERENCES accounts(id) ON DELETE SET NULL,
    PRIMARY KEY (space_id, slab_id),
    FOREIGN KEY (account_id, slab_id) REFERENCES account_slabs(account_id, slab_id) ON DELETE CASCADE
);
CREATE INDEX space_slabs_account_id_slab_id_idx ON space_slabs(account_id, slab_id);
CREATE INDEX space_slabs_uploader_account_id_slab_id_idx ON space_slabs(uploader_account_id, slab_id);

CREATE TABLE space_invitations (
    space_id BIGINT NOT NULL REFERENCES spaces(id) ON DELETE CASCADE,
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    inviter_account_id INTEGER NOT NULL REFERENCES accounts(id),
    permission_level SMALLINT NOT NULL DEFAULT 1 CHECK(permission_level BETWEEN 1 AND 4),
    encrypted_key BYTEA NOT NULL CHECK(LENGTH(encrypted_key) = 72),
    signature BYTEA NOT NULL CHECK(LENGTH(signature) = 64),
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (space_id, account_id)
);
CREATE INDEX space_invitations_account_id_idx ON space_invitations(account_id);
CREATE INDEX space_invitations_inviter_account_id_idx ON space_invitations(inviter_account_id);

CREATE TABLE space_members (
    space_id BIGINT NOT NULL REFERENCES spaces(id) ON DELETE CASCADE,
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    invited_by BYTEA NOT NULL CHECK(LENGTH(invited_by) = 32),
    invited_at TIMESTAMP WITH TIME ZONE NOT NULL,
    permission_level SMALLINT NOT NULL DEFAULT 1 CHECK(permission_level BETWEEN 1 AND 5),
    encrypted_key BYTEA NOT NULL CHECK(LENGTH(encrypted_key) = 72),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    PRIMARY KEY (space_id, account_id)
);
CREATE INDEX space_members_account_id_idx ON space_members(account_id);

CREATE TABLE space_objects (
    id BIGSERIAL PRIMARY KEY,
    space_id BIGINT NOT NULL REFERENCES spaces(id) ON DELETE CASCADE,
    object_key BYTEA NOT NULL CHECK(LENGTH(object_key) = 32),
    encrypted_data_key BYTEA NOT NULL CHECK(LENGTH(encrypted_data_key) = 72),
    encrypted_meta_key BYTEA CHECK(LENGTH(encrypted_meta_key) = 72),
    encrypted_metadata BYTEA,
    data_signature BYTEA NOT NULL CHECK(LENGTH(data_signature) = 64),
    meta_signature BYTEA NOT NULL CHECK(LENGTH(meta_signature) = 64),
    account_key BYTEA NOT NULL CHECK(LENGTH(account_key) = 32),
    size BIGINT NOT NULL CHECK(size >= 0),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    UNIQUE (space_id, object_key)
);
CREATE INDEX space_objects_object_key_idx ON space_objects(object_key);

CREATE TABLE space_object_events (
    space_id BIGINT NOT NULL REFERENCES spaces(id) ON DELETE CASCADE,
    object_key BYTEA NOT NULL CHECK(LENGTH(object_key) = 32),
    was_deleted BOOLEAN NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (space_id, object_key)
);
CREATE INDEX space_object_events_cursor_idx ON space_object_events(space_id, updated_at, object_key);
CREATE INDEX space_object_events_unpublished_idx ON space_object_events(space_id, object_key) WHERE updated_at IS NULL;
CREATE INDEX space_object_events_object_key_idx ON space_object_events(object_key);

CREATE TABLE space_object_slabs (
    object_id BIGINT NOT NULL REFERENCES space_objects(id) ON DELETE CASCADE,
    slab_digest BYTEA NOT NULL REFERENCES slabs(digest) ON DELETE RESTRICT,
    slab_index INTEGER NOT NULL,
    slab_offset INTEGER NOT NULL,
    slab_length INTEGER NOT NULL,
    PRIMARY KEY (object_id, slab_digest, slab_index)
);
CREATE INDEX space_object_slabs_slab_digest_idx ON space_object_slabs(slab_digest);
CREATE INDEX space_object_slabs_object_id_slab_index_idx ON space_object_slabs(object_id, slab_index ASC);`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `
ALTER TABLE spaces
    ADD COLUMN object_count BIGINT NOT NULL DEFAULT 0 CHECK(object_count >= 0),
    ADD COLUMN size BIGINT NOT NULL DEFAULT 0 CHECK(size >= 0),
    ADD COLUMN pinned_data BIGINT NOT NULL DEFAULT 0 CHECK(pinned_data >= 0),
    ADD COLUMN pinned_size BIGINT NOT NULL DEFAULT 0 CHECK(pinned_size >= 0);
ALTER TABLE space_objects
    ADD COLUMN pinned_data BIGINT NOT NULL DEFAULT 0 CHECK(pinned_data >= 0),
    ADD COLUMN pinned_size BIGINT NOT NULL DEFAULT 0 CHECK(pinned_size >= 0);`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
WITH object_slabs AS (
    SELECT DISTINCT os.object_id, s.id AS slab_id, s.min_shards
    FROM space_object_slabs os
    JOIN slabs s ON s.digest = os.slab_digest
), totals AS (
    SELECT object_id,
        SUM(min_shards::bigint) * $1::bigint AS pinned_data,
        SUM((SELECT COUNT(*) FROM slab_sectors ss WHERE ss.slab_id = object_slabs.slab_id)) * $1::bigint AS pinned_size
    FROM object_slabs
    GROUP BY object_id
)
UPDATE space_objects o SET pinned_data = totals.pinned_data, pinned_size = totals.pinned_size
FROM totals WHERE o.id = totals.object_id`, proto.SectorSize); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
UPDATE spaces SET
    object_count = totals.object_count,
    size = totals.size,
    pinned_data = totals.pinned_data,
    pinned_size = totals.pinned_size
FROM (
    SELECT space_id, COUNT(*) AS object_count, SUM(size) AS size,
        SUM(pinned_data) AS pinned_data, SUM(pinned_size) AS pinned_size
    FROM space_objects
    GROUP BY space_id
) totals
WHERE spaces.id = totals.space_id;
ALTER TABLE space_objects
    ALTER COLUMN pinned_data DROP DEFAULT,
    ALTER COLUMN pinned_size DROP DEFAULT;

CREATE FUNCTION space_objects_maintain_totals() RETURNS TRIGGER AS $$
BEGIN
    IF (TG_OP = 'INSERT') THEN
        UPDATE spaces SET
            object_count = spaces.object_count + agg.object_count,
            size = spaces.size + agg.size,
            pinned_data = spaces.pinned_data + agg.pinned_data,
            pinned_size = spaces.pinned_size + agg.pinned_size,
            updated_at = NOW()
        FROM (
            SELECT space_id,
                COUNT(*) AS object_count,
                SUM(size) AS size,
                SUM(pinned_data) AS pinned_data,
                SUM(pinned_size) AS pinned_size
            FROM new_rows
            GROUP BY space_id
        ) agg
        WHERE spaces.id = agg.space_id;
    ELSIF (TG_OP = 'UPDATE') THEN
        UPDATE spaces SET
            object_count = spaces.object_count + agg.object_count,
            size = spaces.size + agg.size,
            pinned_data = spaces.pinned_data + agg.pinned_data,
            pinned_size = spaces.pinned_size + agg.pinned_size,
            updated_at = NOW()
        FROM (
            SELECT space_id,
                SUM(object_count) AS object_count,
                SUM(size) AS size,
                SUM(pinned_data) AS pinned_data,
                SUM(pinned_size) AS pinned_size
            FROM (
                SELECT space_id, 1 AS object_count, size, pinned_data, pinned_size FROM new_rows
                UNION ALL
                SELECT space_id, -1, -size, -pinned_data, -pinned_size FROM old_rows
            ) deltas
            GROUP BY space_id
        ) agg
        WHERE spaces.id = agg.space_id;
    ELSIF (TG_OP = 'DELETE') THEN
        UPDATE spaces SET
            object_count = spaces.object_count - agg.object_count,
            size = spaces.size - agg.size,
            pinned_data = spaces.pinned_data - agg.pinned_data,
            pinned_size = spaces.pinned_size - agg.pinned_size,
            updated_at = NOW()
        FROM (
            SELECT space_id,
                COUNT(*) AS object_count,
                SUM(size) AS size,
                SUM(pinned_data) AS pinned_data,
                SUM(pinned_size) AS pinned_size
            FROM old_rows
            GROUP BY space_id
        ) agg
        WHERE spaces.id = agg.space_id;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER space_objects_maintain_totals_insert
AFTER INSERT ON space_objects
REFERENCING NEW TABLE AS new_rows
FOR EACH STATEMENT EXECUTE FUNCTION space_objects_maintain_totals();

CREATE TRIGGER space_objects_maintain_totals_update
AFTER UPDATE ON space_objects
REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
FOR EACH STATEMENT EXECUTE FUNCTION space_objects_maintain_totals();

CREATE TRIGGER space_objects_maintain_totals_delete
AFTER DELETE ON space_objects
REFERENCING OLD TABLE AS old_rows
FOR EACH STATEMENT EXECUTE FUNCTION space_objects_maintain_totals();`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		// Existing space objects are broken with this migration. Since we
		// haven't released shared spaces yet, this shouldn't affect anything.
		_, err := tx.Exec(ctx, `ALTER TABLE space_objects DROP COLUMN account_key`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
ALTER TABLE accounts
	ADD COLUMN friendly_name TEXT NOT NULL DEFAULT '' CHECK (OCTET_LENGTH(friendly_name) <= 128),
	ADD COLUMN friendly_description TEXT NOT NULL DEFAULT '' CHECK (OCTET_LENGTH(friendly_description) <= 1024);`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
ALTER TABLE blocked_objects ADD COLUMN preserve_until TIMESTAMP WITH TIME ZONE;
ALTER TABLE accounts ADD COLUMN prune_skipped BOOLEAN NOT NULL DEFAULT FALSE;`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
-- backfill every root on existing maps once, the constant default avoids
-- rewriting the table
ALTER TABLE contract_sectors_map ADD COLUMN prune_backfill_end BIGINT NOT NULL DEFAULT 9223372036854775807; -- max BIGINT
ALTER TABLE contract_sectors_map ALTER COLUMN prune_backfill_end SET DEFAULT 0;

CREATE TABLE sector_trash (
    id BIGSERIAL PRIMARY KEY,
    contract_sectors_map_id INTEGER NOT NULL REFERENCES contract_sectors_map(id) ON DELETE CASCADE,
    sector_root BYTEA NOT NULL,
    UNIQUE (contract_sectors_map_id, sector_root)
);
CREATE INDEX sector_trash_contract_sectors_map_id_id_idx ON sector_trash(contract_sectors_map_id, id);

-- trash sectors when they are unpinned or deleted, trashing an existing entry
-- again gives it a new ID so a running pruning walk doesn't delete it
CREATE FUNCTION sectors_maintain_trash() RETURNS TRIGGER AS $$
BEGIN
    IF (TG_OP = 'UPDATE') THEN
        INSERT INTO sector_trash (contract_sectors_map_id, sector_root)
        VALUES (OLD.contract_sectors_map_id, OLD.sector_root)
        ON CONFLICT (contract_sectors_map_id, sector_root) DO UPDATE SET id = EXCLUDED.id;
    ELSIF (TG_OP = 'DELETE') THEN
        INSERT INTO sector_trash (contract_sectors_map_id, sector_root)
        SELECT contract_sectors_map_id, sector_root FROM old_rows WHERE contract_sectors_map_id IS NOT NULL
        ON CONFLICT (contract_sectors_map_id, sector_root) DO UPDATE SET id = EXCLUDED.id;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

-- skipped when the caller records the trash or deletes its contract sectors map
CREATE TRIGGER sectors_maintain_trash_update
AFTER UPDATE OF contract_sectors_map_id ON sectors FOR EACH ROW
WHEN (OLD.contract_sectors_map_id IS NOT NULL
    AND OLD.contract_sectors_map_id IS DISTINCT FROM NEW.contract_sectors_map_id
    AND current_setting('indexd.skip_sector_trash', TRUE) IS DISTINCT FROM 'on')
EXECUTE FUNCTION sectors_maintain_trash();

CREATE TRIGGER sectors_maintain_trash_delete
AFTER DELETE ON sectors
REFERENCING OLD TABLE AS old_rows
FOR EACH STATEMENT EXECUTE FUNCTION sectors_maintain_trash();

-- maintain the trashed sectors counter
CREATE FUNCTION sector_trash_maintain_stats() RETURNS TRIGGER AS $$
BEGIN
    IF (TG_OP = 'INSERT') THEN
        INSERT INTO stats_deltas (stat_name, stat_delta)
        SELECT 'num_trashed_sectors', COUNT(*) FROM new_rows HAVING COUNT(*) > 0;
    ELSIF (TG_OP = 'DELETE') THEN
        INSERT INTO stats_deltas (stat_name, stat_delta)
        SELECT 'num_trashed_sectors', -COUNT(*) FROM old_rows HAVING COUNT(*) > 0;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER sector_trash_maintain_stats_insert
AFTER INSERT ON sector_trash
REFERENCING NEW TABLE AS new_rows
FOR EACH STATEMENT EXECUTE FUNCTION sector_trash_maintain_stats();

CREATE TRIGGER sector_trash_maintain_stats_delete
AFTER DELETE ON sector_trash
REFERENCING OLD TABLE AS old_rows
FOR EACH STATEMENT EXECUTE FUNCTION sector_trash_maintain_stats();

INSERT INTO stats (stat_name, stat_value) VALUES ('num_trashed_sectors', 0)
ON CONFLICT (stat_name) DO NOTHING;`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
CREATE INDEX slabs_unrecoverable_idx ON slabs(digest) WHERE unrecoverable_reason IS NOT NULL;
CREATE TABLE slab_republish_queue (id BIGSERIAL PRIMARY KEY, slab_digest BYTEA NOT NULL);
CREATE FUNCTION slabs_queue_republish() RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO slab_republish_queue (slab_digest) VALUES (NEW.digest);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
CREATE TRIGGER slabs_queue_republish
AFTER UPDATE OF unrecoverable_reason ON slabs FOR EACH ROW
WHEN ((OLD.unrecoverable_reason IS NULL) IS DISTINCT FROM (NEW.unrecoverable_reason IS NULL))
EXECUTE FUNCTION slabs_queue_republish();
INSERT INTO slab_republish_queue (slab_digest) SELECT digest FROM slabs WHERE unrecoverable_reason IS NOT NULL;`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		// Past spending found when syncing revisions can't be told apart from
		// other spending, so it's only included in the total.
		_, err := tx.Exec(ctx, `ALTER TABLE hosts ADD COLUMN usage_lost_revisions NUMERIC(50,0) NOT NULL DEFAULT 0`)
		return err
	},
}
