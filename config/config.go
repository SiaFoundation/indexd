package config

import (
	"bytes"
	"fmt"
	"os"

	"go.sia.tech/indexd/persist/postgres"
	"go.uber.org/zap"
	"gopkg.in/yaml.v3"
)

type (
	// AdminAPI contains the configuration for the HTTP server serving the admin
	// UI and routes.
	AdminAPI struct {
		Address  string `yaml:"address"`
		Password string `yaml:"password"`
	}

	// ApplicationAPI contains the configuration for the HTTP server serving the
	// application API
	ApplicationAPI struct {
		Address string `yaml:"address"`
		// AdvertiseURL can be used to override the URL
		// that is generated for auth requests and
		// the hostname that is valid for signed
		// requests.
		AdvertiseURL string `yaml:"advertiseURL"`
	}

	// Syncer contains the configuration for the p2p syncer.
	Syncer struct {
		Address    string   `yaml:"address"`
		Bootstrap  bool     `yaml:"bootstrap"`
		EnableUPnP bool     `yaml:"enableUPnP"`
		Peers      []string `yaml:"peers"`
	}

	// Consensus contains the configuration for the consensus set.
	Consensus struct {
		Network        string `yaml:"network"`
		IndexBatchSize int    `yaml:"indexBatchSize"`
		// PruneTarget is the target number of blocks to keep when pruning
		// old blocks from the consensus database. If unset, a week of blocks
		// is kept. A value of 0 disables pruning. Must be at least 6 hours of
		// blocks if enabled.
		PruneTarget uint64 `yaml:"pruneTarget"`
	}

	// Explorer contains the configuration for an external explorer.
	Explorer struct {
		Enabled bool   `yaml:"enabled"`
		URL     string `yaml:"url"`
	}

	// Remote contains the configuration a remote node uses to reach the
	// primary node's admin API. A remote node fetches slab-migration jobs from
	// the primary and reports their results back rather than touching the
	// database directly.
	Remote struct {
		// Address is the base URL of the primary node, e.g.
		// "https://primary.example.com".
		Address string `yaml:"address"`
		// Password is the primary node's admin API password.
		Password string `yaml:"password"`
	}

	// Slabs contains the configuration for the slab manager.
	Slabs struct {
		// MigrationWorkers is the number of slabs to migrate in parallel. If
		// zero, defaults to runtime.NumCPU().
		MigrationWorkers int `yaml:"migrationWorkers"`
		// Migrations enables the slab-migration loop. Enabled by default.
		Migrations bool `yaml:"migrations"`
	}

	// FileLog configures the file output of the logger.
	FileLog struct {
		Enabled bool            `yaml:"enabled"`
		Level   zap.AtomicLevel `yaml:"level"`
		Format  string          `yaml:"format"`
		// Path is the path of the log file.
		Path string `yaml:"path"`

		// MaxSize is the size in MB at which the log file is rotated.
		// 0 disables rotation.
		MaxSize    int  `yaml:"maxSize"`
		MaxBackups int  `yaml:"maxBackups"` // 0 keeps all
		MaxAge     int  `yaml:"maxAge"`     // days, 0 keeps forever
		Compress   bool `yaml:"compress"`
	}

	// StdOutLog configures the standard output of the logger.
	StdOutLog struct {
		Level      zap.AtomicLevel `yaml:"level"`
		Enabled    bool            `yaml:"enabled"`
		Format     string          `yaml:"format"`
		EnableANSI bool            `yaml:"enableANSI"` //nolint:tagliatelle
	}

	// Log contains the configuration for the logger.
	Log struct {
		StdOut StdOutLog `yaml:"stdout"`
		File   FileLog   `yaml:"file"`
	}

	// Config contains the configuration for the indexer
	Config struct {
		AutoOpenWebUI  bool   `yaml:"autoOpenWebUI"`
		Directory      string `yaml:"directory"`
		RecoveryPhrase string `yaml:"recoveryPhrase"`
		Debug          bool   `yaml:"debug"`

		AdminAPI       AdminAPI                `yaml:"adminAPI"`
		ApplicationAPI ApplicationAPI          `yaml:"applicationAPI"`
		Syncer         Syncer                  `yaml:"syncer"`
		Consensus      Consensus               `yaml:"consensus"`
		Explorer       Explorer                `yaml:"explorer"`
		Slabs          Slabs                   `yaml:"slabs"`
		Remote         Remote                  `yaml:"remote"`
		Log            Log                     `yaml:"log"`
		Database       postgres.ConnectionInfo `yaml:"database"`
	}
)

// LoadFile loads the configuration from the provided file path.
// If the file does not exist or cannot be decoded, an error is returned.
func LoadFile(fp string, cfg *Config) error {
	buf, err := os.ReadFile(fp)
	if err != nil {
		return fmt.Errorf("failed to read config file: %w", err)
	}

	r := bytes.NewReader(buf)
	dec := yaml.NewDecoder(r)
	dec.KnownFields(true)

	return dec.Decode(cfg)
}
