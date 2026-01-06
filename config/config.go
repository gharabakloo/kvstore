// Package config provides configuration management for the distributed key-value store.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

// ConsistencyLevel defines the consistency model for operations.
type ConsistencyLevel string

const (
	ConsistencyOne      ConsistencyLevel = "ONE"      // Only one replica must respond
	ConsistencyQuorum   ConsistencyLevel = "QUORUM"   // Majority must respond
	ConsistencyAll      ConsistencyLevel = "ALL"      // All replicas must respond
	ConsistencyEventual ConsistencyLevel = "EVENTUAL" // Async replication, fast writes
)

// LogLevel represents the logging level.
type LogLevel string

const (
	LogLevelDebug LogLevel = "DEBUG"
	LogLevelInfo  LogLevel = "INFO"
	LogLevelWarn  LogLevel = "WARN"
	LogLevelError LogLevel = "ERROR"
	LogLevelFatal LogLevel = "FATAL"
	LogLevelOff   LogLevel = "OFF"
)

// LogOutput represents where logs are written.
type LogOutput string

const (
	LogOutputStdout LogOutput = "stdout"
	LogOutputStderr LogOutput = "stderr"
	LogOutputFile   LogOutput = "file"
	LogOutputBoth   LogOutput = "both" // stdout + file
)

// LogFormat represents the log output format.
type LogFormat string

const (
	LogFormatText LogFormat = "text"
	LogFormatJSON LogFormat = "json"
)

// Environment represents the deployment environment.
type Environment string

const (
	EnvLocal      Environment = "local"
	EnvDev        Environment = "dev"
	EnvStage      Environment = "stage"
	EnvProduction Environment = "production"
)

// LogConfig holds logging configuration.
type LogConfig struct {
	// Level is the minimum log level to output.
	Level LogLevel `json:"level"`
	// Output specifies where to write logs.
	Output LogOutput `json:"output"`
	// Format specifies the output format.
	Format LogFormat `json:"format"`
	// FilePath is the path to the log file (required if output includes file).
	FilePath string `json:"file_path"`
	// MaxFileSizeMB is the maximum size of the log file before rotation.
	MaxFileSizeMB int `json:"max_file_size_mb"`
	// MaxBackups is the number of old log files to keep.
	MaxBackups int `json:"max_backups"`
	// IncludeCaller includes file:line in log output.
	IncludeCaller bool `json:"include_caller"`
}

// Config holds all configuration for a KV store node.
type Config struct {
	// Environment
	Environment Environment `json:"environment"`

	// Logging
	Log LogConfig `json:"log"`

	// Node identity
	NodeID   string `json:"node_id"`
	BindAddr string `json:"bind_addr"` // Address for cluster communication
	HTTPAddr string `json:"http_addr"` // Address for client HTTP API
	DataDir  string `json:"data_dir"`  // Directory for persistent storage

	// Cluster configuration
	SeedNodes []string `json:"seed_nodes"` // Initial nodes to contact for joining cluster

	// Consistent hashing
	VirtualNodes int `json:"virtual_nodes"` // Number of virtual nodes per physical node

	// Replication
	ReplicationFactor int              `json:"replication_factor"` // N - number of replicas
	WriteQuorum       int              `json:"write_quorum"`       // W - writes needed for success
	ReadQuorum        int              `json:"read_quorum"`        // R - reads needed for success
	ReadConsistency   ConsistencyLevel `json:"read_consistency"`
	WriteConsistency  ConsistencyLevel `json:"write_consistency"`

	// Gossip protocol
	GossipInterval     time.Duration `json:"gossip_interval"`      // How often to gossip
	GossipFanout       int           `json:"gossip_fanout"`        // Number of nodes to gossip to
	SuspectTimeout     time.Duration `json:"suspect_timeout"`      // Time before marking suspect
	DeadTimeout        time.Duration `json:"dead_timeout"`         // Time before marking dead
	GossipSyncInterval time.Duration `json:"gossip_sync_interval"` // Full state sync interval

	// Hinted handoff
	HintedHandoffEnabled bool          `json:"hinted_handoff_enabled"`
	HintedHandoffDir     string        `json:"hinted_handoff_dir"`
	MaxHintsPerNode      int           `json:"max_hints_per_node"`       // Max hints to store per failed node
	HintDeliveryInterval time.Duration `json:"hint_delivery_interval"`   // How often to try delivering hints
	HintRetentionPeriod  time.Duration `json:"hint_retention_period"`    // How long to keep hints

	// Anti-entropy
	AntiEntropyEnabled  bool          `json:"anti_entropy_enabled"`
	AntiEntropyInterval time.Duration `json:"anti_entropy_interval"` // How often to run anti-entropy
	MerkleTreeBuckets   int           `json:"merkle_tree_buckets"`   // Number of buckets in Merkle tree

	// Anti-entropy rate limiting
	AntiEntropyRateLimitEnabled  bool    `json:"anti_entropy_rate_limit_enabled"`
	AntiEntropyBucketsPerSecond  float64 `json:"anti_entropy_buckets_per_second"`
	AntiEntropyEntriesPerSecond  float64 `json:"anti_entropy_entries_per_second"`
	AntiEntropyBytesPerSecond    int64   `json:"anti_entropy_bytes_per_second"`
	AntiEntropyMaxConcurrentSyncs int    `json:"anti_entropy_max_concurrent_syncs"`

	// Storage engine (LSM tree)
	MemtableSize       int64         `json:"memtable_size"`        // Size before flushing to SSTable
	SSTableBlockSize   int           `json:"sstable_block_size"`   // Block size for SSTables
	BloomFilterFPRate  float64       `json:"bloom_filter_fp_rate"` // False positive rate
	CompactionInterval time.Duration `json:"compaction_interval"`  // How often to run compaction
	MaxSSTableCount    int           `json:"max_sstable_count"`    // Trigger compaction threshold

	// Advanced storage features
	UsePrefixCompression bool   `json:"use_prefix_compression"` // Enable prefix compression in SSTables
	BlockCacheSize       int64  `json:"block_cache_size"`       // Block cache size in bytes
	CompactionStrategy   string `json:"compaction_strategy"`    // Compaction strategy: leveled, size-tiered, universal, fifo
	MaxLevels            int    `json:"max_levels"`             // Max number of LSM levels
	Level0FileNumTrigger int    `json:"level0_file_num_trigger"` // Files in L0 to trigger compaction
	MaxBytesForLevelBase int64  `json:"max_bytes_for_level_base"` // Base size for level 1
	TargetFileSizeBase   int64  `json:"target_file_size_base"`  // Target file size for compaction

	// WAL (Write-Ahead Log)
	WALEnabled   bool `json:"wal_enabled"`
	WALSyncMode  int  `json:"wal_sync_mode"` // 0=none, 1=periodic, 2=always
	WALBatchSize int  `json:"wal_batch_size"`

	// Performance tuning
	MaxConcurrentReads  int           `json:"max_concurrent_reads"`
	MaxConcurrentWrites int           `json:"max_concurrent_writes"`
	ReadTimeout         time.Duration `json:"read_timeout"`
	WriteTimeout        time.Duration `json:"write_timeout"`
	ConnectionPoolSize  int           `json:"connection_pool_size"`

	// Circuit breaker
	CircuitBreakerEnabled          bool          `json:"circuit_breaker_enabled"`
	CircuitBreakerMaxRequests      uint32        `json:"circuit_breaker_max_requests"`       // Requests allowed in half-open
	CircuitBreakerInterval         time.Duration `json:"circuit_breaker_interval"`           // Failure counting window
	CircuitBreakerTimeout          time.Duration `json:"circuit_breaker_timeout"`            // Time before half-open
	CircuitBreakerFailureThreshold uint32        `json:"circuit_breaker_failure_threshold"`  // Failures to open
	CircuitBreakerSuccessThreshold uint32        `json:"circuit_breaker_success_threshold"`  // Successes to close

	// Security
	TLSEnabled     bool     `json:"tls_enabled"`
	TLSCertFile    string   `json:"tls_cert_file"`
	TLSKeyFile     string   `json:"tls_key_file"`
	TLSCAFile      string   `json:"tls_ca_file"`
	TLSClientAuth  bool     `json:"tls_client_auth"`
	TLSMinVersion  string   `json:"tls_min_version"`
	AuthEnabled    bool     `json:"auth_enabled"`
	APIKeyHeader   string   `json:"api_key_header"`
	TokenHeader    string   `json:"token_header"`
	TokenExpiry    time.Duration `json:"token_expiry"`
	IPWhitelist    []string `json:"ip_whitelist"`

	// Metrics
	MetricsEnabled bool   `json:"metrics_enabled"`
	MetricsAddr    string `json:"metrics_addr"`
}

// DefaultLogConfig returns a default logging configuration.
func DefaultLogConfig() LogConfig {
	return LogConfig{
		Level:         LogLevelInfo,
		Output:        LogOutputStdout,
		Format:        LogFormatText,
		MaxFileSizeMB: 100,
		MaxBackups:    5,
		IncludeCaller: false,
	}
}

// LogConfigForEnv returns a logging configuration for the given environment.
func LogConfigForEnv(env Environment, dataDir string) LogConfig {
	switch env {
	case EnvLocal:
		return LogConfig{
			Level:         LogLevelDebug,
			Output:        LogOutputStdout,
			Format:        LogFormatText,
			IncludeCaller: true,
		}
	case EnvDev:
		return LogConfig{
			Level:         LogLevelDebug,
			Output:        LogOutputBoth,
			Format:        LogFormatText,
			FilePath:      dataDir + "/logs/kvstore.log",
			MaxFileSizeMB: 50,
			MaxBackups:    3,
			IncludeCaller: true,
		}
	case EnvStage:
		return LogConfig{
			Level:         LogLevelInfo,
			Output:        LogOutputBoth,
			Format:        LogFormatJSON,
			FilePath:      "/var/log/kvstore/kvstore.log",
			MaxFileSizeMB: 100,
			MaxBackups:    5,
			IncludeCaller: false,
		}
	case EnvProduction:
		return LogConfig{
			Level:         LogLevelWarn,
			Output:        LogOutputFile,
			Format:        LogFormatJSON,
			FilePath:      "/var/log/kvstore/kvstore.log",
			MaxFileSizeMB: 200,
			MaxBackups:    10,
			IncludeCaller: false,
		}
	default:
		return DefaultLogConfig()
	}
}

// DefaultConfig returns a configuration suitable for development/testing.
func DefaultConfig() *Config {
	return &Config{
		Environment: EnvLocal,
		Log:         DefaultLogConfig(),

		NodeID:   "",
		BindAddr: "0.0.0.0:7000",
		HTTPAddr: "0.0.0.0:8080",
		DataDir:  "/tmp/kvstore",

		SeedNodes: []string{},

		VirtualNodes: 150,

		ReplicationFactor: 3,
		WriteQuorum:       2,
		ReadQuorum:        2,
		ReadConsistency:   ConsistencyQuorum,
		WriteConsistency:  ConsistencyQuorum,

		GossipInterval:     1 * time.Second,
		GossipFanout:       3,
		SuspectTimeout:     5 * time.Second,
		DeadTimeout:        30 * time.Second,
		GossipSyncInterval: 30 * time.Second,

		HintedHandoffEnabled: true,
		HintedHandoffDir:     "/tmp/kvstore/hints",
		MaxHintsPerNode:      10000,
		HintDeliveryInterval: 10 * time.Second,
		HintRetentionPeriod:  3 * 24 * time.Hour,

		AntiEntropyEnabled:  true,
		AntiEntropyInterval: 10 * time.Minute,
		MerkleTreeBuckets:   1024,

		AntiEntropyRateLimitEnabled:   true,
		AntiEntropyBucketsPerSecond:   10,
		AntiEntropyEntriesPerSecond:   1000,
		AntiEntropyBytesPerSecond:     5 * 1024 * 1024, // 5 MB/s
		AntiEntropyMaxConcurrentSyncs: 2,

		MemtableSize:       64 * 1024 * 1024, // 64MB
		SSTableBlockSize:   4096,
		BloomFilterFPRate:  0.01,
		CompactionInterval: 5 * time.Minute,
		MaxSSTableCount:    4,

		// Advanced storage features
		UsePrefixCompression: true,
		BlockCacheSize:       128 * 1024 * 1024, // 128MB
		CompactionStrategy:   "leveled",
		MaxLevels:            7,
		Level0FileNumTrigger: 4,
		MaxBytesForLevelBase: 10 * 1024 * 1024,  // 10MB
		TargetFileSizeBase:   2 * 1024 * 1024,   // 2MB

		WALEnabled:   true,
		WALSyncMode:  1,
		WALBatchSize: 100,

		MaxConcurrentReads:  1000,
		MaxConcurrentWrites: 500,
		ReadTimeout:         5 * time.Second,
		WriteTimeout:        10 * time.Second,
		ConnectionPoolSize:  50,

		CircuitBreakerEnabled:          true,
		CircuitBreakerMaxRequests:      3,
		CircuitBreakerInterval:         10 * time.Second,
		CircuitBreakerTimeout:          30 * time.Second,
		CircuitBreakerFailureThreshold: 5,
		CircuitBreakerSuccessThreshold: 2,

		TLSEnabled:    false,
		TLSMinVersion: "1.2",
		AuthEnabled:   false,
		APIKeyHeader:  "X-API-Key",
		TokenHeader:   "Authorization",
		TokenExpiry:   24 * time.Hour,
		IPWhitelist:   []string{},

		MetricsEnabled: true,
		MetricsAddr:    "0.0.0.0:9090",
	}
}

// HighThroughputConfig returns a configuration optimized for high throughput.
func HighThroughputConfig() *Config {
	cfg := DefaultConfig()
	cfg.ReplicationFactor = 3
	cfg.WriteQuorum = 1                    // Fast writes, eventual consistency
	cfg.ReadQuorum = 1                     // Fast reads
	cfg.WriteConsistency = ConsistencyOne
	cfg.ReadConsistency = ConsistencyOne
	cfg.MemtableSize = 256 * 1024 * 1024   // 256MB - larger memtable, fewer flushes
	cfg.WALSyncMode = 0                    // No sync, fastest but risk of data loss
	cfg.MaxConcurrentReads = 5000
	cfg.MaxConcurrentWrites = 2500
	cfg.GossipInterval = 2 * time.Second   // Less frequent gossip
	cfg.ConnectionPoolSize = 100
	// Advanced storage for high throughput
	cfg.UsePrefixCompression = true
	cfg.BlockCacheSize = 512 * 1024 * 1024 // 512MB cache
	cfg.CompactionStrategy = "leveled"
	cfg.Level0FileNumTrigger = 8           // Allow more L0 files before compaction
	return cfg
}

// StrongConsistencyConfig returns a configuration for strong consistency.
func StrongConsistencyConfig() *Config {
	cfg := DefaultConfig()
	cfg.ReplicationFactor = 3
	cfg.WriteQuorum = 3                     // All replicas must acknowledge
	cfg.ReadQuorum = 1                      // Can read from any (since all writes go everywhere)
	cfg.WriteConsistency = ConsistencyAll
	cfg.ReadConsistency = ConsistencyOne
	cfg.WALSyncMode = 2                     // Sync on every write
	cfg.HintedHandoffEnabled = false        // Disable sloppy quorum for strict consistency
	return cfg
}

// HighAvailabilityConfig returns a configuration prioritizing availability.
func HighAvailabilityConfig() *Config {
	cfg := DefaultConfig()
	cfg.ReplicationFactor = 5               // More replicas
	cfg.WriteQuorum = 2                     // Only need 2 of 5
	cfg.ReadQuorum = 2
	cfg.WriteConsistency = ConsistencyQuorum
	cfg.ReadConsistency = ConsistencyQuorum
	cfg.HintedHandoffEnabled = true
	cfg.MaxHintsPerNode = 50000             // Store more hints
	cfg.HintRetentionPeriod = 7 * 24 * time.Hour
	cfg.SuspectTimeout = 10 * time.Second   // More tolerant of network issues
	cfg.DeadTimeout = 60 * time.Second
	return cfg
}

// BalancedConfig returns a balanced configuration for general use.
func BalancedConfig() *Config {
	cfg := DefaultConfig()
	cfg.ReplicationFactor = 3
	cfg.WriteQuorum = 2
	cfg.ReadQuorum = 2
	cfg.WriteConsistency = ConsistencyQuorum
	cfg.ReadConsistency = ConsistencyQuorum
	cfg.MemtableSize = 128 * 1024 * 1024
	cfg.WALSyncMode = 1
	return cfg
}

// Validate checks the configuration for errors.
// Returns an error if the configuration is invalid.
func (c *Config) Validate() error {
	var errs []string

	// Node identity - auto-fill NodeID if empty
	if c.NodeID == "" {
		hostname, err := os.Hostname()
		if err != nil {
			errs = append(errs, "NodeID is empty and hostname lookup failed")
		} else {
			c.NodeID = hostname
		}
	}

	// Replication validation
	if c.ReplicationFactor < 1 {
		errs = append(errs, fmt.Sprintf("ReplicationFactor must be >= 1, got %d", c.ReplicationFactor))
	}
	if c.WriteQuorum < 1 {
		errs = append(errs, fmt.Sprintf("WriteQuorum must be >= 1, got %d", c.WriteQuorum))
	}
	if c.ReadQuorum < 1 {
		errs = append(errs, fmt.Sprintf("ReadQuorum must be >= 1, got %d", c.ReadQuorum))
	}
	if c.WriteQuorum > c.ReplicationFactor {
		errs = append(errs, fmt.Sprintf("WriteQuorum (%d) cannot exceed ReplicationFactor (%d)", c.WriteQuorum, c.ReplicationFactor))
	}
	if c.ReadQuorum > c.ReplicationFactor {
		errs = append(errs, fmt.Sprintf("ReadQuorum (%d) cannot exceed ReplicationFactor (%d)", c.ReadQuorum, c.ReplicationFactor))
	}

	// Consistent hashing
	if c.VirtualNodes < 1 {
		errs = append(errs, fmt.Sprintf("VirtualNodes must be >= 1, got %d", c.VirtualNodes))
	}

	// Gossip validation
	if c.GossipFanout < 1 {
		errs = append(errs, fmt.Sprintf("GossipFanout must be >= 1, got %d", c.GossipFanout))
	}

	// Storage engine validation
	if c.MemtableSize < 1024 {
		errs = append(errs, fmt.Sprintf("MemtableSize must be >= 1024 bytes, got %d", c.MemtableSize))
	}
	if c.BloomFilterFPRate < 0 || c.BloomFilterFPRate > 1 {
		errs = append(errs, fmt.Sprintf("BloomFilterFPRate must be between 0 and 1, got %f", c.BloomFilterFPRate))
	}
	if c.BlockCacheSize < 0 {
		errs = append(errs, fmt.Sprintf("BlockCacheSize must be >= 0, got %d", c.BlockCacheSize))
	}

	// WAL validation
	if c.WALSyncMode < 0 || c.WALSyncMode > 2 {
		errs = append(errs, fmt.Sprintf("WALSyncMode must be 0, 1, or 2, got %d", c.WALSyncMode))
	}

	// Performance tuning validation
	if c.MaxConcurrentReads < 1 {
		errs = append(errs, fmt.Sprintf("MaxConcurrentReads must be >= 1, got %d", c.MaxConcurrentReads))
	}
	if c.MaxConcurrentWrites < 1 {
		errs = append(errs, fmt.Sprintf("MaxConcurrentWrites must be >= 1, got %d", c.MaxConcurrentWrites))
	}

	// TLS validation
	if c.TLSEnabled {
		if c.TLSCertFile == "" {
			errs = append(errs, "TLSCertFile is required when TLS is enabled")
		}
		if c.TLSKeyFile == "" {
			errs = append(errs, "TLSKeyFile is required when TLS is enabled")
		}
	}

	if len(errs) > 0 {
		return errors.New("config validation failed: " + fmt.Sprintf("%v", errs))
	}
	return nil
}

// LoadFromFile loads configuration from a JSON file.
func LoadFromFile(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := DefaultConfig()
	if err := json.Unmarshal(data, cfg); err != nil {
		return nil, err
	}
	return cfg, cfg.Validate()
}

// SaveToFile saves configuration to a JSON file.
func (c *Config) SaveToFile(path string) error {
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0644)
}

// QuorumInfo returns information about the quorum configuration.
func (c *Config) QuorumInfo() QuorumConfig {
	return QuorumConfig{
		N: c.ReplicationFactor,
		W: c.WriteQuorum,
		R: c.ReadQuorum,
		StrongConsistency: c.WriteQuorum+c.ReadQuorum > c.ReplicationFactor,
	}
}

// QuorumConfig holds quorum-related configuration details.
type QuorumConfig struct {
	N                 int  // Total replicas
	W                 int  // Write quorum
	R                 int  // Read quorum
	StrongConsistency bool // Whether W + R > N
}
