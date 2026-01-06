// Command server starts a distributed key-value store node.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gharabakloo/kvstore/config"
	"github.com/gharabakloo/kvstore/pkg/api"
	"github.com/gharabakloo/kvstore/pkg/cluster"
	"github.com/gharabakloo/kvstore/pkg/log"
	"github.com/gharabakloo/kvstore/pkg/security"
)

func main() {
	// Command line flags
	var (
		configFile = flag.String("config", "", "Path to config file")
		nodeID     = flag.String("node-id", "", "Node ID (default: hostname)")
		bindAddr   = flag.String("bind", "0.0.0.0:7000", "Address for cluster communication")
		httpAddr   = flag.String("http", "0.0.0.0:8080", "Address for HTTP API")
		dataDir    = flag.String("data", "/tmp/kvstore", "Data directory")
		seedNodes  = flag.String("seeds", "", "Comma-separated list of seed nodes")
		profile    = flag.String("profile", "balanced", "Config profile: balanced, high-throughput, strong-consistency, high-availability")

		// Environment and logging flags
		env      = flag.String("env", "local", "Environment: local, dev, stage, production")
		logLevel = flag.String("log-level", "", "Log level: DEBUG, INFO, WARN, ERROR, FATAL, OFF (overrides env default)")
		logFile  = flag.String("log-file", "", "Log file path (enables file logging)")

		// Security flags
		tlsEnabled  = flag.Bool("tls", false, "Enable TLS")
		tlsCert     = flag.String("tls-cert", "", "TLS certificate file")
		tlsKey      = flag.String("tls-key", "", "TLS private key file")
		tlsCA       = flag.String("tls-ca", "", "TLS CA certificate for client verification")
		authEnabled = flag.Bool("auth", false, "Enable authentication")
		adminUser   = flag.String("admin-user", "admin", "Initial admin username")
		adminPass   = flag.String("admin-pass", "", "Initial admin password (required if auth enabled)")
	)
	flag.Parse()

	// Load or create config
	var cfg *config.Config
	var err error

	if *configFile != "" {
		cfg, err = config.LoadFromFile(*configFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Failed to load config: %v\n", err)
			os.Exit(1)
		}
	} else {
		// Use profile-based config
		switch *profile {
		case "high-throughput":
			cfg = config.HighThroughputConfig()
		case "strong-consistency":
			cfg = config.StrongConsistencyConfig()
		case "high-availability":
			cfg = config.HighAvailabilityConfig()
		default:
			cfg = config.BalancedConfig()
		}
	}

	// Override with command line flags
	if *nodeID != "" {
		cfg.NodeID = *nodeID
	}
	if *bindAddr != "" {
		cfg.BindAddr = *bindAddr
	}
	if *httpAddr != "" {
		cfg.HTTPAddr = *httpAddr
	}
	if *dataDir != "" {
		cfg.DataDir = *dataDir
		cfg.HintedHandoffDir = *dataDir + "/hints"
	}
	if *seedNodes != "" {
		cfg.SeedNodes = parseSeeds(*seedNodes)
	}

	// Environment and logging overrides
	if *env != "" {
		cfg.Environment = config.Environment(*env)
		// Apply environment-specific log config
		cfg.Log = config.LogConfigForEnv(cfg.Environment, cfg.DataDir)
	}
	if *logLevel != "" {
		cfg.Log.Level = config.LogLevel(strings.ToUpper(*logLevel))
	}
	if *logFile != "" {
		cfg.Log.FilePath = *logFile
		if cfg.Log.Output == config.LogOutputStdout {
			cfg.Log.Output = config.LogOutputBoth
		}
	}

	// Initialize logger
	logCfg := log.Config{
		Level:         log.ParseLevel(string(cfg.Log.Level)),
		Format:        log.FormatText,
		FilePath:      cfg.Log.FilePath,
		MaxFileSizeMB: cfg.Log.MaxFileSizeMB,
		MaxBackups:    cfg.Log.MaxBackups,
		IncludeCaller: cfg.Log.IncludeCaller,
	}
	// Set output
	switch cfg.Log.Output {
	case config.LogOutputStdout:
		logCfg.Output = log.OutputStdout
	case config.LogOutputStderr:
		logCfg.Output = log.OutputStderr
	case config.LogOutputFile:
		logCfg.Output = log.OutputFile
	case config.LogOutputBoth:
		logCfg.Output = log.OutputStdout | log.OutputFile
	}
	// Set format
	if cfg.Log.Format == config.LogFormatJSON {
		logCfg.Format = log.FormatJSON
	}
	if err := log.Init(logCfg); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to initialize logger: %v\n", err)
		os.Exit(1)
	}

	// Security overrides from command line
	if *tlsEnabled {
		cfg.TLSEnabled = true
	}
	if *tlsCert != "" {
		cfg.TLSCertFile = *tlsCert
	}
	if *tlsKey != "" {
		cfg.TLSKeyFile = *tlsKey
	}
	if *tlsCA != "" {
		cfg.TLSCAFile = *tlsCA
		cfg.TLSClientAuth = true
	}
	if *authEnabled {
		cfg.AuthEnabled = true
	}

	// Validate config
	if err := cfg.Validate(); err != nil {
		fmt.Fprintf(os.Stderr, "Invalid config: %v\n", err)
		os.Exit(1)
	}

	// Early TLS file validation (fail fast before startup)
	if cfg.TLSEnabled {
		if _, err := os.Stat(cfg.TLSCertFile); err != nil {
			fmt.Fprintf(os.Stderr, "TLS certificate file not found: %s\n", cfg.TLSCertFile)
			os.Exit(1)
		}
		if _, err := os.Stat(cfg.TLSKeyFile); err != nil {
			fmt.Fprintf(os.Stderr, "TLS key file not found: %s\n", cfg.TLSKeyFile)
			os.Exit(1)
		}
		if cfg.TLSCAFile != "" {
			if _, err := os.Stat(cfg.TLSCAFile); err != nil {
				fmt.Fprintf(os.Stderr, "TLS CA file not found: %s\n", cfg.TLSCAFile)
				os.Exit(1)
			}
		}
	}

	// Pre-create data directory (fail fast)
	if err := os.MkdirAll(cfg.DataDir, 0755); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create data directory %s: %v\n", cfg.DataDir, err)
		os.Exit(1)
	}
	if cfg.HintedHandoffDir != "" {
		if err := os.MkdirAll(cfg.HintedHandoffDir, 0755); err != nil {
			fmt.Fprintf(os.Stderr, "Failed to create hints directory %s: %v\n", cfg.HintedHandoffDir, err)
			os.Exit(1)
		}
	}

	// Print startup info
	printStartupInfo(cfg)

	// Setup security components
	tlsConfig, authenticator, err := setupSecurity(cfg, *adminUser, *adminPass)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to setup security: %v\n", err)
		os.Exit(1)
	}

	// Create and start node
	node, err := cluster.NewNode(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create node: %v\n", err)
		os.Exit(1)
	}

	if err := node.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to start node: %v\n", err)
		os.Exit(1)
	}

	// Start HTTP server with security
	serverOpts := api.ServerOptions{
		Addr:          cfg.HTTPAddr,
		Node:          node,
		ReadTimeout:   cfg.ReadTimeout,
		WriteTimeout:  cfg.WriteTimeout,
		TLSConfig:     tlsConfig,
		Authenticator: authenticator,
		IPWhitelist:   cfg.IPWhitelist,
	}
	server := api.NewServerWithOptions(serverOpts)

	// Channel to signal server errors and startup completion
	serverErrCh := make(chan error, 1)
	serverStarted := make(chan struct{})
	go func() {
		// Signal that we're about to start (listener is bound)
		close(serverStarted)
		if err := server.Start(); err != nil {
			serverErrCh <- err
		}
	}()

	// Wait briefly for server to start or fail
	select {
	case <-serverStarted:
		proto := "http"
		if tlsConfig != nil {
			proto = "https"
		}
		log.Info("[SERVER] Node %s started successfully", cfg.NodeID)
		log.Info("[SERVER] HTTP API listening on %s://%s", proto, cfg.HTTPAddr)
	case err := <-serverErrCh:
		fmt.Fprintf(os.Stderr, "HTTP server failed to start: %v\n", err)
		if err := node.Stop(); err != nil {
			fmt.Fprintf(os.Stderr, "Node shutdown error: %v\n", err)
		}
		os.Exit(1)
	case <-time.After(5 * time.Second):
		fmt.Fprintf(os.Stderr, "HTTP server startup timeout\n")
		if err := node.Stop(); err != nil {
			fmt.Fprintf(os.Stderr, "Node shutdown error: %v\n", err)
		}
		os.Exit(1)
	}

	// Wait for shutdown signal or server error
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-serverErrCh:
		fmt.Fprintf(os.Stderr, "HTTP server failed: %v\n", err)
		signal.Stop(sigCh) // Clean up signal handler
		// Stop the node since server failed
		if err := node.Stop(); err != nil {
			fmt.Fprintf(os.Stderr, "Node shutdown error: %v\n", err)
		}
		os.Exit(1)
	case <-sigCh:
		// Normal shutdown requested
	}

	// Clean up signal handler to prevent goroutine leak
	signal.Stop(sigCh)

	log.Info("[SERVER] Shutting down...")

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Error("[SERVER] HTTP shutdown error: %v", err)
	}

	if err := node.Stop(); err != nil {
		log.Error("[SERVER] Node shutdown error: %v", err)
	}

	log.Info("[SERVER] Shutdown complete")
}

func parseSeeds(seeds string) []string {
	if seeds == "" {
		return nil
	}
	parts := strings.Split(seeds, ",")
	result := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			result = append(result, s)
		}
	}
	return result
}

// setupSecurity initializes TLS and authentication components.
func setupSecurity(cfg *config.Config, adminUser, adminPass string) (*tls.Config, *security.Authenticator, error) {
	var tlsConfig *tls.Config
	var authenticator *security.Authenticator

	// Setup TLS if enabled
	if cfg.TLSEnabled {
		if cfg.TLSCertFile == "" || cfg.TLSKeyFile == "" {
			return nil, nil, fmt.Errorf("TLS enabled but cert/key files not specified")
		}

		tlsCfg := security.TLSConfig{
			Enabled:    true,
			CertFile:   cfg.TLSCertFile,
			KeyFile:    cfg.TLSKeyFile,
			CAFile:     cfg.TLSCAFile,
			ClientAuth: cfg.TLSClientAuth,
			MinVersion: cfg.TLSMinVersion,
		}

		var err error
		tlsConfig, err = tlsCfg.BuildTLSConfig()
		if err != nil {
			return nil, nil, fmt.Errorf("build TLS config: %w", err)
		}
		log.Info("[SECURITY] TLS enabled")
	}

	// Setup authentication if enabled
	if cfg.AuthEnabled {
		// Admin password is required when auth is enabled
		if adminPass == "" {
			return nil, nil, fmt.Errorf("authentication enabled but --admin-pass not provided")
		}

		authConfig := security.AuthConfig{
			Enabled:         true,
			TokenExpiration: cfg.TokenExpiry,
			APIKeyHeader:    cfg.APIKeyHeader,
			TokenHeader:     cfg.TokenHeader,
		}

		authenticator = security.NewAuthenticator(authConfig)

		// Create initial admin user
		user, err := authenticator.CreateUser(adminUser, adminPass, "admin")
		if err != nil {
			return nil, nil, fmt.Errorf("create admin user: %w", err)
		}
		log.Info("[SECURITY] Created admin user '%s' with API key: %s", user.Username, user.APIKey)

		log.Info("[SECURITY] Authentication enabled")
	}

	return tlsConfig, authenticator, nil
}

func printStartupInfo(cfg *config.Config) {
	// Calculate gossip port (same logic as in cluster/node.go)
	gossipPort := 7946
	gossipHost := "0.0.0.0"
	if host, portStr, err := net.SplitHostPort(cfg.BindAddr); err == nil {
		if host != "" {
			gossipHost = host
		}
		var bindPort int
		if _, err := fmt.Sscanf(portStr, "%d", &bindPort); err == nil {
			gossipPort = bindPort + 1000
		}
	}

	fmt.Println("===========================================")
	fmt.Println("  Distributed Key-Value Store")
	fmt.Println("===========================================")
	fmt.Printf("  Node ID:            %s\n", cfg.NodeID)
	fmt.Printf("  Bind Address:       %s\n", cfg.BindAddr)
	fmt.Printf("  Gossip Address:     %s:%d\n", gossipHost, gossipPort)
	fmt.Printf("  HTTP Address:       %s\n", cfg.HTTPAddr)
	fmt.Printf("  Data Directory:     %s\n", cfg.DataDir)
	if len(cfg.SeedNodes) > 0 {
		fmt.Printf("  Seed Nodes:         %v\n", cfg.SeedNodes)
	}
	fmt.Println("-------------------------------------------")
	fmt.Printf("  Replication Factor: %d\n", cfg.ReplicationFactor)
	fmt.Printf("  Write Quorum:       %d\n", cfg.WriteQuorum)
	fmt.Printf("  Read Quorum:        %d\n", cfg.ReadQuorum)

	quorum := cfg.QuorumInfo()
	if quorum.StrongConsistency {
		fmt.Println("  Consistency:        STRONG (W+R > N)")
	} else {
		fmt.Println("  Consistency:        EVENTUAL (W+R <= N)")
	}
	fmt.Println("-------------------------------------------")
	fmt.Printf("  Hinted Handoff:     %v\n", cfg.HintedHandoffEnabled)
	fmt.Printf("  Anti-Entropy:       %v\n", cfg.AntiEntropyEnabled)
	fmt.Printf("  WAL Enabled:        %v\n", cfg.WALEnabled)
	fmt.Println("-------------------------------------------")
	fmt.Printf("  Environment:        %s\n", cfg.Environment)
	fmt.Printf("  Log Level:          %s\n", cfg.Log.Level)
	fmt.Printf("  Log Output:         %s\n", cfg.Log.Output)
	if cfg.Log.FilePath != "" {
		fmt.Printf("  Log File:           %s\n", cfg.Log.FilePath)
	}
	fmt.Println("-------------------------------------------")
	fmt.Printf("  TLS Enabled:        %v\n", cfg.TLSEnabled)
	if cfg.TLSEnabled {
		fmt.Printf("  TLS Min Version:    %s\n", cfg.TLSMinVersion)
		fmt.Printf("  TLS Client Auth:    %v\n", cfg.TLSClientAuth)
	}
	fmt.Printf("  Auth Enabled:       %v\n", cfg.AuthEnabled)
	if len(cfg.IPWhitelist) > 0 {
		fmt.Printf("  IP Whitelist:       %v\n", cfg.IPWhitelist)
	}
	fmt.Println("===========================================")
}
