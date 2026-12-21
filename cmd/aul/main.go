package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/ha1tch/aul/pkg/protocol"
	"github.com/ha1tch/aul/pkg/server"
	"github.com/ha1tch/aul/pkg/version"

	// Protocol implementations (register via init())
	_ "github.com/ha1tch/aul/pkg/protocol/http"
	_ "github.com/ha1tch/aul/pkg/protocol/postgres"
	_ "github.com/ha1tch/aul/pkg/protocol/tds"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("aul", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		// Server configuration
		configFile  = fs.String("c", "", "Configuration file path")
		configFileL = fs.String("config", "", "Configuration file path")
		procDir     = fs.String("d", "./procedures", "Directory containing stored procedures")
		procDirL    = fs.String("proc-dir", "./procedures", "Directory containing stored procedures")
		watchFiles  = fs.Bool("w", false, "Watch for file changes and hot-reload")
		watchFilesL = fs.Bool("watch", false, "Watch for file changes and hot-reload")

		// Protocol listeners
		tdsPort      = fs.Int("tds-port", 0, "TDS protocol port (0 = disabled)")
		postgresPort = fs.Int("pg-port", 0, "PostgreSQL protocol port (0 = disabled)")
		mysqlPort    = fs.Int("mysql-port", 0, "MySQL protocol port (0 = disabled)")
		httpPort     = fs.Int("http-port", 8080, "HTTP API port (0 = disabled)")
		grpcPort     = fs.Int("grpc-port", 0, "gRPC port (0 = disabled)")

		// Runtime options
		dialect      = fs.String("dialect", "tsql", "Default SQL dialect (tsql, postgres, mysql)")
		jitEnabled   = fs.Bool("jit", true, "Enable JIT compilation")
		jitThreshold = fs.Int("jit-threshold", 100, "Execution count before JIT compilation")
		maxConns     = fs.Int("max-conns", 1000, "Maximum concurrent connections")
		execTimeout  = fs.Duration("exec-timeout", 30*time.Second, "Default execution timeout")

		// Storage options
		storageType    = fs.String("storage", "sqlite", "Storage backend: memory, sqlite, mysql")
		storagePath    = fs.String("storage-path", ":memory:", "Storage path (for sqlite: file path or :memory:)")
		storageHost    = fs.String("storage-host", os.Getenv("AUL_STORAGE_HOST"), "MySQL host (default: localhost)")
		storagePort    = fs.Int("storage-port", envInt("AUL_STORAGE_PORT", 0), "MySQL port (default: 3306)")
		storageDB      = fs.String("storage-database", os.Getenv("AUL_STORAGE_DATABASE"), "MySQL database name")
		storageUser    = fs.String("storage-user", os.Getenv("AUL_STORAGE_USER"), "MySQL username")
		storagePass    = fs.String("storage-password", os.Getenv("AUL_STORAGE_PASSWORD"), "MySQL password (env: AUL_STORAGE_PASSWORD)")
		storageDSN     = fs.String("storage-dsn", os.Getenv("AUL_STORAGE_DSN"), "Full go-sql-driver DSN; overrides host/port/user/password/database")
		storageMaxOpen = fs.Int("storage-max-open-conns", envInt("AUL_STORAGE_MAX_OPEN_CONNS", 0), "Max open DB connections (0 = backend default)")
		storageMaxIdle = fs.Int("storage-max-idle-conns", envInt("AUL_STORAGE_MAX_IDLE_CONNS", 0), "Max idle DB connections (0 = backend default)")

		// Logging
		logLevel            = fs.String("log-level", "info", "Log level (debug, info, warn, error)")
		logFormat           = fs.String("log-format", "text", "Log format (text, json)")
		logQueries          = fs.Bool("log-queries", false, "Log all SQL queries received")
		logQueriesRewritten = fs.Bool("log-queries-rewritten", false, "Log queries after rewriting (before backend execution)")

		// Help and version
		showHelp     = fs.Bool("h", false, "Show help")
		showHelpL    = fs.Bool("help", false, "Show help")
		showVersion  = fs.Bool("v", false, "Show version")
		showVersionL = fs.Bool("version", false, "Show version")
		noBanner     = fs.Bool("no-banner", false, "Suppress startup banner")
	)

	fs.Usage = func() {
		printUsage(stderr)
	}

	if err := fs.Parse(args); err != nil {
		return 2
	}

	// Coalesce short and long flags
	if *configFileL != "" {
		*configFile = *configFileL
	}
	if *procDirL != "./procedures" {
		*procDir = *procDirL
	}
	if *watchFilesL {
		*watchFiles = true
	}
	if *showHelpL {
		*showHelp = true
	}
	if *showVersionL {
		*showVersion = true
	}

	if *showHelp {
		printUsage(stdout)
		return 0
	}

	if *showVersion {
		fmt.Fprintln(stdout, version.Full())
		return 0
	}

	// Track which flags were explicitly set so config-file values do not
	// override command-line options.
	setFlags := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })
	flagWasSet := func(names ...string) bool {
		for _, n := range names {
			if setFlags[n] {
				return true
			}
		}
		return false
	}

	// Build configuration
	cfg := server.DefaultConfig()
	cfg.Version = version.Version

	// applyFlags copies flag values into cfg. In explicit mode only flags that
	// were actually provided on the command line are applied.
	applyFlags := func(c *server.Config, explicit bool) {
		want := func(names ...string) bool {
			return !explicit || flagWasSet(names...)
		}

		if want("d", "proc-dir") {
			c.ProcedureDir = *procDir
		}
		if want("w", "watch") {
			c.WatchChanges = *watchFiles
		}
		if want("dialect") {
			c.DefaultDialect = *dialect
		}
		if want("jit") {
			c.JITEnabled = *jitEnabled
		}
		if want("jit-threshold") {
			c.JITThreshold = *jitThreshold
		}
		if want("max-conns") {
			c.MaxConcurrency = *maxConns
		}
		if want("exec-timeout") {
			c.ExecTimeout = *execTimeout
		}
		if want("log-level") {
			c.LogLevel = *logLevel
		}
		if want("log-format") {
			c.LogFormat = *logFormat
		}
		if want("log-queries") {
			c.LogQueries = *logQueries
		}
		if want("log-queries-rewritten") {
			c.LogQueriesRewritten = *logQueriesRewritten
		}

		if want("storage") {
			c.StorageConfig.Type = *storageType
		}
		if c.StorageConfig.Options == nil {
			c.StorageConfig.Options = make(map[string]string)
		}
		if want("storage-path") {
			c.StorageConfig.Options["path"] = *storagePath
		}
		if want("storage-host") {
			c.StorageConfig.Host = *storageHost
		}
		if want("storage-port") {
			c.StorageConfig.Port = *storagePort
		}
		if want("storage-database") {
			c.StorageConfig.Database = *storageDB
		}
		if want("storage-user") {
			c.StorageConfig.Username = *storageUser
		}
		if want("storage-password") {
			c.StorageConfig.Password = *storagePass
		}
		if want("storage-dsn") && *storageDSN != "" {
			c.StorageConfig.Options["dsn"] = *storageDSN
		}
		if want("storage-max-open-conns") && *storageMaxOpen > 0 {
			c.StorageConfig.MaxOpenConns = *storageMaxOpen
		}
		if want("storage-max-idle-conns") && *storageMaxIdle > 0 {
			c.StorageConfig.MaxIdleConns = *storageMaxIdle
		}

		addListener := func(name string, proto protocol.ProtocolType, port int, shouldAdd bool) {
			if !shouldAdd || port <= 0 {
				return
			}
			for i := range c.Listeners {
				if c.Listeners[i].Protocol == proto {
					c.Listeners[i].Port = port
					return
				}
			}
			c.Listeners = append(c.Listeners, protocol.ListenerConfig{
				Name:     name,
				Protocol: proto,
				Port:     port,
			})
		}

		if !explicit {
			addListener("http", protocol.ProtocolHTTP, *httpPort, true)
		} else if flagWasSet("http-port") {
			addListener("http", protocol.ProtocolHTTP, *httpPort, true)
		} else {
			hasHTTP := false
			for _, l := range c.Listeners {
				if l.Protocol == protocol.ProtocolHTTP {
					hasHTTP = true
					break
				}
			}
			if !hasHTTP {
				addListener("http", protocol.ProtocolHTTP, 8080, true)
			}
		}
		addListener("tds", protocol.ProtocolTDS, *tdsPort, !explicit || flagWasSet("tds-port"))
		addListener("postgres", protocol.ProtocolPostgres, *postgresPort, !explicit || flagWasSet("pg-port"))
		addListener("mysql", protocol.ProtocolMySQL, *mysqlPort, !explicit || flagWasSet("mysql-port"))
		addListener("grpc", protocol.ProtocolGRPC, *grpcPort, !explicit || flagWasSet("grpc-port"))
	}

	// Defaults from flags and environment.
	applyFlags(&cfg, false)

	// Config file values override defaults; explicit CLI flags override both.
	if *configFile != "" {
		if err := loadConfigFile(*configFile, &cfg); err != nil {
			fmt.Fprintf(stderr, "error loading config: %v\n", err)
			return 1
		}
		applyFlags(&cfg, true)
	}

	// Create server
	srv, err := server.New(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "error creating server: %v\n", err)
		return 1
	}

	logger := srv.Logger()

	// Start server
	if err := srv.Start(); err != nil {
		fmt.Fprintf(stderr, "error starting server: %v\n", err)
		return 1
	}

	// Print startup banner to stdout for visibility
	if !*noBanner {
		fmt.Fprint(stdout, `
      ,___,
     (O,O )
     /)___)
      "--"
`)
	}
	fmt.Fprintf(stdout, "aul server started (version %s)\n", version.Version)
	if cfg.StorageConfig.Type == "mysql" {
		host := cfg.StorageConfig.Host
		if host == "" {
			host = "localhost"
		}
		fmt.Fprintf(stdout, "  Storage: mysql (%s/%s)\n", host, cfg.StorageConfig.Database)
	} else {
		path := cfg.StorageConfig.Options["path"]
		if path == "" {
			path = ":memory:"
		}
		fmt.Fprintf(stdout, "  Storage: %s (%s)\n", cfg.StorageConfig.Type, path)
	}
	fmt.Fprintf(stdout, "  Procedures loaded: %d\n", srv.Registry().Count())
	fmt.Fprintf(stdout, "  JIT enabled: %v (threshold: %d)\n", cfg.JITEnabled, cfg.JITThreshold)
	for _, l := range cfg.Listeners {
		fmt.Fprintf(stdout, "  Listening: %s on port %d\n", l.Protocol, l.Port)
	}

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	sig := <-sigCh
	logger.System().Info("shutdown signal received", "signal", sig.String())
	fmt.Fprintln(stdout, "\nShutting down...")

	// Graceful shutdown
	if err := srv.Stop(); err != nil {
		fmt.Fprintf(stderr, "error stopping server: %v\n", err)
		return 1
	}

	fmt.Fprintln(stdout, "Server stopped")
	return 0
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, `aul - Multi-protocol database server with JIT-compiled stored procedures

Usage:
  aul [options]

Server Options:
  -c, --config <file>      Configuration file path
  -d, --proc-dir <path>    Directory containing stored procedures (default: ./procedures)
  -w, --watch              Watch for file changes and hot-reload

Protocol Listeners:
  --tds-port <port>        TDS protocol port (SQL Server compatible, 0 = disabled)
  --pg-port <port>         PostgreSQL wire protocol port (0 = disabled)
  --mysql-port <port>      MySQL wire protocol port (0 = disabled)
  --http-port <port>       HTTP REST API port (default: 8080, 0 = disabled)
  --grpc-port <port>       gRPC port (0 = disabled)

Runtime Options:
  --dialect <name>         Default SQL dialect: tsql, postgres, mysql (default: tsql)
  --jit                    Enable JIT compilation (default: true)
  --jit-threshold <n>      Execution count before JIT compilation (default: 100)
  --max-conns <n>          Maximum concurrent connections (default: 1000)
  --exec-timeout <dur>     Default execution timeout (default: 30s)

Storage Options:
  --storage <type>         Storage backend: memory, sqlite, mysql (default: sqlite)
  --storage-path <path>    Storage path for sqlite (default: :memory:)
  --storage-host <host>    MySQL host (env: AUL_STORAGE_HOST, default: localhost)
  --storage-port <port>    MySQL port (env: AUL_STORAGE_PORT, default: 3306)
  --storage-database <db>  MySQL database (env: AUL_STORAGE_DATABASE)
  --storage-user <user>    MySQL username (env: AUL_STORAGE_USER)
  --storage-password <pw>  MySQL password (env: AUL_STORAGE_PASSWORD)
  --storage-dsn <dsn>      Full MySQL DSN, overrides the fields above
                           (env: AUL_STORAGE_DSN)
  --storage-max-open-conns <n>  Max open DB connections (env: AUL_STORAGE_MAX_OPEN_CONNS)
  --storage-max-idle-conns <n>  Max idle DB connections (env: AUL_STORAGE_MAX_IDLE_CONNS)

Logging:
  --log-level <level>      Log level: debug, info, warn, error (default: info)
  --log-format <format>    Log format: text, json (default: text)
  --log-queries            Log all SQL queries received
  --log-queries-rewritten  Log queries after rewriting (before backend execution)

General:
  -h, --help               Show help
  -v, --version            Show version
  --no-banner              Suppress startup banner

Examples:
  # Start with HTTP API only
  aul --http-port 8080

  # Start with TDS protocol (SQL Server compatible)
  aul --tds-port 1433

  # Start with multiple protocols
  aul --tds-port 1433 --pg-port 5432 --http-port 8080

  # Disable JIT compilation
  aul --jit=false

  # Watch for procedure file changes
  aul -w -d ./my_procedures

  # Use configuration file
  aul -c /etc/aul/config.yaml

Architecture:
  aul loads stored procedures from SQL files, executes them using tgpiler's
  runtime interpreter, and automatically JIT-compiles frequently-used
  procedures for optimised performance.

  Supported protocols allow connections from:
  - SQL Server clients (TDS)
  - PostgreSQL clients (pg wire protocol)
  - MySQL clients (MySQL protocol)
  - HTTP clients (REST API)
  - gRPC clients

Exit Codes:
  0  Success
  1  Runtime error
  2  CLI usage error
`)
}

// envInt returns the integer value of an environment variable, or def when the
// variable is unset or invalid.
func envInt(name string, def int) int {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}
