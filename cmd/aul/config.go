package main

import (
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/ha1tch/aul/pkg/protocol"
	"github.com/ha1tch/aul/pkg/server"
)

// fileConfig is the YAML/JSON configuration file schema.
//
// Environment variables in values are expanded with ${NAME} syntax.
type fileConfig struct {
	Server struct {
		Name         string `yaml:"name"`
		ProcDir      string `yaml:"proc_dir"`
		WatchChanges bool   `yaml:"watch_changes"`
	} `yaml:"server"`

	Listeners []struct {
		Protocol string `yaml:"protocol"`
		Host     string `yaml:"host"`
		Port     int    `yaml:"port"`
		TLS      struct {
			Enabled  bool   `yaml:"enabled"`
			CertFile string `yaml:"cert_file"`
			KeyFile  string `yaml:"key_file"`
		} `yaml:"tls"`
	} `yaml:"listeners"`

	Runtime struct {
		Dialect        string `yaml:"dialect"`
		JITEnabled     *bool  `yaml:"jit_enabled"`
		JITThreshold   int    `yaml:"jit_threshold"`
		MaxConcurrency int    `yaml:"max_concurrency"`
		ExecTimeout    string `yaml:"exec_timeout"`
	} `yaml:"runtime"`

	Storage struct {
		Type         string `yaml:"type"`
		Path         string `yaml:"path"`
		Host         string `yaml:"host"`
		Port         int    `yaml:"port"`
		Database     string `yaml:"database"`
		Username     string `yaml:"username"`
		Password     string `yaml:"password"`
		DSN          string `yaml:"dsn"`
		MaxOpenConns int    `yaml:"max_open_conns"`
		MaxIdleConns int    `yaml:"max_idle_conns"`
	} `yaml:"storage"`

	Logging struct {
		Level            string `yaml:"level"`
		Format           string `yaml:"format"`
		Queries          *bool  `yaml:"queries"`
		QueriesRewritten *bool  `yaml:"queries_rewritten"`
	} `yaml:"logging"`
}

// loadConfigFile loads a YAML or JSON configuration file into cfg. Values use
// ${ENV} expansion. Unknown keys are ignored by yaml.v3.
func loadConfigFile(path string, cfg *server.Config) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading %s: %w", path, err)
	}

	expanded := os.ExpandEnv(string(data))

	var fc fileConfig
	if err := yaml.Unmarshal([]byte(expanded), &fc); err != nil {
		return fmt.Errorf("parsing %s: %w", path, err)
	}

	if fc.Server.Name != "" {
		cfg.Name = fc.Server.Name
	}
	if fc.Server.ProcDir != "" {
		cfg.ProcedureDir = fc.Server.ProcDir
	}
	if fc.Server.WatchChanges {
		cfg.WatchChanges = true
	}

	if fc.Runtime.Dialect != "" {
		cfg.DefaultDialect = fc.Runtime.Dialect
	}
	if fc.Runtime.JITEnabled != nil {
		cfg.JITEnabled = *fc.Runtime.JITEnabled
	}
	if fc.Runtime.JITThreshold > 0 {
		cfg.JITThreshold = fc.Runtime.JITThreshold
	}
	if fc.Runtime.MaxConcurrency > 0 {
		cfg.MaxConcurrency = fc.Runtime.MaxConcurrency
	}
	if fc.Runtime.ExecTimeout != "" {
		d, err := time.ParseDuration(fc.Runtime.ExecTimeout)
		if err != nil {
			return fmt.Errorf("runtime.exec_timeout: %w", err)
		}
		cfg.ExecTimeout = d
	}

	if cfg.StorageConfig.Options == nil {
		cfg.StorageConfig.Options = make(map[string]string)
	}
	if fc.Storage.Type != "" {
		cfg.StorageConfig.Type = fc.Storage.Type
	}
	if fc.Storage.Path != "" {
		cfg.StorageConfig.Options["path"] = fc.Storage.Path
	}
	if fc.Storage.Host != "" {
		cfg.StorageConfig.Host = fc.Storage.Host
	}
	if fc.Storage.Port > 0 {
		cfg.StorageConfig.Port = fc.Storage.Port
	}
	if fc.Storage.Database != "" {
		cfg.StorageConfig.Database = fc.Storage.Database
	}
	if fc.Storage.Username != "" {
		cfg.StorageConfig.Username = fc.Storage.Username
	}
	if fc.Storage.Password != "" {
		cfg.StorageConfig.Password = fc.Storage.Password
	}
	if fc.Storage.DSN != "" {
		cfg.StorageConfig.Options["dsn"] = fc.Storage.DSN
	}
	if fc.Storage.MaxOpenConns > 0 {
		cfg.StorageConfig.MaxOpenConns = fc.Storage.MaxOpenConns
	}
	if fc.Storage.MaxIdleConns > 0 {
		cfg.StorageConfig.MaxIdleConns = fc.Storage.MaxIdleConns
	}

	if fc.Logging.Level != "" {
		cfg.LogLevel = fc.Logging.Level
	}
	if fc.Logging.Format != "" {
		cfg.LogFormat = fc.Logging.Format
	}
	if fc.Logging.Queries != nil {
		cfg.LogQueries = *fc.Logging.Queries
	}
	if fc.Logging.QueriesRewritten != nil {
		cfg.LogQueriesRewritten = *fc.Logging.QueriesRewritten
	}

	// A config file that declares listeners replaces the default listener set.
	if len(fc.Listeners) > 0 {
		cfg.Listeners = nil
	}

	for _, l := range fc.Listeners {
		name := strings.ToLower(strings.TrimSpace(l.Protocol))
		proto := protocol.ProtocolType(name)
		port := l.Port
		if port == 0 {
			port = proto.DefaultPort()
		}
		cfg.Listeners = append(cfg.Listeners, protocol.ListenerConfig{
			Name:        name,
			Protocol:    proto,
			Host:        l.Host,
			Port:        port,
			TLSEnabled:  l.TLS.Enabled,
			TLSCertFile: l.TLS.CertFile,
			TLSKeyFile:  l.TLS.KeyFile,
		})
	}

	return nil
}
