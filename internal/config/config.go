package config

import (
	"fmt"
	"time"
)

// Config holds all configuration for the Redis clone server
type Config struct {
	// Server configuration
	Port int
	Host string

	// Replication configuration
	IsReplica        bool
	MasterHost       string
	MasterPort       string
	MasterReplID     string
	MasterReplOffset int64

	// Storage configuration
	Dir        string
	DBFilename string

	// Connection limits and timeouts
	MaxConnections int
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
}

// NewDefaultConfig returns a configuration with sensible defaults
func NewDefaultConfig() *Config {
	return &Config{
		Port:             6379,
		Host:             "0.0.0.0",
		Dir:              "/tmp/redis-data",
		DBFilename:       "dump.rdb",
		MasterReplID:     "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb",
		MasterReplOffset: 0,
		MaxConnections:   1000,
		ReadTimeout:      30 * time.Second,
		WriteTimeout:     30 * time.Second,
	}
}

// Address returns the full address string for the server
func (c *Config) Address() string {
	return fmt.Sprintf("%s:%d", c.Host, c.Port)
}
