package main

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"

	"redis-clone/internal/config"
	"redis-clone/internal/replication"
	"redis-clone/internal/server"
	"redis-clone/internal/storage"
)

func main() {
	fmt.Println("Starting Redis Clone Server...")

	// Parse command line arguments
	cfg := parseArgs()

	// Initialize storage
	store := storage.NewMemoryStore()

	// Load RDB file if configured
	if cfg.Dir != "" && cfg.DBFilename != "" {
		storage.LoadRDBFile(store, cfg.Dir, cfg.DBFilename)
	}

	// Initialize server
	srv := server.NewServer(cfg, store)

	// Start replication if configured as replica
	if cfg.IsReplica {
		replicaManager := replication.NewReplicaManager(cfg, store)
		go replicaManager.Start()
	}

	// Start the server
	if err := srv.Start(); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
}

func parseArgs() *config.Config {
	cfg := config.NewDefaultConfig()
	args := os.Args[1:]

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--port":
			if i+1 < len(args) {
				if port, err := strconv.Atoi(args[i+1]); err == nil {
					cfg.Port = port
				}
				i++
			}
		case "--replicaof":
			if i+1 < len(args) {
				parts := strings.Fields(args[i+1])
				if len(parts) == 2 {
					cfg.IsReplica = true
					cfg.MasterHost = parts[0]
					cfg.MasterPort = parts[1]
				}
				i++
			}
		case "--dir":
			if i+1 < len(args) {
				cfg.Dir = args[i+1]
				i++
			}
		case "--dbfilename":
			if i+1 < len(args) {
				cfg.DBFilename = args[i+1]
				i++
			}
		}
	}

	return cfg
}
