package server

import (
	"fmt"
	"log"
	"net"

	"redis-clone/internal/commands"
	"redis-clone/internal/config"
	"redis-clone/internal/replication"
	"redis-clone/internal/storage"
)

// Server represents the Redis clone server
type Server struct {
	config         *config.Config
	store          storage.Store
	commandHandler *commands.Handler
	listener       net.Listener
	replicationMgr *replication.MasterManager
}

// NewServer creates a new server instance
func NewServer(cfg *config.Config, store storage.Store) *Server {
	var replMgr *replication.MasterManager
	if !cfg.IsReplica {
		replMgr = replication.NewMasterManager(cfg)
	}

	commandHandler := commands.NewHandler(store, cfg, replMgr)

	return &Server{
		config:         cfg,
		store:          store,
		commandHandler: commandHandler,
		replicationMgr: replMgr,
	}
}

// Start starts the server and begins listening for connections
func (s *Server) Start() error {
	var err error
	s.listener, err = net.Listen("tcp", s.config.Address())
	if err != nil {
		return fmt.Errorf("failed to bind to %s: %v", s.config.Address(), err)
	}

	log.Printf("Redis clone server started on %s", s.config.Address())

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			log.Printf("Error accepting connection: %v", err)
			continue
		}

		log.Printf("New connection from %s", conn.RemoteAddr())
		go s.handleConnection(conn)
	}
}

// Stop gracefully stops the server
func (s *Server) Stop() error {
	if s.listener != nil {
		return s.listener.Close()
	}
	return nil
}

// handleConnection handles a single client connection
func (s *Server) handleConnection(conn net.Conn) {
	clientHandler := NewClientHandler(conn, s.commandHandler)
	clientHandler.Handle()
}

// GetReplicationManager returns the replication manager (for testing)
func (s *Server) GetReplicationManager() *replication.MasterManager {
	return s.replicationMgr
}
