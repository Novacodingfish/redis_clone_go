package commands

import (
	"net"
	"strings"

	"redis-clone/internal/blocking"
	"redis-clone/internal/config"
	"redis-clone/internal/protocol"
	"redis-clone/internal/replication"
	"redis-clone/internal/storage"
)

// Handler handles Redis commands
type Handler struct {
	store           storage.Store
	config          *config.Config
	replicationMgr  *replication.MasterManager
	blockingManager *blocking.Manager

	// Transaction state
	inTransaction  bool
	queuedCommands [][]string
}

// NewHandler creates a new command handler
func NewHandler(store storage.Store, cfg *config.Config, replMgr *replication.MasterManager) *Handler {
	return &Handler{
		store:           store,
		config:          cfg,
		replicationMgr:  replMgr,
		blockingManager: blocking.NewManager(store),
		queuedCommands:  make([][]string, 0),
	}
}

// HandleCommand processes a Redis command and returns the response
func (h *Handler) HandleCommand(args []string, conn net.Conn) string {
	if len(args) == 0 {
		return protocol.Error("ERR empty command")
	}

	cmd := strings.ToUpper(args[0])

	// Handle transaction commands first
	if h.inTransaction && cmd != "MULTI" && cmd != "EXEC" && cmd != "DISCARD" {
		h.queuedCommands = append(h.queuedCommands, args)
		return protocol.QUEUED()
	}

	switch cmd {
	// String commands
	case "GET":
		return h.handleGet(args)
	case "SET":
		response := h.handleSet(args)
		if response == protocol.OK() {
			h.propagateCommand(args)
		}
		return response
	case "INCR":
		response := h.handleIncr(args)
		if !strings.HasPrefix(response, "-") { // If not an error
			h.propagateCommand(args)
		}
		return response

	// List commands
	case "RPUSH":
		return h.handleRPush(args, conn)
	case "LPUSH":
		return h.handleLPush(args)
	case "LPOP":
		return h.handleLPop(args)
	case "LRANGE":
		return h.handleLRange(args)
	case "LLEN":
		return h.handleLLen(args)
	case "BLPOP":
		return h.handleBLPop(args, conn)

	// Stream commands
	case "XADD":
		return h.handleXAdd(args)
	case "XRANGE":
		return h.handleXRange(args)
	case "XREAD":
		return h.handleXRead(args, conn)

	// Transaction commands
	case "MULTI":
		return h.handleMulti()
	case "EXEC":
		return h.handleExec(conn)
	case "DISCARD":
		return h.handleDiscard()

	// Admin commands
	case "PING":
		return h.handlePing(args)
	case "ECHO":
		return h.handleEcho(args)
	case "INFO":
		return h.handleInfo(args)
	case "CONFIG":
		return h.handleConfig(args)
	case "KEYS":
		return h.handleKeys(args)
	case "TYPE":
		return h.handleType(args)

	// Replication commands
	case "REPLCONF":
		return h.handleReplConf(args)
	case "PSYNC":
		return h.handlePSync(args, conn)
	case "WAIT":
		return h.handleWait(args, conn)

	default:
		return protocol.Error("ERR unknown command '" + cmd + "'")
	}
}

// propagateCommand sends write commands to replicas
func (h *Handler) propagateCommand(args []string) {
	if h.replicationMgr != nil {
		h.replicationMgr.PropagateCommand(args)
	}
}

// ExecuteQueuedCommand executes a single command from a transaction
func (h *Handler) ExecuteQueuedCommand(args []string, conn net.Conn) string {
	if len(args) == 0 {
		return protocol.Error("ERR empty command")
	}

	cmd := strings.ToUpper(args[0])

	switch cmd {
	case "SET":
		response := h.handleSet(args)
		if response == protocol.OK() {
			h.propagateCommand(args)
		}
		return response
	case "GET":
		return h.handleGet(args)
	case "INCR":
		response := h.handleIncr(args)
		if !strings.HasPrefix(response, "-") {
			h.propagateCommand(args)
		}
		return response
	default:
		return protocol.Error("ERR unknown command")
	}
}
