package commands

import (
	"net"

	"redis-clone/internal/protocol"
)

// handleMulti handles the MULTI command
func (h *Handler) handleMulti() string {
	h.inTransaction = true
	h.queuedCommands = make([][]string, 0)
	return protocol.OK()
}

// handleExec handles the EXEC command
func (h *Handler) handleExec(conn net.Conn) string {
	if !h.inTransaction {
		return protocol.Error("ERR EXEC without MULTI")
	}

	h.inTransaction = false

	// Execute all queued commands
	responses := make([]string, len(h.queuedCommands))
	for i, qcmd := range h.queuedCommands {
		responses[i] = h.ExecuteQueuedCommand(qcmd, conn)
	}

	h.queuedCommands = nil
	return protocol.Array(responses)
}

// handleDiscard handles the DISCARD command
func (h *Handler) handleDiscard() string {
	if !h.inTransaction {
		return protocol.Error("ERR DISCARD without MULTI")
	}

	h.inTransaction = false
	h.queuedCommands = nil
	return protocol.OK()
}
