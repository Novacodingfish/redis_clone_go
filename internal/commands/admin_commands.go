package commands

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"redis-clone/internal/protocol"
)

// handlePing handles the PING command
func (h *Handler) handlePing(args []string) string {
	if len(args) == 1 {
		return protocol.PONG()
	}
	if len(args) == 2 {
		return protocol.BulkString(args[1])
	}
	return protocol.Error("ERR wrong number of arguments for 'ping' command")
}

// handleEcho handles the ECHO command
func (h *Handler) handleEcho(args []string) string {
	if len(args) != 2 {
		return protocol.Error("ERR wrong number of arguments for 'echo' command")
	}
	return protocol.BulkString(args[1])
}

// handleInfo handles the INFO command
func (h *Handler) handleInfo(args []string) string {
	if len(args) == 1 || (len(args) >= 2 && strings.ToUpper(args[1]) == "REPLICATION") {
		var role string
		if h.config.IsReplica {
			role = "slave"
		} else {
			role = "master"
		}

		replicationInfo := fmt.Sprintf("role:%s\r\nmaster_replid:%s\r\nmaster_repl_offset:%d",
			role, h.config.MasterReplID, h.config.MasterReplOffset)

		return protocol.BulkString(replicationInfo)
	}

	return protocol.Error("ERR unknown INFO section")
}

// handleConfig handles the CONFIG command
func (h *Handler) handleConfig(args []string) string {
	if len(args) >= 3 && strings.ToUpper(args[1]) == "GET" {
		param := strings.ToLower(args[2])

		switch param {
		case "dir":
			return protocol.Array([]string{
				protocol.BulkString("dir"),
				protocol.BulkString(h.config.Dir),
			})
		case "dbfilename":
			return protocol.Array([]string{
				protocol.BulkString("dbfilename"),
				protocol.BulkString(h.config.DBFilename),
			})
		default:
			return protocol.EmptyArray()
		}
	}

	return protocol.Error("ERR unknown CONFIG subcommand")
}

// handleReplConf handles the REPLCONF command
func (h *Handler) handleReplConf(args []string) string {
	if len(args) >= 3 && strings.ToUpper(args[1]) == "ACK" {
		// This is an ACK response from a replica
		if h.replicationMgr != nil {
			h.replicationMgr.HandleReplicaACK()
		}
		return "" // Don't send response for ACK
	}

	return protocol.OK()
}

// handlePSync handles the PSYNC command
func (h *Handler) handlePSync(args []string, conn net.Conn) string {
	if h.replicationMgr != nil {
		return h.replicationMgr.HandlePSync(conn)
	}

	return protocol.Error("ERR not configured as master")
}

// handleWait handles the WAIT command
func (h *Handler) handleWait(args []string, conn net.Conn) string {
	if len(args) < 3 {
		return protocol.Error("ERR wrong number of arguments for 'wait' command")
	}

	numReplicas, err1 := strconv.Atoi(args[1])
	timeoutMs, err2 := strconv.Atoi(args[2])

	if err1 != nil || err2 != nil || numReplicas < 0 || timeoutMs < 0 {
		return protocol.Error("ERR invalid arguments for WAIT command")
	}

	if h.replicationMgr == nil {
		return protocol.Integer(0)
	}

	timeout := time.Duration(timeoutMs) * time.Millisecond
	ackCount := h.replicationMgr.WaitForReplicas(numReplicas, timeout)

	return protocol.Integer(int64(ackCount))
}
