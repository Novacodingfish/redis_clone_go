package commands

import (
	"net"
	"strconv"

	"redis-clone/internal/protocol"
)

// handleRPush handles the RPUSH command
func (h *Handler) handleRPush(args []string, conn net.Conn) string {
	if len(args) < 3 {
		return protocol.Error("ERR wrong number of arguments for 'rpush' command")
	}

	key := args[1]
	values := args[2:]

	// Check for wrong type
	if h.store.Type(key) == "string" || h.store.Type(key) == "stream" {
		return protocol.Error("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	length := h.store.RPush(key, values...)

	// Notify blocked BLPOP clients
	h.blockingManager.NotifyBLPop(key)

	return protocol.Integer(length)
}

// handleLPush handles the LPUSH command
func (h *Handler) handleLPush(args []string) string {
	if len(args) < 3 {
		return protocol.Error("ERR wrong number of arguments for 'lpush' command")
	}

	key := args[1]
	values := args[2:]

	// Check for wrong type
	if h.store.Type(key) == "string" || h.store.Type(key) == "stream" {
		return protocol.Error("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	length := h.store.LPush(key, values...)
	return protocol.Integer(length)
}

// handleLPop handles the LPOP command
func (h *Handler) handleLPop(args []string) string {
	if len(args) < 2 {
		return protocol.Error("ERR wrong number of arguments for 'lpop' command")
	}

	key := args[1]
	count := 1

	if len(args) == 3 {
		var err error
		count, err = strconv.Atoi(args[2])
		if err != nil || count <= 0 {
			return protocol.Error("ERR value is not an integer or out of range")
		}
	}

	values := h.store.LPop(key, count)
	if values == nil {
		if len(args) == 3 {
			return protocol.EmptyArray()
		}
		return protocol.BulkString("")
	}

	if count == 1 && len(args) == 2 {
		return protocol.BulkString(values[0])
	}

	return protocol.ArrayOfBulkStrings(values)
}

// handleLRange handles the LRANGE command
func (h *Handler) handleLRange(args []string) string {
	if len(args) < 4 {
		return protocol.Error("ERR wrong number of arguments for 'lrange' command")
	}

	key := args[1]
	start, err1 := strconv.Atoi(args[2])
	stop, err2 := strconv.Atoi(args[3])

	if err1 != nil || err2 != nil {
		return protocol.EmptyArray()
	}

	values := h.store.LRange(key, start, stop)
	return protocol.ArrayOfBulkStrings(values)
}

// handleLLen handles the LLEN command
func (h *Handler) handleLLen(args []string) string {
	if len(args) < 2 {
		return protocol.Error("ERR wrong number of arguments for 'llen' command")
	}

	key := args[1]
	length := h.store.LLen(key)
	return protocol.Integer(length)
}

// handleBLPop handles the BLPOP command
func (h *Handler) handleBLPop(args []string, conn net.Conn) string {
	if len(args) < 3 {
		return protocol.Error("ERR wrong number of arguments for 'blpop' command")
	}

	keys := args[1 : len(args)-1]
	timeoutArg := args[len(args)-1]

	timeoutSec, err := strconv.ParseFloat(timeoutArg, 64)
	if err != nil {
		return protocol.Error("ERR timeout is not a valid float or out of range")
	}

	// Check for wrong types
	for _, key := range keys {
		keyType := h.store.Type(key)
		if keyType == "string" || keyType == "stream" {
			return protocol.Error("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
	}

	// Try immediate pop
	for _, key := range keys {
		if h.store.LLen(key) > 0 {
			values := h.store.LPop(key, 1)
			if len(values) > 0 {
				return protocol.Array([]string{
					protocol.BulkString(key),
					protocol.BulkString(values[0]),
				})
			}
		}
	}

	// Block if no immediate result
	result := h.blockingManager.BlockForBLPop(keys, timeoutSec, conn)
	if result == nil {
		return protocol.BulkString("") // timeout
	}

	return protocol.Array([]string{
		protocol.BulkString(result[0]),
		protocol.BulkString(result[1]),
	})
}
