package commands

import (
	"strconv"
	"strings"
	"time"

	"redis-clone/internal/protocol"
)

// handleGet handles the GET command
func (h *Handler) handleGet(args []string) string {
	if len(args) < 2 {
		return protocol.Error("ERR wrong number of arguments for 'get' command")
	}

	key := args[1]
	value, exists := h.store.Get(key)
	if !exists {
		return protocol.BulkString("")
	}

	return protocol.BulkString(value)
}

// handleSet handles the SET command
func (h *Handler) handleSet(args []string) string {
	if len(args) < 3 {
		return protocol.Error("ERR wrong number of arguments for 'set' command")
	}

	key := args[1]
	value := args[2]
	var expiration time.Time

	// Parse options
	for i := 3; i < len(args); i += 2 {
		if i+1 >= len(args) {
			return protocol.Error("ERR syntax error")
		}

		option := strings.ToUpper(args[i])
		switch option {
		case "PX":
			ms, err := strconv.Atoi(args[i+1])
			if err != nil {
				return protocol.Error("ERR value is not an integer or out of range")
			}
			expiration = time.Now().Add(time.Duration(ms) * time.Millisecond)
		case "EX":
			sec, err := strconv.Atoi(args[i+1])
			if err != nil {
				return protocol.Error("ERR value is not an integer or out of range")
			}
			expiration = time.Now().Add(time.Duration(sec) * time.Second)
		default:
			return protocol.Error("ERR syntax error")
		}
	}

	h.store.Set(key, value, expiration)
	return protocol.OK()
}

// handleIncr handles the INCR command
func (h *Handler) handleIncr(args []string) string {
	if len(args) < 2 {
		return protocol.Error("ERR wrong number of arguments for 'incr' command")
	}

	key := args[1]
	newValue, err := h.store.Incr(key)
	if err != nil {
		return protocol.Error("ERR " + err.Error())
	}

	return protocol.Integer(newValue)
}

// handleKeys handles the KEYS command
func (h *Handler) handleKeys(args []string) string {
	if len(args) < 2 {
		return protocol.Error("ERR wrong number of arguments for 'keys' command")
	}

	pattern := args[1]
	keys := h.store.Keys(pattern)
	return protocol.ArrayOfBulkStrings(keys)
}

// handleType handles the TYPE command
func (h *Handler) handleType(args []string) string {
	if len(args) != 2 {
		return protocol.Error("ERR wrong number of arguments for 'type' command")
	}

	key := args[1]
	keyType := h.store.Type(key)
	return protocol.SimpleString(keyType)
}
