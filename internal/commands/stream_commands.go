package commands

import (
	"net"
	"strconv"
	"strings"

	"redis-clone/internal/protocol"
	"redis-clone/internal/storage"
)

// handleXAdd handles the XADD command
func (h *Handler) handleXAdd(args []string) string {
	if len(args) < 5 || (len(args)-3)%2 != 0 {
		return protocol.Error("ERR wrong number of arguments for 'XADD'")
	}

	key := args[1]
	id := args[2]
	fieldValues := args[3:]

	// Check for wrong type
	keyType := h.store.Type(key)
	if keyType == "string" || keyType == "list" {
		return protocol.Error("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	// Build fields map
	fields := make(map[string]string)
	for i := 0; i < len(fieldValues); i += 2 {
		fields[fieldValues[i]] = fieldValues[i+1]
	}

	// Add to stream
	newID, err := h.store.XAdd(key, id, fields)
	if err != nil {
		return protocol.Error("ERR " + err.Error())
	}

	// Notify blocked XREAD clients
	h.blockingManager.NotifyXRead(key, newID)

	return protocol.BulkString(newID)
}

// handleXRange handles the XRANGE command
func (h *Handler) handleXRange(args []string) string {
	if len(args) < 4 {
		return protocol.Error("ERR wrong number of arguments for 'xrange' command")
	}

	key := args[1]
	startID := args[2]
	endID := args[3]

	entries := h.store.XRange(key, startID, endID)
	return h.formatStreamEntries(entries)
}

// handleXRead handles the XREAD command
func (h *Handler) handleXRead(args []string, conn net.Conn) string {
	if len(args) < 4 {
		return protocol.Error("ERR wrong number of arguments for 'xread'")
	}

	var blockTimeout float64
	var keys, ids []string
	i := 1

	// Parse BLOCK option
	if strings.ToUpper(args[i]) == "BLOCK" {
		if i+1 >= len(args) {
			return protocol.Error("ERR syntax error")
		}

		ms, err := strconv.Atoi(args[i+1])
		if err != nil {
			return protocol.Error("ERR invalid BLOCK timeout")
		}
		blockTimeout = float64(ms) / 1000.0
		i += 2
	}

	// Parse STREAMS
	if i >= len(args) || strings.ToUpper(args[i]) != "STREAMS" {
		return protocol.Error("ERR syntax error")
	}
	i++

	if (len(args)-i)%2 != 0 {
		return protocol.Error("ERR syntax error")
	}

	half := (len(args) - i) / 2
	keys = args[i : i+half]
	rawIDs := args[i+half:]

	// Resolve $ IDs
	ids = make([]string, len(rawIDs))
	for j, id := range rawIDs {
		if id == "$" {
			// Get last entry ID or 0-0 if stream is empty
			entries := h.store.XRange(keys[j], "-", "+")
			if len(entries) > 0 {
				ids[j] = entries[len(entries)-1].ID
			} else {
				ids[j] = "0-0"
			}
		} else {
			ids[j] = id
		}
	}

	// Try immediate read
	result := h.store.XRead(keys, ids)
	if len(result) > 0 {
		return h.formatXReadResult(result, keys)
	}

	// Block if specified and no immediate data
	if blockTimeout >= 0 {
		// This is a simplified blocking implementation
		// In a full implementation, you'd need a proper blocking manager for XREAD
		return protocol.BulkString("") // Timeout
	}

	return protocol.EmptyArray()
}

// formatStreamEntries formats stream entries for RESP response
func (h *Handler) formatStreamEntries(entries []storage.StreamEntry) string {
	elements := make([]string, len(entries))

	for i, entry := range entries {
		// Each entry is [ID, [field1, value1, field2, value2, ...]]
		fieldElements := make([]string, 0, len(entry.Fields)*2)
		for field, value := range entry.Fields {
			fieldElements = append(fieldElements, protocol.BulkString(field))
			fieldElements = append(fieldElements, protocol.BulkString(value))
		}

		entryArray := []string{
			protocol.BulkString(entry.ID),
			protocol.Array(fieldElements),
		}
		elements[i] = protocol.Array(entryArray)
	}

	return protocol.Array(elements)
}

// formatXReadResult formats XREAD result for RESP response
func (h *Handler) formatXReadResult(result map[string][]storage.StreamEntry, keys []string) string {
	var streamElements []string

	// Maintain order of requested keys
	for _, key := range keys {
		if entries, exists := result[key]; exists && len(entries) > 0 {
			streamArray := []string{
				protocol.BulkString(key),
				h.formatStreamEntries(entries),
			}
			streamElements = append(streamElements, protocol.Array(streamArray))
		}
	}

	if len(streamElements) == 0 {
		return protocol.EmptyArray()
	}

	return protocol.Array(streamElements)
}
