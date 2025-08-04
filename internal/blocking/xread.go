package blocking

import (
	"net"
	"strconv"
	"strings"
)

// XReadRequest represents a blocked XREAD request
type XReadRequest struct {
	Conn    net.Conn
	Keys    []string
	IDs     []string
	Timeout float64
	Result  chan map[string][]StreamEntry
}

// StreamEntry represents a stream entry for blocking operations
type StreamEntry struct {
	ID     string
	Fields map[string]string
}

// NotifyXRead notifies blocked XREAD clients when new data is available
func (m *Manager) NotifyXRead(key, newID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// This is a simplified implementation
	// In a full implementation, you'd maintain XREAD blocked requests
	// and check if the new entry satisfies any of them

	// For now, we'll just log that a notification would be sent
	// A complete implementation would:
	// 1. Check all blocked XREAD requests
	// 2. See if any are waiting for this key
	// 3. Compare the new ID with their requested start IDs
	// 4. Send results if the new ID is greater than their start ID
}

// parseEntryID parses a stream entry ID into timestamp and sequence parts
func parseEntryID(id string) (int64, int64, error) {
	parts := strings.Split(id, "-")
	if len(parts) != 2 {
		return 0, 0, nil // Invalid format
	}

	ms, err1 := strconv.ParseInt(parts[0], 10, 64)
	seq, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, nil // Invalid numbers
	}

	return ms, seq, nil
}

// isIDGreater checks if id1 > id2
func isIDGreater(id1, id2 string) bool {
	t1, s1, err1 := parseEntryID(id1)
	t2, s2, err2 := parseEntryID(id2)

	if err1 != nil || err2 != nil {
		return false
	}

	return t1 > t2 || (t1 == t2 && s1 > s2)
}
