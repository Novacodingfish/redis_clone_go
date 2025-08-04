package storage

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// NewMemoryStore creates a new in-memory store
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		data:    make(map[string]Entry),
		lists:   make(map[string][]string),
		streams: make(map[string][]StreamEntry),
	}
}

// String operations
func (m *MemoryStore) Set(key, value string, expiration time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = Entry{Value: value, ExpiresAt: expiration}
}

func (m *MemoryStore) Get(key string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, exists := m.data[key]
	if !exists || entry.IsExpired() {
		if exists && entry.IsExpired() {
			delete(m.data, key)
		}
		return "", false
	}
	return entry.Value, true
}

func (m *MemoryStore) Incr(key string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, exists := m.data[key]
	if !exists || entry.IsExpired() {
		m.data[key] = Entry{Value: "1", ExpiresAt: time.Time{}}
		return 1, nil
	}

	currentValue, err := strconv.ParseInt(entry.Value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("value is not an integer or out of range")
	}

	newValue := currentValue + 1
	m.data[key] = Entry{Value: strconv.FormatInt(newValue, 10), ExpiresAt: entry.ExpiresAt}
	return newValue, nil
}

func (m *MemoryStore) Del(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	_, exists := m.data[key]
	if exists {
		delete(m.data, key)
		return true
	}
	return false
}

func (m *MemoryStore) Keys(pattern string) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var keys []string
	if pattern == "*" {
		for key, entry := range m.data {
			if !entry.IsExpired() {
				keys = append(keys, key)
			}
		}
	}
	return keys
}

func (m *MemoryStore) Type(key string) string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if _, exists := m.data[key]; exists {
		return "string"
	}
	if _, exists := m.lists[key]; exists {
		return "list"
	}
	if _, exists := m.streams[key]; exists {
		return "stream"
	}
	return "none"
}

func (m *MemoryStore) Exists(key string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if entry, exists := m.data[key]; exists && !entry.IsExpired() {
		return true
	}
	if _, exists := m.lists[key]; exists {
		return true
	}
	if _, exists := m.streams[key]; exists {
		return true
	}
	return false
}

// List operations
func (m *MemoryStore) RPush(key string, values ...string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	list := m.lists[key]
	list = append(list, values...)
	m.lists[key] = list
	return int64(len(list))
}

func (m *MemoryStore) LPush(key string, values ...string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	list := m.lists[key]
	for _, val := range values {
		list = append([]string{val}, list...)
	}
	m.lists[key] = list
	return int64(len(list))
}

func (m *MemoryStore) LPop(key string, count int) []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	list, exists := m.lists[key]
	if !exists || len(list) == 0 {
		return nil
	}

	if count > len(list) {
		count = len(list)
	}

	result := make([]string, count)
	copy(result, list[:count])
	m.lists[key] = list[count:]

	return result
}

func (m *MemoryStore) LRange(key string, start, stop int) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	list, exists := m.lists[key]
	if !exists || len(list) == 0 {
		return []string{}
	}

	listLen := len(list)

	// Adjust negative indexes
	if start < 0 {
		start = listLen + start
	}
	if stop < 0 {
		stop = listLen + stop
	}

	// Clamp to valid ranges
	if start < 0 {
		start = 0
	}
	if stop >= listLen {
		stop = listLen - 1
	}
	if start > stop || start >= listLen {
		return []string{}
	}

	return list[start : stop+1]
}

func (m *MemoryStore) LLen(key string) int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if list, exists := m.lists[key]; exists {
		return int64(len(list))
	}
	return 0
}

// Stream operations
func (m *MemoryStore) XAdd(key, id string, fields map[string]string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entries := m.streams[key]

	// Generate ID if needed and validate
	generatedID, err := m.generateStreamID(id, entries)
	if err != nil {
		return "", err
	}

	// Add entry
	newEntry := StreamEntry{
		ID:     generatedID,
		Fields: fields,
	}

	m.streams[key] = append(entries, newEntry)
	return generatedID, nil
}

func (m *MemoryStore) XRange(key, start, end string) []StreamEntry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entries, exists := m.streams[key]
	if !exists {
		return []StreamEntry{}
	}

	var result []StreamEntry
	for _, entry := range entries {
		if m.isIDInRange(entry.ID, start, end) {
			result = append(result, entry)
		}
	}

	return result
}

func (m *MemoryStore) XRead(keys []string, ids []string) map[string][]StreamEntry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make(map[string][]StreamEntry)

	for i, key := range keys {
		if i >= len(ids) {
			continue
		}

		entries, exists := m.streams[key]
		if !exists {
			continue
		}

		startID := ids[i]
		var matches []StreamEntry

		for _, entry := range entries {
			if m.isIDGreater(entry.ID, startID) {
				matches = append(matches, entry)
			}
		}

		if len(matches) > 0 {
			result[key] = matches
		}
	}

	return result
}

// Utility methods
func (m *MemoryStore) GetAll() map[string]Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make(map[string]Entry)
	for k, v := range m.data {
		result[k] = v
	}
	return result
}

func (m *MemoryStore) SetEntry(key string, entry Entry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = entry
}

// Helper methods for stream operations
func (m *MemoryStore) generateStreamID(id string, entries []StreamEntry) (string, error) {
	if id == "*" {
		// Auto-generate both time and sequence
		now := time.Now().UnixMilli()
		maxSeq := m.findMaxSeqForTime(now, entries)
		if maxSeq == -1 {
			return fmt.Sprintf("%d-0", now), nil
		}
		return fmt.Sprintf("%d-%d", now, maxSeq+1), nil
	}

	parts := strings.Split(id, "-")
	if len(parts) != 2 {
		return "", fmt.Errorf("invalid stream ID format")
	}

	timePart, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || timePart < 0 {
		return "", fmt.Errorf("invalid time part in stream ID")
	}

	if parts[1] == "*" {
		// Auto-generate sequence part
		maxSeq := m.findMaxSeqForTime(timePart, entries)
		if maxSeq == -1 {
			if timePart == 0 {
				return fmt.Sprintf("%d-1", timePart), nil
			}
			return fmt.Sprintf("%d-0", timePart), nil
		}
		return fmt.Sprintf("%d-%d", timePart, maxSeq+1), nil
	}

	seqPart, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || seqPart < 0 {
		return "", fmt.Errorf("invalid sequence part in stream ID")
	}

	finalID := fmt.Sprintf("%d-%d", timePart, seqPart)

	// Validate ID constraints
	if timePart == 0 && seqPart == 0 {
		return "", fmt.Errorf("The ID specified in XADD must be greater than 0-0")
	}

	// Check if ID is greater than last entry
	if len(entries) > 0 {
		lastID := entries[len(entries)-1].ID
		if !m.isIDGreater(finalID, lastID) {
			return "", fmt.Errorf("The ID specified in XADD is equal or smaller than the target stream top item")
		}
	}

	return finalID, nil
}

func (m *MemoryStore) findMaxSeqForTime(t int64, entries []StreamEntry) int64 {
	maxSeq := int64(-1)
	for _, entry := range entries {
		parts := strings.Split(entry.ID, "-")
		if len(parts) != 2 {
			continue
		}
		et, err1 := strconv.ParseInt(parts[0], 10, 64)
		es, err2 := strconv.ParseInt(parts[1], 10, 64)
		if err1 != nil || err2 != nil {
			continue
		}
		if et == t && es > maxSeq {
			maxSeq = es
		}
	}
	return maxSeq
}

func (m *MemoryStore) isIDInRange(id, start, end string) bool {
	// Simplified range check - implement full logic as needed
	return m.isIDGreaterOrEqual(id, start) && m.isIDLessOrEqual(id, end)
}

func (m *MemoryStore) isIDGreater(id1, id2 string) bool {
	t1, s1, _ := m.parseEntryID(id1)
	t2, s2, _ := m.parseEntryID(id2)
	return t1 > t2 || (t1 == t2 && s1 > s2)
}

func (m *MemoryStore) isIDGreaterOrEqual(id1, id2 string) bool {
	t1, s1, _ := m.parseEntryID(id1)
	t2, s2, _ := m.parseEntryID(id2)
	return t1 > t2 || (t1 == t2 && s1 >= s2)
}

func (m *MemoryStore) isIDLessOrEqual(id1, id2 string) bool {
	t1, s1, _ := m.parseEntryID(id1)
	t2, s2, _ := m.parseEntryID(id2)
	return t1 < t2 || (t1 == t2 && s1 <= s2)
}

func (m *MemoryStore) parseEntryID(id string) (int64, int64, error) {
	parts := strings.Split(id, "-")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("invalid ID format")
	}
	ms, err1 := strconv.ParseInt(parts[0], 10, 64)
	seq, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, fmt.Errorf("invalid ID numbers")
	}
	return ms, seq, nil
}
