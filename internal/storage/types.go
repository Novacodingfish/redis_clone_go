package storage

import (
	"sync"
	"time"
)

// Entry represents a key-value entry with optional expiration
type Entry struct {
	Value     string
	ExpiresAt time.Time
}

// IsExpired checks if the entry has expired
func (e *Entry) IsExpired() bool {
	return !e.ExpiresAt.IsZero() && time.Now().After(e.ExpiresAt)
}

// StreamEntry represents an entry in a Redis stream
type StreamEntry struct {
	ID     string
	Fields map[string]string
}

// Store interface defines the storage operations
type Store interface {
	// String operations
	Set(key, value string, expiration time.Time)
	Get(key string) (string, bool)
	Incr(key string) (int64, error)
	Del(key string) bool
	Keys(pattern string) []string
	Type(key string) string
	Exists(key string) bool

	// List operations
	RPush(key string, values ...string) int64
	LPush(key string, values ...string) int64
	LPop(key string, count int) []string
	LRange(key string, start, stop int) []string
	LLen(key string) int64

	// Stream operations
	XAdd(key, id string, fields map[string]string) (string, error)
	XRange(key, start, end string) []StreamEntry
	XRead(keys []string, ids []string) map[string][]StreamEntry

	// Utility
	GetAll() map[string]Entry
	SetEntry(key string, entry Entry)
}

// MemoryStore implements Store interface using in-memory storage
type MemoryStore struct {
	mu      sync.RWMutex
	data    map[string]Entry
	lists   map[string][]string
	streams map[string][]StreamEntry
}
