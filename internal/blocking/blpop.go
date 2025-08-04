package blocking

import (
	"net"
	"sync"
	"time"

	"redis-clone/internal/storage"
)

// BLPopRequest represents a blocked BLPOP request
type BLPopRequest struct {
	Conn    net.Conn
	Keys    []string
	Timeout float64
	Result  chan []string
}

// Manager manages blocking operations
type Manager struct {
	store         storage.Store
	mu            sync.RWMutex
	blpopRequests map[string][]*BLPopRequest // key -> list of blocked requests
}

// NewManager creates a new blocking operations manager
func NewManager(store storage.Store) *Manager {
	return &Manager{
		store:         store,
		blpopRequests: make(map[string][]*BLPopRequest),
	}
}

// BlockForBLPop blocks a connection waiting for BLPOP
func (m *Manager) BlockForBLPop(keys []string, timeout float64, conn net.Conn) []string {
	// Try immediate pop first
	for _, key := range keys {
		if m.store.LLen(key) > 0 {
			values := m.store.LPop(key, 1)
			if len(values) > 0 {
				return []string{key, values[0]}
			}
		}
	}

	// Need to block
	resultChan := make(chan []string, 1)
	req := &BLPopRequest{
		Conn:    conn,
		Keys:    keys,
		Timeout: timeout,
		Result:  resultChan,
	}

	// Add to blocked requests for each key
	m.mu.Lock()
	for _, key := range keys {
		m.blpopRequests[key] = append(m.blpopRequests[key], req)
	}
	m.mu.Unlock()

	// Wait for result or timeout
	if timeout == 0 {
		// Block forever
		return <-resultChan
	} else {
		// Block with timeout
		select {
		case result := <-resultChan:
			// Clean up from other keys
			m.cleanupBLPopRequest(req)
			return result
		case <-time.After(time.Duration(timeout * float64(time.Second))):
			// Timeout - clean up and return nil
			m.cleanupBLPopRequest(req)
			return nil
		}
	}
}

// NotifyBLPop notifies blocked BLPOP clients when new data is available
func (m *Manager) NotifyBLPop(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	requests, exists := m.blpopRequests[key]
	if !exists || len(requests) == 0 {
		return
	}

	// Try to satisfy as many requests as possible
	listLen := m.store.LLen(key)
	if listLen == 0 {
		return
	}

	satisfied := 0
	for i := 0; i < len(requests) && satisfied < int(listLen); i++ {
		req := requests[i]

		// Pop value for this request
		values := m.store.LPop(key, 1)
		if len(values) == 0 {
			break
		}

		// Send result
		select {
		case req.Result <- []string{key, values[0]}:
			satisfied++
		default:
			// Request channel is full or closed, skip
		}
	}

	// Remove satisfied requests
	if satisfied > 0 {
		if satisfied >= len(requests) {
			delete(m.blpopRequests, key)
		} else {
			m.blpopRequests[key] = requests[satisfied:]
		}
	}
}

// cleanupBLPopRequest removes a request from all key lists
func (m *Manager) cleanupBLPopRequest(req *BLPopRequest) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, key := range req.Keys {
		requests := m.blpopRequests[key]
		var newRequests []*BLPopRequest

		for _, r := range requests {
			if r != req {
				newRequests = append(newRequests, r)
			}
		}

		if len(newRequests) > 0 {
			m.blpopRequests[key] = newRequests
		} else {
			delete(m.blpopRequests, key)
		}
	}
}

// GetBlockedCount returns the number of blocked BLPOP requests for a key
func (m *Manager) GetBlockedCount(key string) int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return len(m.blpopRequests[key])
}
