package replication

import (
	"fmt"
	"log"
	"net"
	"strconv"
	"time"

	"redis-clone/internal/config"
	"redis-clone/internal/protocol"
)

// MasterManager manages replication from master side
type MasterManager struct {
	config *config.Config
	state  *MasterState
}

// NewMasterManager creates a new master replication manager
func NewMasterManager(cfg *config.Config) *MasterManager {
	return &MasterManager{
		config: cfg,
		state: &MasterState{
			replicas:      make([]*ReplicaConnection, 0),
			waitRequests:  make(map[int]*WaitRequest),
			waitRequestID: 0,
		},
	}
}

// PropagateCommand sends a command to all connected replicas
func (m *MasterManager) PropagateCommand(args []string) {
	m.state.mu.RLock()
	defer m.state.mu.RUnlock()

	if len(m.state.replicas) == 0 {
		return
	}

	command := protocol.BuildCommand(args)

	// Send to all replicas and remove failed connections
	var activeReplicas []*ReplicaConnection
	for _, replica := range m.state.replicas {
		if _, err := replica.Conn.Write([]byte(command)); err == nil {
			activeReplicas = append(activeReplicas, replica)
		} else {
			log.Printf("Failed to send command to replica: %v", err)
		}
	}

	m.state.replicas = activeReplicas
	m.state.hasPendingWrites = true
}

// AddReplica adds a new replica connection
func (m *MasterManager) AddReplica(conn net.Conn) {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()

	replica := &ReplicaConnection{
		Conn:   conn,
		Offset: 0,
	}
	m.state.replicas = append(m.state.replicas, replica)
	log.Printf("Added replica connection from %s", conn.RemoteAddr())
}

// HandlePSync handles PSYNC command and sends RDB file
func (m *MasterManager) HandlePSync(conn net.Conn) string {
	// Send FULLRESYNC response
	response := fmt.Sprintf("+FULLRESYNC %s %d\r\n",
		m.config.MasterReplID, m.config.MasterReplOffset)

	conn.Write([]byte(response))

	// Send empty RDB file
	emptyRDBHex := "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2"
	emptyRDB := make([]byte, len(emptyRDBHex)/2)
	for i := 0; i < len(emptyRDBHex); i += 2 {
		b, _ := strconv.ParseUint(emptyRDBHex[i:i+2], 16, 8)
		emptyRDB[i/2] = byte(b)
	}

	rdbResponse := fmt.Sprintf("$%d\r\n", len(emptyRDB))
	conn.Write([]byte(rdbResponse))
	conn.Write(emptyRDB)

	// Add to replica list
	m.AddReplica(conn)

	return "" // Already sent response
}

// HandleReplicaACK handles ACK messages from replicas
func (m *MasterManager) HandleReplicaACK() {
	m.state.mu.RLock()
	defer m.state.mu.RUnlock()

	for reqID, req := range m.state.waitRequests {
		select {
		case req.AckChan <- true:
			log.Printf("Sent ACK signal to wait request %d", reqID)
		default:
			log.Printf("Could not send ACK signal to wait request %d (channel full)", reqID)
		}
	}
}

// WaitForReplicas implements the WAIT command logic
func (m *MasterManager) WaitForReplicas(numReplicas int, timeout time.Duration) int {
	m.state.mu.Lock()
	numConnected := len(m.state.replicas)

	if numConnected == 0 {
		m.state.mu.Unlock()
		return 0
	}

	if numReplicas == 0 {
		m.state.mu.Unlock()
		return numConnected
	}

	if !m.state.hasPendingWrites {
		m.state.mu.Unlock()
		return numConnected
	}

	m.state.hasPendingWrites = false

	// Cap target replicas at number of connected replicas
	targetReplicas := numReplicas
	if targetReplicas > numConnected {
		targetReplicas = numConnected
	}

	// Create wait request
	m.state.waitRequestID++
	reqID := m.state.waitRequestID
	req := &WaitRequest{
		ID:          reqID,
		NumReplicas: targetReplicas,
		Timeout:     timeout,
		AckChan:     make(chan bool, numConnected*2),
		Done:        make(chan int, 1),
	}
	m.state.waitRequests[reqID] = req

	// Send GETACK to all replicas
	getackCmd := "*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n"
	validReplicas := 0
	for _, replica := range m.state.replicas {
		if _, err := replica.Conn.Write([]byte(getackCmd)); err == nil {
			validReplicas++
		}
	}
	m.state.mu.Unlock()

	if validReplicas == 0 {
		m.state.mu.Lock()
		delete(m.state.waitRequests, reqID)
		m.state.mu.Unlock()
		return 0
	}

	// Wait for ACKs in a goroutine
	go func() {
		defer func() {
			m.state.mu.Lock()
			delete(m.state.waitRequests, reqID)
			m.state.mu.Unlock()
		}()

		ackCount := 0
		if timeout == 0 {
			// Wait forever
			for ackCount < targetReplicas {
				<-req.AckChan
				ackCount++
			}
		} else {
			// Wait with timeout
			deadline := time.Now().Add(timeout)
			for ackCount < targetReplicas {
				remaining := time.Until(deadline)
				if remaining <= 0 {
					break
				}

				select {
				case <-req.AckChan:
					ackCount++
				case <-time.After(remaining):
					break
				}
			}
		}

		select {
		case req.Done <- ackCount:
		default:
		}
	}()

	// Wait for result
	return <-req.Done
}

// GetReplicaCount returns the number of connected replicas
func (m *MasterManager) GetReplicaCount() int {
	m.state.mu.RLock()
	defer m.state.mu.RUnlock()
	return len(m.state.replicas)
}

// RemoveReplica removes a replica connection
func (m *MasterManager) RemoveReplica(conn net.Conn) {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()

	var newReplicas []*ReplicaConnection
	for _, replica := range m.state.replicas {
		if replica.Conn != conn {
			newReplicas = append(newReplicas, replica)
		}
	}
	m.state.replicas = newReplicas
}
