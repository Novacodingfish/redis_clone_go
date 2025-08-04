package replication

import (
	"net"
	"sync"
	"time"
)

// WaitRequest represents a WAIT command request
type WaitRequest struct {
	ID          int
	NumReplicas int
	Timeout     time.Duration
	AckChan     chan bool
	Done        chan int
}

// ReplicaConnection represents a connection to a replica
type ReplicaConnection struct {
	Conn   net.Conn
	Offset int64
}

// MasterState holds the state for master replication
type MasterState struct {
	mu               sync.RWMutex
	replicas         []*ReplicaConnection
	waitRequests     map[int]*WaitRequest
	waitRequestID    int
	hasPendingWrites bool
}

// ReplicaState holds the state for replica replication
type ReplicaState struct {
	mu          sync.RWMutex
	masterConn  net.Conn
	offset      int64
	isConnected bool
}
