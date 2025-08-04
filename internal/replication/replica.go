package replication

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"time"

	"redis-clone/internal/config"
	"redis-clone/internal/protocol"
	"redis-clone/internal/storage"
)

// ReplicaManager manages replication from replica side
type ReplicaManager struct {
	config *config.Config
	store  storage.Store
	state  *ReplicaState
}

// NewReplicaManager creates a new replica replication manager
func NewReplicaManager(cfg *config.Config, store storage.Store) *ReplicaManager {
	return &ReplicaManager{
		config: cfg,
		store:  store,
		state: &ReplicaState{
			offset: 0,
		},
	}
}

// Start starts the replication process
func (r *ReplicaManager) Start() error {
	conn, err := net.Dial("tcp", net.JoinHostPort(r.config.MasterHost, r.config.MasterPort))
	if err != nil {
		return fmt.Errorf("failed to connect to master: %v", err)
	}

	r.state.mu.Lock()
	r.state.masterConn = conn
	r.state.isConnected = true
	r.state.mu.Unlock()

	log.Printf("Connected to master at %s:%s", r.config.MasterHost, r.config.MasterPort)

	if err := r.performHandshake(); err != nil {
		return fmt.Errorf("handshake failed: %v", err)
	}

	// Start processing commands from master
	go r.processCommands()

	return nil
}

// performHandshake performs the replication handshake
func (r *ReplicaManager) performHandshake() error {
	reader := bufio.NewReader(r.state.masterConn)

	// Step 1: Send PING
	if err := r.sendCommand("PING"); err != nil {
		return err
	}
	if _, err := reader.ReadString('\n'); err != nil {
		return err
	}

	// Step 2: Send REPLCONF listening-port
	portStr := strconv.Itoa(r.config.Port)
	cmd := fmt.Sprintf("REPLCONF listening-port %s", portStr)
	if err := r.sendCommand(cmd); err != nil {
		return err
	}
	if _, err := reader.ReadString('\n'); err != nil {
		return err
	}

	// Step 3: Send REPLCONF capa psync2
	if err := r.sendCommand("REPLCONF capa psync2"); err != nil {
		return err
	}
	if _, err := reader.ReadString('\n'); err != nil {
		return err
	}

	// Step 4: Send PSYNC ? -1
	if err := r.sendCommand("PSYNC ? -1"); err != nil {
		return err
	}
	if _, err := reader.ReadString('\n'); err != nil {
		return err
	}

	log.Println("Replication handshake completed successfully")
	return nil
}

// sendCommand sends a command to the master
func (r *ReplicaManager) sendCommand(cmdStr string) error {
	parts := strings.Fields(cmdStr)
	command := protocol.BuildCommand(parts)
	_, err := r.state.masterConn.Write([]byte(command))
	return err
}

// processCommands processes commands from the master
func (r *ReplicaManager) processCommands() {
	defer func() {
		r.state.mu.Lock()
		r.state.isConnected = false
		r.state.mu.Unlock()
		log.Println("Replica command processing ended")
	}()

	reader := bufio.NewReader(r.state.masterConn)

	// First consume the RDB file
	if err := r.consumeRDB(reader); err != nil {
		log.Printf("Error consuming RDB file: %v", err)
		return
	}

	// Process commands
	for {
		args, err := protocol.ParseCommand(reader)
		if err != nil {
			log.Printf("Error parsing command from master: %v", err)
			break
		}

		if len(args) == 0 {
			continue
		}

		// Calculate command size for offset tracking
		commandSize := protocol.CalculateCommandSize(args)

		// Handle special REPLCONF GETACK command
		if len(args) >= 2 && strings.ToUpper(args[0]) == "REPLCONF" && strings.ToUpper(args[1]) == "GETACK" {
			r.handleGetAck(commandSize)
		} else {
			// Update offset first, then process command
			r.state.mu.Lock()
			oldOffset := r.state.offset
			r.state.offset += int64(commandSize)
			r.state.mu.Unlock()

			log.Printf("Updated replica offset from %d to %d (added %d bytes)",
				oldOffset, r.state.offset, commandSize)

			r.processReplicaCommand(args)
		}
	}
}

// consumeRDB consumes the RDB file sent after FULLRESYNC
func (r *ReplicaManager) consumeRDB(reader *bufio.Reader) error {
	// Read RDB file as bulk string
	rdbData, err := protocol.ParseBulkString(reader)
	if err != nil {
		return fmt.Errorf("error reading RDB file: %v", err)
	}

	log.Printf("Consumed RDB file of length %d bytes", len(rdbData))
	return nil
}

// handleGetAck handles REPLCONF GETACK command
func (r *ReplicaManager) handleGetAck(commandSize int) {
	// Capture offset before updating for GETACK response
	r.state.mu.RLock()
	offsetBeforeUpdate := r.state.offset
	r.state.mu.RUnlock()

	// Update offset for the GETACK command itself
	r.state.mu.Lock()
	r.state.offset += int64(commandSize)
	r.state.mu.Unlock()

	// Send ACK with offset before this command
	offsetStr := strconv.FormatInt(offsetBeforeUpdate, 10)
	response := fmt.Sprintf("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$%d\r\n%s\r\n",
		len(offsetStr), offsetStr)

	r.state.masterConn.Write([]byte(response))
	log.Printf("Sent REPLCONF ACK %d", offsetBeforeUpdate)
}

// processReplicaCommand processes a write command from master
func (r *ReplicaManager) processReplicaCommand(args []string) {
	if len(args) == 0 {
		return
	}

	cmd := strings.ToUpper(args[0])
	log.Printf("Processing replica command: %s", cmd)

	switch cmd {
	case "SET":
		if len(args) >= 3 {
			key := args[1]
			value := args[2]
			var expiration time.Time

			// Parse expiration if present
			for i := 3; i < len(args); i += 2 {
				if i+1 >= len(args) {
					break
				}
				if strings.ToUpper(args[i]) == "PX" {
					if ms, err := strconv.Atoi(args[i+1]); err == nil {
						expiration = time.Now().Add(time.Duration(ms) * time.Millisecond)
					}
				}
			}

			r.store.Set(key, value, expiration)
			log.Printf("Replica processed SET %s=%s", key, value)
		}

	case "INCR":
		if len(args) >= 2 {
			key := args[1]
			_, err := r.store.Incr(key)
			if err != nil {
				log.Printf("Replica INCR error for key %s: %v", key, err)
			} else {
				log.Printf("Replica processed INCR %s", key)
			}
		}

	case "PING":
		log.Println("Replica processed PING")

	default:
		log.Printf("Replica received unknown command: %s", cmd)
	}
}

// Stop stops the replica connection
func (r *ReplicaManager) Stop() {
	r.state.mu.Lock()
	defer r.state.mu.Unlock()

	if r.state.masterConn != nil {
		r.state.masterConn.Close()
		r.state.masterConn = nil
	}
	r.state.isConnected = false
}

// IsConnected returns whether the replica is connected to master
func (r *ReplicaManager) IsConnected() bool {
	r.state.mu.RLock()
	defer r.state.mu.RUnlock()
	return r.state.isConnected
}

// GetOffset returns the current replication offset
func (r *ReplicaManager) GetOffset() int64 {
	r.state.mu.RLock()
	defer r.state.mu.RUnlock()
	return r.state.offset
}
