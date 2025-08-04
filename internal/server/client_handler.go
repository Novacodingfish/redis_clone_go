package server

import (
	"bufio"
	"log"
	"net"

	"redis-clone/internal/commands"
	"redis-clone/internal/protocol"
)

// ClientHandler handles communication with a single client
type ClientHandler struct {
	conn           net.Conn
	reader         *bufio.Reader
	commandHandler *commands.Handler
}

// NewClientHandler creates a new client handler
func NewClientHandler(conn net.Conn, cmdHandler *commands.Handler) *ClientHandler {
	return &ClientHandler{
		conn:           conn,
		reader:         bufio.NewReader(conn),
		commandHandler: cmdHandler,
	}
}

// Handle starts handling the client connection
func (c *ClientHandler) Handle() {
	defer func() {
		c.conn.Close()
		log.Printf("Client %s disconnected", c.conn.RemoteAddr())
	}()

	for {
		// Parse command from client
		args, err := protocol.ParseCommand(c.reader)
		if err != nil {
			log.Printf("Error parsing command from %s: %v", c.conn.RemoteAddr(), err)
			break
		}

		if len(args) == 0 {
			continue
		}

		log.Printf("Command from %s: %v", c.conn.RemoteAddr(), args)

		// Handle the command
		response := c.commandHandler.HandleCommand(args, c.conn)

		// Send response if not empty (some commands like REPLCONF ACK don't send responses)
		if response != "" {
			if err := c.writeResponse(response); err != nil {
				log.Printf("Error writing response to %s: %v", c.conn.RemoteAddr(), err)
				break
			}
		}
	}
}

// writeResponse writes a response to the client
func (c *ClientHandler) writeResponse(response string) error {
	_, err := c.conn.Write([]byte(response))
	return err
}

// GetConnection returns the underlying connection (for replication management)
func (c *ClientHandler) GetConnection() net.Conn {
	return c.conn
}
