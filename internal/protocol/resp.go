package protocol

import (
	"fmt"
	"strings"
)

// RESP (Redis Serialization Protocol) utilities

// SimpleString creates a RESP simple string response
func SimpleString(s string) string {
	return fmt.Sprintf("+%s\r\n", s)
}

// BulkString creates a RESP bulk string response
func BulkString(s string) string {
	if s == "" {
		return "$-1\r\n" // null bulk string
	}
	return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s)
}

// Integer creates a RESP integer response
func Integer(i int64) string {
	return fmt.Sprintf(":%d\r\n", i)
}

// Error creates a RESP error response
func Error(msg string) string {
	return fmt.Sprintf("-%s\r\n", msg)
}

// Array creates a RESP array response
func Array(elements []string) string {
	var resp strings.Builder
	resp.WriteString(fmt.Sprintf("*%d\r\n", len(elements)))
	for _, element := range elements {
		resp.WriteString(element)
	}
	return resp.String()
}

// NullArray creates a RESP null array response
func NullArray() string {
	return "*-1\r\n"
}

// EmptyArray creates a RESP empty array response
func EmptyArray() string {
	return "*0\r\n"
}

// ArrayOfBulkStrings creates an array of bulk strings
func ArrayOfBulkStrings(items []string) string {
	elements := make([]string, len(items))
	for i, item := range items {
		elements[i] = BulkString(item)
	}
	return Array(elements)
}

// OK creates a standard OK response
func OK() string {
	return SimpleString("OK")
}

// PONG creates a standard PONG response
func PONG() string {
	return SimpleString("PONG")
}

// QUEUED creates a standard QUEUED response
func QUEUED() string {
	return SimpleString("QUEUED")
}

// BuildCommand creates a RESP command array
func BuildCommand(args []string) string {
	var resp strings.Builder
	resp.WriteString(fmt.Sprintf("*%d\r\n", len(args)))
	for _, arg := range args {
		resp.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg))
	}
	return resp.String()
}
