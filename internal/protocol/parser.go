package protocol

import (
	"bufio"
	"fmt"
	"strconv"
	"strings"
)

// ParseCommand parses a RESP command from a buffered reader
func ParseCommand(reader *bufio.Reader) ([]string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}

	if len(line) == 0 {
		return nil, fmt.Errorf("empty command")
	}

	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("invalid command format")
	}

	argCount, err := strconv.Atoi(strings.TrimSuffix(line[1:], "\r\n"))
	if err != nil {
		return nil, fmt.Errorf("invalid argument count: %v", err)
	}

	args := make([]string, 0, argCount)
	for i := 0; i < argCount; i++ {
		// Skip bulk length
		_, err := reader.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("error reading bulk length: %v", err)
		}

		// Read value
		arg, err := reader.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("error reading argument value: %v", err)
		}
		args = append(args, strings.TrimSuffix(arg, "\r\n"))
	}

	return args, nil
}

// ParseBulkString parses a bulk string from reader
func ParseBulkString(reader *bufio.Reader) (string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}

	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "$") {
		return "", fmt.Errorf("expected bulk string, got: %s", line)
	}

	length, err := strconv.Atoi(line[1:])
	if err != nil {
		return "", fmt.Errorf("invalid bulk string length: %v", err)
	}

	if length == -1 {
		return "", nil // null bulk string
	}

	data := make([]byte, length+2) // +2 for \r\n
	_, err = reader.Read(data)
	if err != nil {
		return "", err
	}

	return string(data[:length]), nil
}

// CalculateCommandSize calculates the total size of a RESP command in bytes
func CalculateCommandSize(args []string) int {
	size := 0
	// Array header: *N\r\n
	size += len(fmt.Sprintf("*%d\r\n", len(args)))

	for _, arg := range args {
		// Bulk string header: $N\r\n
		size += len(fmt.Sprintf("$%d\r\n", len(arg)))
		// Bulk string data: arg\r\n
		size += len(arg) + 2
	}

	return size
}
