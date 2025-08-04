package storage

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// LoadRDBFile loads an RDB file into the store
func LoadRDBFile(store Store, dir, filename string) error {
	rdbPath := filepath.Join(dir, filename)

	file, err := os.Open(rdbPath)
	if err != nil {
		fmt.Printf("Could not open RDB file %s: %v\n", rdbPath, err)
		return nil // Not an error - file might not exist yet
	}
	defer file.Close()

	fmt.Printf("Loading RDB file: %s\n", rdbPath)

	data, err := io.ReadAll(file)
	if err != nil {
		return fmt.Errorf("error reading RDB file: %v", err)
	}

	return parseRDB(data, store)
}

// parseRDB parses RDB file data and loads it into the store
func parseRDB(data []byte, store Store) error {
	fmt.Printf("RDB file size: %d bytes\n", len(data))

	if len(data) < 9 {
		return fmt.Errorf("RDB file too short")
	}

	// Check magic string "REDIS"
	if string(data[0:5]) != "REDIS" {
		return fmt.Errorf("invalid RDB file: missing REDIS magic string")
	}

	// Skip version (4 bytes after REDIS)
	fmt.Printf("RDB version: %s\n", string(data[5:9]))
	pos := 9

	for pos < len(data) {
		if pos >= len(data) {
			break
		}

		opcode := data[pos]
		fmt.Printf("Processing opcode: 0x%02X at position %d\n", opcode, pos)
		pos++

		switch opcode {
		case 0xFF: // End of RDB file
			fmt.Println("Reached end of RDB file")
			return nil

		case 0xFE: // Database selector
			dbNum, newPos, _ := readLengthEncoded(data, pos)
			if newPos == -1 {
				return fmt.Errorf("error reading database number")
			}
			pos = newPos
			fmt.Printf("Database selector: %d\n", dbNum)

		case 0xFB: // Hash table size info
			hashTableSize, newPos, _ := readLengthEncoded(data, pos)
			if newPos == -1 {
				return fmt.Errorf("error reading hash table size")
			}
			pos = newPos
			fmt.Printf("Hash table size: %d\n", hashTableSize)

			expireHashTableSize, newPos, _ := readLengthEncoded(data, pos)
			if newPos == -1 {
				return fmt.Errorf("error reading expire hash table size")
			}
			pos = newPos
			fmt.Printf("Expire hash table size: %d\n", expireHashTableSize)

		case 0xFA: // AUX field
			key, newPos := readString(data, pos)
			if newPos == -1 {
				return fmt.Errorf("error reading AUX key")
			}
			pos = newPos

			value, newPos := readString(data, pos)
			if newPos == -1 {
				return fmt.Errorf("error reading AUX value")
			}
			pos = newPos
			fmt.Printf("AUX field: %s = %s\n", key, value)

		case 0xFC: // Expire time in milliseconds
			if pos+8 > len(data) {
				return fmt.Errorf("unexpected EOF reading expire time")
			}
			// Read 8-byte timestamp (little endian)
			expireMs := int64(binary.LittleEndian.Uint64(data[pos : pos+8]))
			pos += 8
			expireTime := time.Unix(0, expireMs*int64(time.Millisecond))

			// Read the value type
			if pos >= len(data) {
				return fmt.Errorf("unexpected EOF after expire time")
			}
			valueType := data[pos]
			pos++

			if valueType != 0x00 {
				return fmt.Errorf("unsupported value type after expire: 0x%02X", valueType)
			}

			// Read key and value
			key, newPos := readString(data, pos)
			if newPos == -1 {
				return fmt.Errorf("error reading key after expire")
			}
			pos = newPos

			value, newPos := readString(data, pos)
			if newPos == -1 {
				return fmt.Errorf("error reading value after expire")
			}
			pos = newPos

			store.Set(key, value, expireTime)
			fmt.Printf("Loaded key with expiry (ms): %s = %s (expires: %v)\n", key, value, expireTime)

		case 0x00: // String value
			key, newPos := readString(data, pos)
			if newPos == -1 {
				return fmt.Errorf("error reading key")
			}
			pos = newPos

			value, newPos := readString(data, pos)
			if newPos == -1 {
				return fmt.Errorf("error reading value")
			}
			pos = newPos

			store.Set(key, value, time.Time{})
			fmt.Printf("Loaded key: %s = %s\n", key, value)

		case 0xFD: // Expire time in seconds
			if pos+4 > len(data) {
				return fmt.Errorf("unexpected EOF reading expire time")
			}
			// Read 4-byte timestamp (little endian)
			expireSec := int64(binary.LittleEndian.Uint32(data[pos : pos+4]))
			pos += 4
			expireTime := time.Unix(expireSec, 0)

			// Read the value type
			if pos >= len(data) {
				return fmt.Errorf("unexpected EOF after expire time")
			}
			valueType := data[pos]
			pos++

			if valueType != 0x00 {
				return fmt.Errorf("unsupported value type after expire: 0x%02X", valueType)
			}

			// Read key and value
			key, newPos := readString(data, pos)
			if newPos == -1 {
				return fmt.Errorf("error reading key after expire")
			}
			pos = newPos

			value, newPos := readString(data, pos)
			if newPos == -1 {
				return fmt.Errorf("error reading value after expire")
			}
			pos = newPos

			store.Set(key, value, expireTime)
			fmt.Printf("Loaded key with expiry (sec): %s = %s (expires: %v)\n", key, value, expireTime)

		default:
			fmt.Printf("Unknown opcode: 0x%02X at position %d\n", opcode, pos)
			// For unknown opcodes, try to read as a string value type
			if opcode < 0x10 { // Likely a value type
				key, newPos := readString(data, pos)
				if newPos == -1 {
					return fmt.Errorf("error reading key for opcode 0x%02X", opcode)
				}
				pos = newPos

				value, newPos := readString(data, pos)
				if newPos == -1 {
					return fmt.Errorf("error reading value for opcode 0x%02X", opcode)
				}
				pos = newPos

				store.Set(key, value, time.Time{})
				fmt.Printf("Loaded key (unknown type 0x%02X): %s = %s\n", opcode, key, value)
			} else {
				// Skip unknown metadata
				fmt.Printf("Skipping unknown metadata opcode: 0x%02X\n", opcode)
				continue
			}
		}
	}

	return nil
}

// readString reads a string from RDB data
func readString(data []byte, pos int) (string, int) {
	length, newPos, isEnc := readLengthEncoded(data, pos)
	if newPos == -1 {
		return "", -1
	}

	if !isEnc {
		if newPos+length > len(data) {
			return "", -1
		}
		return string(data[newPos : newPos+length]), newPos + length
	}

	switch length {
	case 0xC0: // int8 encoded string
		if newPos+1 > len(data) {
			return "", -1
		}
		val := int8(data[newPos])
		return strconv.FormatInt(int64(val), 10), newPos + 1

	case 0xC1: // int16 encoded string (little endian)
		if newPos+2 > len(data) {
			return "", -1
		}
		val := int16(data[newPos]) | int16(data[newPos+1])<<8
		return strconv.FormatInt(int64(val), 10), newPos + 2

	case 0xC2: // int32 encoded string (little endian)
		if newPos+4 > len(data) {
			return "", -1
		}
		val := int32(data[newPos]) | int32(data[newPos+1])<<8 | int32(data[newPos+2])<<16 | int32(data[newPos+3])<<24
		return strconv.FormatInt(int64(val), 10), newPos + 4

	default:
		return "", -1
	}
}

// readLengthEncoded reads a length-encoded value from RDB data
func readLengthEncoded(data []byte, pos int) (length int, newPos int, isEncoded bool) {
	if pos >= len(data) {
		return 0, -1, false
	}

	first := data[pos]

	// Check for special encoding types first
	if first >= 0xC0 && first <= 0xC2 {
		return int(first), pos + 1, true
	}

	kind := first >> 6

	switch kind {
	case 0: // 6-bit length
		return int(first & 0x3F), pos + 1, false
	case 1: // 14-bit length
		if pos+1 >= len(data) {
			return 0, -1, false
		}
		return int(((uint16(first&0x3F) << 8) | uint16(data[pos+1]))), pos + 2, false
	case 2: // 32-bit or 64-bit length
		if first == 0x80 {
			if pos+4 >= len(data) {
				return 0, -1, false
			}
			return int(binary.BigEndian.Uint32(data[pos+1 : pos+5])), pos + 5, false
		} else if first == 0x81 {
			if pos+8 >= len(data) {
				return 0, -1, false
			}
			return int(binary.BigEndian.Uint64(data[pos+1 : pos+9])), pos + 9, false
		}
		return 0, -1, false
	case 3: // Special encoding
		return int(first & 0x3F), pos + 1, true
	default:
		return 0, -1, false
	}
}
