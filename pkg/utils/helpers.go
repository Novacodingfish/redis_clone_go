package utils

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// ParseTimeout parses a timeout string into a duration
func ParseTimeout(timeoutStr string) (time.Duration, error) {
	if timeoutStr == "" {
		return 0, fmt.Errorf("empty timeout")
	}

	// Handle both seconds and milliseconds
	if strings.HasSuffix(timeoutStr, "ms") {
		ms, err := strconv.ParseInt(strings.TrimSuffix(timeoutStr, "ms"), 10, 64)
		if err != nil {
			return 0, err
		}
		return time.Duration(ms) * time.Millisecond, nil
	}

	seconds, err := strconv.ParseFloat(timeoutStr, 64)
	if err != nil {
		return 0, err
	}

	return time.Duration(seconds * float64(time.Second)), nil
}

// ValidatePattern validates a pattern for key matching
func ValidatePattern(pattern string) bool {
	// For now, only support "*" pattern
	return pattern == "*"
}

// SanitizeKey removes invalid characters from a key
func SanitizeKey(key string) string {
	// Redis keys can contain any binary data, but for safety we might want to sanitize
	return key
}

// FormatBytes formats byte count in human readable format
func FormatBytes(bytes int64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := int64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

// ParseIntRange parses a string range like "0:10" into start and end integers
func ParseIntRange(rangeStr string) (start, end int, err error) {
	parts := strings.Split(rangeStr, ":")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("invalid range format")
	}

	start, err = strconv.Atoi(parts[0])
	if err != nil {
		return 0, 0, fmt.Errorf("invalid start value: %v", err)
	}

	end, err = strconv.Atoi(parts[1])
	if err != nil {
		return 0, 0, fmt.Errorf("invalid end value: %v", err)
	}

	return start, end, nil
}

// IsValidStreamID checks if a stream ID is valid
func IsValidStreamID(id string) bool {
	if id == "*" {
		return true
	}

	parts := strings.Split(id, "-")
	if len(parts) != 2 {
		return false
	}

	// Check if parts are valid numbers or "*"
	for _, part := range parts {
		if part != "*" {
			if _, err := strconv.ParseInt(part, 10, 64); err != nil {
				return false
			}
		}
	}

	return true
}

// Min returns the minimum of two integers
func Min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// Max returns the maximum of two integers
func Max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// Contains checks if a slice contains a string
func Contains(slice []string, item string) bool {
	for _, s := range slice {
		if s == item {
			return true
		}
	}
	return false
}
