package storage

import "strings"

// NormalizeKey normalizes a key by replacing colons with slashes
// and stripping leading/trailing slashes.
func NormalizeKey(key string) string {
	key = strings.ReplaceAll(key, ":", "/")
	key = strings.Trim(key, "/")
	return strings.ToLower(key)
}

// JoinKeys joins a base and a relative key.
func JoinKeys(base, key string) string {
	base = strings.TrimSuffix(NormalizeKey(base), "/")
	key = NormalizeKey(key)
	if base == "" {
		return key
	}
	return base + "/" + key
}
