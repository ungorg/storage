package storage

import (
	"context"
	"encoding/json"
)

// Snapshot exports all key/value pairs under base as a json map
func (s *Storage) Snapshot(ctx context.Context, base string) (map[string]json.RawMessage, error) {
	keys, err := s.Keys(ctx, base)
	if err != nil {
		return nil, err
	}
	out := make(map[string]json.RawMessage, len(keys))
	for _, k := range keys {
		raw, err := s.GetRaw(ctx, k)
		if err != nil {
			return nil, err
		}
		out[k] = raw
	}
	return out, nil
}

// Hydrate restores a snapshot into the storage
func (s *Storage) Hydrate(ctx context.Context, snapshot map[string]json.RawMessage) error {
	for k, v := range snapshot {
		if err := s.SetRaw(ctx, k, v); err != nil {
			return err
		}
	}
	return nil
}
