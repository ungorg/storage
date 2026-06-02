package storage

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
)

var ErrNotSupported = errors.New("storage: method not supported by driver")

type mountPoint struct {
	base   string
	driver Driver
}

type Storage struct {
	mu     sync.RWMutex
	mounts []mountPoint
}

func New(driver Driver) *Storage {
	return &Storage{
		mounts: []mountPoint{
			{base: "", driver: driver},
		},
	}
}

// Mount adds a driver
func (s *Storage) Mount(base string, driver Driver) {
	s.mu.Lock()
	defer s.mu.Unlock()

	base = NormalizeKey(base)
	mp := mountPoint{base: base, driver: driver}
	s.mounts = append([]mountPoint{mp}, s.mounts...)
}

// Unmount removes a driver
func (s *Storage) Unmount(base string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	base = NormalizeKey(base)
	s.mounts = slices.DeleteFunc(s.mounts, func(m mountPoint) bool {
		return m.base == base
	})
}

// Dispose disposes all mounted storages to ensure there are no open-handles left
func (s *Storage) Dispose() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, m := range s.mounts {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		m.driver.Clear(ctx, m.base)
		cancel()
		m.driver.Close()
	}

	s.mounts = []mountPoint{}
}

// driverFor returns the driver responsible for key and the key stripped of the mount base
func (s *Storage) driverFor(key string) (Driver, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	key = NormalizeKey(key)
	for _, mp := range s.mounts {
		if mp.base == "" || strings.HasPrefix(key, mp.base+"/") || key == mp.base {
			trimmed := strings.TrimPrefix(key, mp.base)
			trimmed = strings.TrimPrefix(trimmed, "/")
			return mp.driver, trimmed
		}
	}
	return s.mounts[len(s.mounts)-1].driver, key
}

// Has returns whether a key exists
func (s *Storage) Has(ctx context.Context, key string) (bool, error) {
	d, k := s.driverFor(key)
	return d.Has(ctx, k)
}

// GetRaw returns the raw byte value for a key
func (s *Storage) GetRaw(ctx context.Context, key string) ([]byte, error) {
	d, k := s.driverFor(key)
	item, err := d.Get(ctx, k)
	if err != nil || item == nil {
		return nil, err
	}
	return item.Value, nil
}

// GetItem decodes a JSON value into dest
func (s *Storage) GetItem(ctx context.Context, key string, dest any) error {
	raw, err := s.GetRaw(ctx, key)
	if err != nil || raw == nil {
		return err
	}
	return json.Unmarshal(raw, dest)
}

// SetItem encodes value as JSON and stores it
func (s *Storage) SetItem(ctx context.Context, key string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	d, k := s.driverFor(key)
	return d.Set(ctx, k, raw, Meta{})
}

// SetRaw stores raw bytes for a key
func (s *Storage) SetRaw(ctx context.Context, key string, value []byte) error {
	d, k := s.driverFor(key)
	return d.Set(ctx, k, value, Meta{})
}

// Del deletes a key
func (s *Storage) Del(ctx context.Context, key string) error {
	d, k := s.driverFor(key)
	return d.Del(ctx, k)
}

// Keys lists keys under a base prefix
func (s *Storage) Keys(ctx context.Context, base string) ([]string, error) {
	d, b := s.driverFor(base)
	return d.Keys(ctx, b)
}

// Clear removes all keys under a base prefix
func (s *Storage) Clear(ctx context.Context, base string) error {
	d, b := s.driverFor(base)
	return d.Clear(ctx, b)
}

// Watch creates a listener under a base prefix
func (s *Storage) Watch(ctx context.Context, base string) (<-chan WatchEvent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(chan WatchEvent, 32)
	var active int

	for _, mp := range s.mounts {
		if base != "" && !strings.HasPrefix(mp.base, base) && !strings.HasPrefix(base, mp.base) {
			continue
		}

		ch, err := mp.driver.Watch(ctx)
		if err != nil {
			if errors.Is(err, ErrNotSupported) {
				continue
			}
			close(out)
			return nil, err
		}

		active++
		mountBase := mp.base

		go func() {
			for e := range ch {
				if mountBase != "" {
					e.Key = mountBase + "/" + e.Key
				}
				select {
				case out <- e:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	if active == 0 {
		close(out)
		return nil, ErrNotSupported
	}

	return out, nil
}
