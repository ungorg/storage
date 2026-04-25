package storage

import (
	"errors"
	"sync"
)

var (
	ErrNotSupported = errors.New("storage: method not supported by driver")
	ErrKeyNotFound  = errors.New("storage: key not found")
)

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
