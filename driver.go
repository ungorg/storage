package storage

import "context"

type Item struct {
	Value []byte
	Meta  Meta
}

type WatchEvent struct {
	Event string // "update", "remove"
	Key   string
}

type Driver interface {
	Has(ctx context.Context, key string) (bool, error)
	Get(ctx context.Context, key string) (*Item, error)
	Set(ctx context.Context, key string, value []byte, meta Meta) error
	Del(ctx context.Context, key string) error
	Keys(ctx context.Context, base string) ([]string, error)
	Clear(ctx context.Context, base string) error
	Watch(ctx context.Context) (<-chan WatchEvent, error) // todo
	Close() error
}
