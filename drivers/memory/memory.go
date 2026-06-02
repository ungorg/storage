package memory

import (
	"context"
	"strings"
	"sync"

	"codeberg.org/ungo/storage"
)

type Driver struct {
	mu       sync.RWMutex
	store    map[string]*storage.Item
	watchers []chan storage.WatchEvent
}

func New() *Driver {
	return &Driver{store: make(map[string]*storage.Item)}
}

func (d *Driver) Has(_ context.Context, key string) (bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, ok := d.store[key]
	return ok, nil
}

func (d *Driver) Get(_ context.Context, key string) (*storage.Item, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	item, ok := d.store[key]
	if !ok {
		return nil, nil
	}
	return item, nil
}

func (d *Driver) Set(_ context.Context, key string, value []byte, meta storage.Meta) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.store[key] = &storage.Item{Value: value, Meta: meta}
	d.notify(storage.WatchEvent{Event: "update", Key: key})
	return nil
}

func (d *Driver) Del(_ context.Context, key string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.store, key)
	d.notify(storage.WatchEvent{Event: "remove", Key: key})
	return nil
}

func (d *Driver) Keys(_ context.Context, base string) ([]string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var keys []string
	for k := range d.store {
		if base == "" || strings.HasPrefix(k, base) {
			keys = append(keys, k)
		}
	}
	return keys, nil
}

func (d *Driver) Clear(_ context.Context, base string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for k := range d.store {
		if base == "" || strings.HasPrefix(k, base) {
			delete(d.store, k)
			d.notify(storage.WatchEvent{Event: "remove", Key: k})
		}
	}
	return nil
}

func (d *Driver) Close() error { return nil }

func (d *Driver) Watch(ctx context.Context) (<-chan storage.WatchEvent, error) {
	ch := make(chan storage.WatchEvent, 16)

	d.mu.Lock()
	d.watchers = append(d.watchers, ch)
	d.mu.Unlock()

	go func() {
		<-ctx.Done()
		d.mu.Lock()
		for i, w := range d.watchers {
			if w == ch {
				d.watchers = append(d.watchers[:i], d.watchers[i+1:]...)
				break
			}
		}
		d.mu.Unlock()
	}()

	return ch, nil
}

func (d *Driver) notify(e storage.WatchEvent) {
	for _, ch := range d.watchers {
		select {
		case ch <- e:
		default: // drop if buffer full, never block
		}
	}
}
