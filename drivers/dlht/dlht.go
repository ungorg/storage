package dlht

import (
	"context"
	"strings"
	"sync"

	"codeberg.org/ungo/storage"
	dlhtlib "github.com/jeremiah-masters/dlht"
)

type Options struct {
	InitialSize uint64
}

type Driver struct {
	m        *dlhtlib.Map[string, *storage.Item]
	watchMu  sync.Mutex
	watchers []chan storage.WatchEvent
}

func New(opts ...Options) *Driver {
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	return &Driver{
		m: dlhtlib.New[string, *storage.Item](dlhtlib.Options{InitialSize: o.InitialSize}),
	}
}

func (d *Driver) Has(_ context.Context, key string) (bool, error) {
	_, ok := d.m.Get(key)
	return ok, nil
}

func (d *Driver) Get(_ context.Context, key string) (*storage.Item, error) {
	v, ok := d.m.Get(key)
	if !ok {
		return nil, nil
	}
	return v, nil
}

func (d *Driver) Set(_ context.Context, key string, value []byte, meta storage.Meta) error {
	item := &storage.Item{Value: value, Meta: meta}
	if _, ok := d.m.Insert(key, item); !ok {
		d.m.Put(key, item)
	}
	d.notify(storage.WatchEvent{Event: "update", Key: key})
	return nil
}

func (d *Driver) Del(_ context.Context, key string) error {
	d.m.Delete(key)
	d.notify(storage.WatchEvent{Event: "remove", Key: key})
	return nil
}

func (d *Driver) Keys(_ context.Context, base string) ([]string, error) {
	var keys []string
	d.m.Range(func(k string, _ *storage.Item) bool {
		if base == "" || strings.HasPrefix(k, base) {
			keys = append(keys, k)
		}
		return true
	})
	return keys, nil
}

func (d *Driver) Clear(_ context.Context, base string) error {
	var keys []string
	d.m.Range(func(k string, _ *storage.Item) bool {
		if base == "" || strings.HasPrefix(k, base) {
			keys = append(keys, k)
		}
		return true
	})
	for _, k := range keys {
		d.m.Delete(k)
		d.notify(storage.WatchEvent{Event: "remove", Key: k})
	}
	return nil
}

func (d *Driver) Close() error { return nil }

func (d *Driver) Watch(ctx context.Context) (<-chan storage.WatchEvent, error) {
	ch := make(chan storage.WatchEvent, 16)

	d.watchMu.Lock()
	d.watchers = append(d.watchers, ch)
	d.watchMu.Unlock()

	go func() {
		<-ctx.Done()
		d.watchMu.Lock()
		for i, w := range d.watchers {
			if w == ch {
				d.watchers = append(d.watchers[:i], d.watchers[i+1:]...)
				break
			}
		}
		d.watchMu.Unlock()
	}()

	return ch, nil
}

func (d *Driver) notify(e storage.WatchEvent) {
	d.watchMu.Lock()
	for _, ch := range d.watchers {
		select {
		case ch <- e:
		default:
		}
	}
	d.watchMu.Unlock()
}
