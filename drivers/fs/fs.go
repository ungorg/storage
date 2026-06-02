package fs

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"codeberg.org/ungo/storage"
	"github.com/fsnotify/fsnotify"
)

const metaSuffix = ".meta.json"

type Options struct {
	ReadOnly bool
}

type Driver struct {
	root     string
	opts     Options
	mu       sync.RWMutex
	watchMu  sync.Mutex
	watcher  *fsnotify.Watcher
	watchers []chan storage.WatchEvent
}

func New(root string, opts ...Options) *Driver {
	o := Options{}
	if len(opts) > 0 {
		o = opts[0]
	}
	return &Driver{root: root, opts: o}
}

func (d *Driver) Has(_ context.Context, key string) (bool, error) {
	_, err := os.Stat(d.keyToPath(key))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (d *Driver) Get(_ context.Context, key string) (*storage.Item, error) {
	p := d.keyToPath(key)

	data, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}

	var meta storage.Meta
	if raw, err := os.ReadFile(metaPath(p)); err == nil {
		_ = json.Unmarshal(raw, &meta)
	}

	return &storage.Item{Value: data, Meta: meta}, nil
}

func (d *Driver) Set(_ context.Context, key string, value []byte, meta storage.Meta) error {
	if d.opts.ReadOnly {
		return errors.New("fs driver: read-only")
	}

	p := d.keyToPath(key)

	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if err := writeAtomic(p, value); err != nil {
		return err
	}

	if raw, err := json.Marshal(meta); err == nil {
		_ = writeAtomic(metaPath(p), raw)
	}

	return nil
}

func (d *Driver) Del(_ context.Context, key string) error {
	if d.opts.ReadOnly {
		return errors.New("fs driver: read-only")
	}

	p := d.keyToPath(key)

	d.mu.Lock()
	defer d.mu.Unlock()

	if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	_ = os.Remove(metaPath(p))
	return nil
}

func (d *Driver) Keys(_ context.Context, base string) ([]string, error) {
	searchRoot := d.root
	if base != "" {
		searchRoot = d.keyToPath(base)
	}

	var keys []string

	err := filepath.WalkDir(searchRoot, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return filepath.SkipAll
			}
			return err
		}
		if entry.IsDir() || isMeta(path) {
			return nil
		}
		keys = append(keys, d.pathToKey(path))
		return nil
	})

	return keys, err
}

func (d *Driver) Clear(_ context.Context, base string) error {
	if d.opts.ReadOnly {
		return errors.New("fs driver: read-only")
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if base == "" {
		entries, err := os.ReadDir(d.root)
		if err != nil {
			return err
		}
		for _, e := range entries {
			os.RemoveAll(filepath.Join(d.root, e.Name()))
		}
		return nil
	}

	return os.RemoveAll(d.keyToPath(base))
}

func (d *Driver) Close() error {
	d.watchMu.Lock()
	if d.watcher != nil {
		d.watcher.Close()
		d.watcher = nil
	}
	d.watchers = nil
	d.watchMu.Unlock()
	return nil
}

func (d *Driver) Watch(ctx context.Context) (<-chan storage.WatchEvent, error) {
	ch := make(chan storage.WatchEvent, 16)

	d.watchMu.Lock()
	d.watchers = append(d.watchers, ch)

	if d.watcher == nil {
		w, err := fsnotify.NewWatcher()
		if err != nil {
			d.watchMu.Unlock()
			return nil, err
		}
		d.watcher = w

		os.MkdirAll(d.root, 0o755)

		filepath.WalkDir(d.root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return filepath.SkipDir
			}
			if entry.IsDir() {
				w.Add(path)
			}
			return nil
		})

		go d.watchLoop()
	}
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

func (d *Driver) watchLoop() {
	for {
		select {
		case event, ok := <-d.watcher.Events:
			if !ok {
				return
			}
			d.handleEvent(event)
		case _, ok := <-d.watcher.Errors:
			if !ok {
				return
			}
		}
	}
}

func (d *Driver) handleEvent(event fsnotify.Event) {
	name := event.Name

	if isTempFile(name) || isMeta(name) {
		return
	}

	if info, err := os.Stat(name); err == nil && info.IsDir() {
		if event.Has(fsnotify.Create) {
			d.watcher.Add(name)
		}
		return
	}

	key := d.pathToKey(name)

	var e storage.WatchEvent
	switch {
	case event.Has(fsnotify.Create) || event.Has(fsnotify.Write):
		e = storage.WatchEvent{Event: "update", Key: key}
	case event.Has(fsnotify.Remove):
		e = storage.WatchEvent{Event: "remove", Key: key}
	case event.Has(fsnotify.Rename):
		e = storage.WatchEvent{Event: "update", Key: key}
	default:
		return
	}

	d.watchMu.Lock()
	for _, w := range d.watchers {
		select {
		case w <- e:
		default:
		}
	}
	d.watchMu.Unlock()
}

func isTempFile(name string) bool {
	return strings.HasPrefix(filepath.Base(name), ".tmp-")
}

func (d *Driver) keyToPath(key string) string {
	safe := filepath.Join(string(filepath.Separator), filepath.FromSlash(key))
	return filepath.Join(d.root, safe)
}

func (d *Driver) pathToKey(path string) string {
	rel, _ := filepath.Rel(d.root, path)
	return filepath.ToSlash(rel)
}

func metaPath(valuePath string) string {
	return valuePath + metaSuffix
}

func isMeta(path string) bool {
	return strings.HasSuffix(path, metaSuffix)
}
