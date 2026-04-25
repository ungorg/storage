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
)

const metaSuffix = ".meta.json"

type Options struct {
	ReadOnly bool
}

type Driver struct {
	root string
	opts Options
	mu   sync.RWMutex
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

func (d *Driver) Close() error { return nil }

func (d *Driver) Watch(_ context.Context) (<-chan storage.WatchEvent, error) {
	return nil, storage.ErrNotSupported // todo
}

// keyToPath converts a storage key to an absolute file path.
func (d *Driver) keyToPath(key string) string {
	safe := filepath.Join(string(filepath.Separator), filepath.FromSlash(key))
	return filepath.Join(d.root, safe)
}

// pathToKey is the inverse: strips root prefix and converts to forward-slash key.
func (d *Driver) pathToKey(path string) string {
	rel, _ := filepath.Rel(d.root, path)
	return filepath.ToSlash(rel)
}

func metaPath(valuePath string) string {
	return valuePath + metaSuffix
}

// isMeta reports whether a path is a sidecar meta file
func isMeta(path string) bool {
	return strings.HasSuffix(path, metaSuffix)
}
