package httpdriver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"codeberg.org/ungo/storage"
)

type Options struct {
	// Base is the server endpoint, e.g. "http://localhost:8080/storage"
	Base string

	// Headers are sent with every request (e.g. authorization).
	Headers map[string]string

	// HTTPClient allows injecting a custom client (timeouts, transport, etc.)
	HTTPClient *http.Client
}

type Driver struct {
	opts Options
	c    *http.Client
}

func New(opts Options) *Driver {
	c := opts.HTTPClient
	if c == nil {
		c = http.DefaultClient
	}
	opts.Base = strings.TrimSuffix(opts.Base, "/")
	return &Driver{opts: opts, c: c}
}

func (d *Driver) url(key string) string {
	if key == "" {
		return d.opts.Base + "/"
	}
	return d.opts.Base + "/" + key
}

func (d *Driver) req(ctx context.Context, method, url string, body []byte, headers map[string]string) (*http.Response, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, url, bodyReader)
	if err != nil {
		return nil, err
	}

	for k, v := range d.opts.Headers {
		req.Header.Set(k, v)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	return d.c.Do(req)
}

func drainAndClose(r io.ReadCloser) {
	io.Copy(io.Discard, r)
	r.Close()
}

func (d *Driver) Has(ctx context.Context, key string) (bool, error) {
	resp, err := d.req(ctx, http.MethodHead, d.url(key), nil, nil)
	if err != nil {
		return false, err
	}
	drainAndClose(resp.Body)

	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	default:
		return false, fmt.Errorf("http driver: has: unexpected status %d", resp.StatusCode)
	}
}

func (d *Driver) Get(ctx context.Context, key string) (*storage.Item, error) {
	resp, err := d.req(ctx, http.MethodGet, d.url(key), nil, nil)
	if err != nil {
		return nil, err
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http driver: get: unexpected status %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return &storage.Item{Value: data}, nil
}

func (d *Driver) Set(ctx context.Context, key string, value []byte, _ storage.Meta) error {
	resp, err := d.req(ctx, http.MethodPut, d.url(key), value, map[string]string{
		"Content-Type": "application/json",
	})
	if err != nil {
		return err
	}
	drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("http driver: set: unexpected status %d", resp.StatusCode)
	}
	return nil
}

func (d *Driver) SetRaw(ctx context.Context, key string, value []byte) error {
	resp, err := d.req(ctx, http.MethodPut, d.url(key), value, map[string]string{
		"Content-Type": "application/octet-stream",
		"Accept":       "application/octet-stream",
	})
	if err != nil {
		return err
	}
	drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("http driver: set raw: unexpected status %d", resp.StatusCode)
	}
	return nil
}

func (d *Driver) Del(ctx context.Context, key string) error {
	resp, err := d.req(ctx, http.MethodDelete, d.url(key), nil, nil)
	if err != nil {
		return err
	}
	drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("http driver: del: unexpected status %d", resp.StatusCode)
	}
	return nil
}

func (d *Driver) Keys(ctx context.Context, base string) ([]string, error) {
	u := d.opts.Base + "/" + strings.TrimSuffix(base, "/") + "/"

	resp, err := d.req(ctx, http.MethodGet, u, nil, nil)
	if err != nil {
		return nil, err
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http driver: keys: unexpected status %d", resp.StatusCode)
	}

	var keys []string
	if err := json.NewDecoder(resp.Body).Decode(&keys); err != nil {
		return nil, err
	}
	return keys, nil
}

func (d *Driver) Clear(ctx context.Context, base string) error {
	u := d.opts.Base + "/" + strings.TrimSuffix(base, "/") + "/"

	resp, err := d.req(ctx, http.MethodDelete, u, nil, nil)
	if err != nil {
		return err
	}
	drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("http driver: clear: unexpected status %d", resp.StatusCode)
	}
	return nil
}

func (d *Driver) Close() error { return nil }

func (d *Driver) Watch(ctx context.Context) (<-chan storage.WatchEvent, error) {
	if err := d.probeWatch(ctx); err != nil {
		return nil, err
	}

	out := make(chan storage.WatchEvent, 32)
	connected := make(chan error, 1)

	go func() {
		defer close(out)
		d.streamSSE(ctx, out, connected)
	}()

	// Block until the SSE connection is confirmed open (headers received)
	// or fails immediately.
	if err := <-connected; err != nil {
		return nil, err
	}

	return out, nil
}
