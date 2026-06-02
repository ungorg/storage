package httpdriver

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"codeberg.org/ungo/storage"
)

// probeWatch sends a HEAD request to the watch endpoint to check support.
func (d *Driver) probeWatch(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, d.watchURL(""), nil)
	if err != nil {
		return err
	}
	resp, err := d.c.Do(req)
	if err != nil {
		return err
	}
	drainAndClose(resp.Body)

	if resp.StatusCode == http.StatusNotImplemented {
		return storage.ErrNotSupported
	}
	return nil
}

func (d *Driver) streamSSE(ctx context.Context, out chan<- storage.WatchEvent, connected chan<- error) {
	lastEventID := ""
	backoff := 1 * time.Second
	const maxBackoff = 30 * time.Second
	first := true

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		err := d.connectAndRead(ctx, out, &lastEventID, connected, &first)
		if err == nil || ctx.Err() != nil {
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (d *Driver) connectAndRead(
	ctx context.Context,
	out chan<- storage.WatchEvent,
	lastEventID *string,
	connected chan<- error,
	first *bool,
) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.watchURL(""), nil)
	if err != nil {
		if *first {
			connected <- err
			*first = false
		}
		return err
	}

	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")
	for k, v := range d.opts.Headers {
		req.Header.Set(k, v)
	}
	if *lastEventID != "" {
		req.Header.Set("Last-Event-ID", *lastEventID)
	}

	resp, err := d.c.Do(req)
	if err != nil {
		if *first {
			connected <- err
			*first = false
		}
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotImplemented {
		err = storage.ErrNotSupported
		if *first {
			connected <- err
			*first = false
		}
		return err
	}
	if resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("sse: unexpected status %d", resp.StatusCode)
		if *first {
			connected <- err
			*first = false
		}
		return err
	}

	// Headers received — connection is open. Signal the caller.
	if *first {
		connected <- nil
		*first = false
	}

	return d.parseSSE(ctx, resp.Body, out, lastEventID)
}

// parseSSE reads the SSE stream line by line and dispatches events.
func (d *Driver) parseSSE(ctx context.Context, body io.Reader, out chan<- storage.WatchEvent, lastEventID *string) error {
	scanner := bufio.NewScanner(body)

	var (
		eventType string
		dataLines []string
		eventID   string
	)

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		line := scanner.Text()

		switch {
		case line == "":
			if len(dataLines) == 0 {
				eventType = ""
				dataLines = dataLines[:0]
				eventID = ""
				continue
			}

			if eventType == "close" {
				return nil
			}

			data := strings.Join(dataLines, "\n")
			var e storage.WatchEvent
			if err := json.Unmarshal([]byte(data), &e); err == nil {
				if eventID != "" {
					*lastEventID = eventID
				}
				select {
				case out <- e:
				case <-ctx.Done():
					return nil
				}
			}

			eventType = ""
			dataLines = dataLines[:0]
			eventID = ""

		case strings.HasPrefix(line, ":"):

		case strings.HasPrefix(line, "id:"):
			eventID = strings.TrimSpace(strings.TrimPrefix(line, "id:"))

		case strings.HasPrefix(line, "event:"):
			eventType = strings.TrimSpace(strings.TrimPrefix(line, "event:"))

		case strings.HasPrefix(line, "data:"):
			dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
	}

	return scanner.Err()
}

func (d *Driver) watchURL(base string) string {
	u := d.opts.Base + "/_watch"
	if base != "" {
		u += "?base=" + base
	}
	return u
}
