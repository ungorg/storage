package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"codeberg.org/ungo/storage"
)

type AuthRequest struct {
	Key   string
	Type  string // "read" | "write" | "delete"
	Event string // "getItem" | "setItem" | "removeItem" | "getKeys" | "clear"
}

type Options struct {
	// Authorize is called before every operation.
	Authorize func(r *http.Request, req AuthRequest) error
}

type Server struct {
	storage *storage.Storage
	opts    Options
}

func New(storage *storage.Storage, opts Options) *Server {
	return &Server{storage: storage, opts: opts}
}

// Handler returns an http.Handler you can mount anywhere.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handle)
	mux.HandleFunc("/_watch", s.handleWatch)
	return mux
}

// ListenAndServe is a convenience wrapper.
func (s *Server) ListenAndServe(addr string) error {
	return http.ListenAndServe(addr, s.Handler())
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	key := strings.Trim(r.URL.Path, "/")
	isList := key == "" || strings.HasSuffix(r.URL.Path, "/") || strings.HasSuffix(key, ":")
	isBinary := r.Header.Get("Accept") == "application/octet-stream" ||
		r.Header.Get("Content-Type") == "application/octet-stream"

	ctx := r.Context()

	switch r.Method {

	case http.MethodGet:
		if isList {
			s.handleGetKeys(ctx, w, r, key)
		} else if isBinary {
			s.handleGetRaw(ctx, w, r, key)
		} else {
			s.handleGetItem(ctx, w, r, key)
		}

	case http.MethodHead:
		s.handleHas(ctx, w, r, key)

	case http.MethodPut:
		if isBinary {
			s.handleSetRaw(ctx, w, r, key)
		} else {
			s.handleSetItem(ctx, w, r, key)
		}

	case http.MethodDelete:
		if isList {
			s.handleClear(ctx, w, r, key)
		} else {
			s.handleDel(ctx, w, r, key)
		}

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) authorize(w http.ResponseWriter, r *http.Request, req AuthRequest) bool {
	if s.opts.Authorize == nil {
		return true
	}
	if err := s.opts.Authorize(r, req); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return false
	}
	return true
}

func (s *Server) handleGetItem(ctx context.Context, w http.ResponseWriter, r *http.Request, key string) {
	if !s.authorize(w, r, AuthRequest{Key: key, Type: "read", Event: "getItem"}) {
		return
	}
	raw, err := s.storage.GetRaw(ctx, key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if raw == nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(raw)
}

func (s *Server) handleGetRaw(ctx context.Context, w http.ResponseWriter, r *http.Request, key string) {
	if !s.authorize(w, r, AuthRequest{Key: key, Type: "read", Event: "getItem"}) {
		return
	}
	raw, err := s.storage.GetRaw(ctx, key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if raw == nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(raw)
}

func (s *Server) handleGetKeys(ctx context.Context, w http.ResponseWriter, r *http.Request, base string) {
	if !s.authorize(w, r, AuthRequest{Key: base, Type: "read", Event: "getKeys"}) {
		return
	}
	keys, err := s.storage.Keys(ctx, base)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(keys)
}

func (s *Server) handleHas(ctx context.Context, w http.ResponseWriter, r *http.Request, key string) {
	if !s.authorize(w, r, AuthRequest{Key: key, Type: "read", Event: "hasItem"}) {
		return
	}
	exists, err := s.storage.Has(ctx, key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleSetItem(ctx context.Context, w http.ResponseWriter, r *http.Request, key string) {
	if !s.authorize(w, r, AuthRequest{Key: key, Type: "write", Event: "setItem"}) {
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.storage.SetRaw(ctx, key, body); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Write([]byte("OK"))
}

func (s *Server) handleSetRaw(ctx context.Context, w http.ResponseWriter, r *http.Request, key string) {
	s.handleSetItem(ctx, w, r, key)
}

func (s *Server) handleDel(ctx context.Context, w http.ResponseWriter, r *http.Request, key string) {
	if !s.authorize(w, r, AuthRequest{Key: key, Type: "delete", Event: "removeItem"}) {
		return
	}
	if err := s.storage.Del(ctx, key); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Write([]byte("OK"))
}

func (s *Server) handleClear(ctx context.Context, w http.ResponseWriter, r *http.Request, base string) {
	if !s.authorize(w, r, AuthRequest{Key: base, Type: "delete", Event: "clear"}) {
		return
	}
	if err := s.storage.Clear(ctx, base); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Write([]byte("OK"))
}

func (s *Server) handleWatch(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}

	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	base := r.URL.Query().Get("base")

	if !s.authorize(w, r, AuthRequest{Key: base, Type: "read", Event: "watch"}) {
		return
	}

	events, err := s.storage.Watch(r.Context(), base)
	if err != nil {
		if errors.Is(err, storage.ErrNotSupported) {
			http.Error(w, "watch not supported", http.StatusNotImplemented)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	fmt.Fprintf(w, ": connected\n\n")
	flusher.Flush()

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {

		case <-r.Context().Done():
			return

		case <-ticker.C:
			fmt.Fprintf(w, ": ping\n\n")
			flusher.Flush()

		case e, ok := <-events:
			if !ok {
				fmt.Fprintf(w, "event: close\ndata: {}\n\n")
				flusher.Flush()
				return
			}

			data, err := json.Marshal(e)
			if err != nil {
				continue
			}

			fmt.Fprintf(w, "id: %s\nevent: %s\ndata: %s\n\n",
				e.Key, e.Event, data)
			flusher.Flush()
		}
	}
}
