// Package web serves the GuideFlow dashboard: an embedded single-page app,
// a Server-Sent-Events stream of fleet snapshots and live frame events, and
// JSON control endpoints that drive the simulation.
package web

import (
	"context"
	"encoding/json"
	"io/fs"
	"log"
	"net/http"
	"sync"
	"time"

	"guideflow/internal/fleet"
	"guideflow/internal/mux"
)

// Hub keeps a per-connection ring of recent frame events and fans live
// events out to SSE subscribers.
type Hub struct {
	mu    sync.RWMutex
	rings map[string][]mux.FrameEvent
	subs  map[*sub]struct{}
}

type sub struct {
	connID string
	ch     chan mux.FrameEvent
}

// NewHub creates an empty hub.
func NewHub() *Hub {
	return &Hub{rings: map[string][]mux.FrameEvent{}, subs: map[*sub]struct{}{}}
}

// Publish implements the fleet FrameSink.
func (h *Hub) Publish(ev mux.FrameEvent) {
	h.mu.Lock()
	ring := h.rings[ev.ConnID]
	ring = append(ring, ev)
	if len(ring) > 320 {
		ring = ring[len(ring)-320:]
	}
	h.rings[ev.ConnID] = ring
	var targets []*sub
	for s := range h.subs {
		if s.connID == ev.ConnID {
			targets = append(targets, s)
		}
	}
	h.mu.Unlock()
	for _, s := range targets {
		select {
		case s.ch <- ev:
		default: // slow browser: drop live event; snapshot ring still has it
		}
	}
}

// Tail returns the last n frame events for a connection.
func (h *Hub) Tail(connID string, n int) []mux.FrameEvent {
	h.mu.RLock()
	defer h.mu.RUnlock()
	ring := h.rings[connID]
	if len(ring) > n {
		ring = ring[len(ring)-n:]
	}
	out := make([]mux.FrameEvent, len(ring))
	copy(out, ring)
	return out
}

func (h *Hub) subscribe(connID string) *sub {
	s := &sub{connID: connID, ch: make(chan mux.FrameEvent, 256)}
	h.mu.Lock()
	h.subs[s] = struct{}{}
	h.mu.Unlock()
	return s
}

func (h *Hub) unsubscribe(s *sub) {
	h.mu.Lock()
	delete(h.subs, s)
	h.mu.Unlock()
	close(s.ch)
}

// Server is the dashboard HTTP server.
type Server struct {
	addr  string
	fleet *fleet.Fleet
	hub   *Hub
	http  *http.Server
}

// NewServer builds the dashboard server.
func NewServer(addr string, f *fleet.Fleet, hub *Hub, staticFS fs.FS) *Server {
	ws := &Server{addr: addr, fleet: f, hub: hub}
	muxHTTP := http.NewServeMux()
	muxHTTP.HandleFunc("GET /api/state", ws.handleState)
	muxHTTP.HandleFunc("GET /api/events", ws.handleEvents)
	muxHTTP.HandleFunc("POST /api/control", ws.handleControl)
	muxHTTP.HandleFunc("POST /api/cases", ws.handleCases)

	staticSub, err := fs.Sub(staticFS, "static")
	if err != nil {
		log.Fatalf("web: embedded static dir: %v", err)
	}
	muxHTTP.Handle("GET /", http.FileServer(http.FS(staticSub)))

	ws.http = &http.Server{Addr: addr, Handler: logRequests(muxHTTP), ReadHeaderTimeout: 10 * time.Second}
	return ws
}

// Run starts serving and blocks until ctx is done or the server fails.
func (s *Server) Run(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		log.Printf("dashboard listening on http://%s", s.addr)
		if err := s.http.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.http.Shutdown(shutdownCtx)
		return nil
	case err := <-errCh:
		return err
	}
}

func logRequests(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	conn := r.URL.Query().Get("conn")
	writeJSON(w, s.fleet.Snapshot(conn, s.hub.Tail))
}

func (s *Server) handleControl(w http.ResponseWriter, r *http.Request) {
	var req fleet.ControlRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json: "+err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.fleet.Control(req); err != nil {
		writeJSON(w, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, map[string]any{"ok": true})
}

func (s *Server) handleCases(w http.ResponseWriter, r *http.Request) {
	// The targeted cases spin up isolated links; allow enough time.
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	results := fleet.RunFeatureCases()
	writeJSON(w, map[string]any{"cases": results, "pass": allCasesPass(results)})
}

func allCasesPass(cs []fleet.CaseResult) bool {
	for _, c := range cs {
		if !c.OK {
			return false
		}
	}
	return true
}

// handleEvents streams snapshots at 4 Hz and frame events live.
func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	conn := r.URL.Query().Get("conn")
	if conn == "" {
		http.Error(w, "conn query parameter required", http.StatusBadRequest)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	sub := s.hub.subscribe(conn)
	defer s.hub.unsubscribe(sub)

	sendSnapshot := func() {
		snap := s.fleet.Snapshot(conn, s.hub.Tail)
		data, _ := json.Marshal(snap)
		_, _ = w.Write([]byte("event: snapshot\ndata: "))
		_, _ = w.Write(data)
		_, _ = w.Write([]byte("\n\n"))
		flusher.Flush()
	}
	sendSnapshot()

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-sub.ch:
			data, _ := json.Marshal(ev)
			_, _ = w.Write([]byte("event: frame\ndata: "))
			_, _ = w.Write(data)
			_, _ = w.Write([]byte("\n\n"))
			flusher.Flush()
		case <-ticker.C:
			sendSnapshot()
		}
	}
}
