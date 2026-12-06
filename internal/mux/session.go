// Package mux implements the multiplexed session core shared by the GuideFlow
// server and client: one framed byte connection, a registry of streams, the
// per-stream flow-control ledgers, and wire-order frame observation.
package mux

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"guideflow/internal/proto"
)

// ChunkPayload is the maximum DATA payload per frame. Small chunks keep
// high-priority audio out of head-of-line blocking behind a large image.
const ChunkPayload = 2048

// FrameEvent is one frame actually written to (or read from) a connection.
// It is the source for the dashboard's interleaving trace.
type FrameEvent struct {
	ConnID   string    `json:"connId"`
	Dir      string    `json:"dir"` // "c2s" or "s2c" from the connection's perspective
	Seq      uint64    `json:"seq"` // per direction, monotonic wire ordinal
	T        float64   `json:"t"`   // seconds since the fleet epoch
	At       time.Time `json:"-"`
	Type     uint8     `json:"type"`
	TypeName string    `json:"typeName"`
	StreamID uint32    `json:"streamId"`
	Payload  int       `json:"payload"`
	Wire     int       `json:"wire"` // total on-wire bytes (header + payload)
	WireMs   float64   `json:"wireMs"`
	Read     bool      `json:"read,omitempty"` // true for frames received by this endpoint
}

// StreamState is the lifecycle state of a stream.
type StreamState int32

const (
	StNew       StreamState = 0 // registered, source/setup in progress
	StReady     StreamState = 1 // response phase open; scheduler may send DATA
	StDone      StreamState = 2 // terminal: completed (END seen/sent)
	StCancelled StreamState = 3 // cancelled by the receiver/client
	StReplaced  StreamState = 4 // superseded by a new language group
	StRejected  StreamState = 5 // push rejected by client
	StFailed    StreamState = 6 // error / dependency failure
)

func (s StreamState) String() string {
	switch s {
	case StNew:
		return "new"
	case StReady:
		return "active"
	case StDone:
		return "done"
	case StCancelled:
		return "cancelled"
	case StReplaced:
		return "replaced"
	case StRejected:
		return "rejected"
	case StFailed:
		return "failed"
	default:
		return "?"
	}
}

// Terminal reports whether the stream has reached a final state.
func (s StreamState) Terminal() bool {
	return s >= StDone
}

// Stream holds the per-request ledger. Both endpoints keep their own Stream
// instance for the same stream ID; the fleet auditor pairs them.
type Stream struct {
	ID      uint32
	Session *Session

	Key   string
	Lang  string
	Group string
	Kind  string // audio | image | subtitle | text | push

	Priority atomic.Uint32 // 0..255
	Weight   atomic.Uint32 // 1..65535
	Deps     []uint32

	State atomic.Int32 // StreamState

	// --- sender-side ledger (server writes DATA) ---
	SendWindow   atomic.Uint64 // latest absolute grant M known from receiver
	Sent         atomic.Uint64 // payload bytes of DATA frames written
	PeerRecv     atomic.Uint64 // latest Received reported by the receiver
	WinUpdateCnt atomic.Uint64 // WINDOW_SET frames received (sender side)
	DataSize     uint64        // total resource payload size (immutable)
	Push         bool          // server-initiated push stream (even ID)

	// --- receiver-side ledger (client receives DATA) ---
	Margin      atomic.Uint64 // B: configured receive margin (adjustable)
	Advertised  atomic.Uint64 // last absolute M sent in WINDOW_SET
	Received    atomic.Uint64 // payload bytes parsed from DATA frames
	Consumed    atomic.Uint64 // payload bytes drained/consumed by upper layer
	WindowCount atomic.Uint64 // WINDOW_SET frames sent (receiver side)

	// --- metrics ---
	CreatedAt   time.Time
	FirstDataNs atomic.Int64 // unix nano of first DATA frame write/read
	FinishedNs  atomic.Int64
	StarveNs    atomic.Int64 // sender time spent ready-but-credit-empty
	FrameCount  atomic.Uint64
	DataFrames  atomic.Uint64

	// Receiver assembly state (client side).
	recvMu  sync.Mutex
	RecvBuf []byte
}

// Credit returns sender-remaining quota = known window - sent. May be negative
// after the receiver lowers the margin below bytes already sent.
func (st *Stream) Credit() int64 {
	return int64(st.SendWindow.Load()) - int64(st.Sent.Load())
}

// ReceiverFree returns the receiver's current free buffer capacity:
// M - Received = Margin - (Received - Consumed).
func (st *Stream) ReceiverFree() int64 {
	return int64(st.Advertised.Load()) - int64(st.Received.Load())
}

// Buffered returns bytes arrived but not yet consumed by the upper layer.
func (st *Stream) Buffered() uint64 {
	r := st.Received.Load()
	c := st.Consumed.Load()
	if r <= c {
		return 0
	}
	return r - c
}

// DepsSatisfied reports whether every dependency stream on this session is
// done. A dependency that ended non-completed counts as failed for the
// dependent (the caller decides how to fail it).
func (st *Stream) DepsSatisfied() (ok bool, failedDep uint32) {
	for _, d := range st.Deps {
		dep := st.Session.GetStream(d)
		if dep == nil {
			return false, d // dependency not (yet) registered
		}
		switch StreamState(dep.State.Load()) {
		case StDone:
			continue
		case StNew, StReady:
			return false, 0
		default:
			return false, d // cancelled/replaced/failed/rejected
		}
	}
	return true, 0
}

// SessionConfig configures a Session.
type SessionConfig struct {
	ID      string
	Role    string // "client" or "server"
	Conn    io.ReadWriteCloser
	Epoch   time.Time
	Sink    func(FrameEvent)
	OnFrame func(s *Session, f *proto.Frame)
	OnClose func(s *Session, err error)
}

// Session is one multiplexed connection endpoint.
type Session struct {
	ID      string
	Role    string
	Conn    io.ReadWriteCloser
	Epoch   time.Time
	Sink    func(FrameEvent)
	OnFrame func(s *Session, f *proto.Frame)
	OnClose func(s *Session, err error)

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Single writer goroutine owns all conn writes. DATA frames queue on
	// dataCh (the scheduler paces itself by waiting for each write); every
	// other frame (control / prelude / trailers / acks) goes to ctrlCh which
	// the writer drains with priority, so setup/control frames are not stuck
	// behind a queue of data chunks — at most one chunk already being
	// serialized is head-of-line.
	dataCh chan writeReq
	ctrlCh chan writeReq
	txSeq  uint64

	// reader health for diagnostics (a dead reader silently stops applying
	// incoming window/cancel/control frames).
	readerAlive atomic.Bool
	readErrMu   sync.Mutex
	readErr     error

	mu      sync.Mutex
	streams map[uint32]*Stream
	closed  bool

	// wake is signalled whenever stream state changes that may unblock the
	// server scheduler (window updates, cancel, priority).
	Wake chan struct{}
}

// writeReq is one frame handed to the single writer goroutine.
type writeReq struct {
	f    *proto.Frame
	done chan error
}

// NewSession creates a session without starting its loops.
func NewSession(cfg SessionConfig) *Session {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Session{
		ID: cfg.ID, Role: cfg.Role, Conn: cfg.Conn, Epoch: cfg.Epoch,
		Sink: cfg.Sink, OnFrame: cfg.OnFrame, OnClose: cfg.OnClose,
		ctx: ctx, cancel: cancel,
		streams: make(map[uint32]*Stream),
		Wake:    make(chan struct{}, 1),
		dataCh:  make(chan writeReq, 4),
		ctrlCh:  make(chan writeReq, 64),
	}
	if s.Epoch.IsZero() {
		s.Epoch = time.Now()
	}
	return s
}

// Context returns the session lifecycle context.
func (s *Session) Context() context.Context { return s.ctx }

// Wakeup nudges a waiting sender loop.
func (s *Session) Wakeup() {
	select {
	case s.Wake <- struct{}{}:
	default:
	}
}

// Start launches the reader and writer goroutines.
func (s *Session) Start() {
	s.wg.Add(2)
	s.readerAlive.Store(true)
	go s.readLoop()
	go s.writeLoop()
}

// ReadStatus reports whether the frame reader is still running and the last
// error that ended it (if any).
func (s *Session) ReadStatus() (alive bool, lastErr string) {
	alive = s.readerAlive.Load()
	s.readErrMu.Lock()
	defer s.readErrMu.Unlock()
	if s.readErr != nil {
		lastErr = s.readErr.Error()
	}
	return
}

// Wait blocks until the reader loop exits.
func (s *Session) Wait() { s.wg.Wait() }

// Close shuts the session down and closes the underlying connection.
func (s *Session) Close() {
	s.cancel()
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	if c, ok := s.Conn.(interface{ Close() error }); ok {
		_ = c.Close()
	}
}

func (s *Session) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// AddStream registers a stream. New streams start in StNew.
func (s *Session) AddStream(id uint32) *Stream {
	st := &Stream{ID: id, Session: s, CreatedAt: time.Now()}
	st.Priority.Store(128)
	st.Weight.Store(1)
	st.State.Store(int32(StNew))
	s.mu.Lock()
	s.streams[id] = st
	s.mu.Unlock()
	return st
}

// GetStream returns the stream or nil.
func (s *Session) GetStream(id uint32) *Stream {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.streams[id]
}

// Streams returns a snapshot of all streams (for schedulers and snapshots).
func (s *Session) Streams() []*Stream {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Stream, 0, len(s.streams))
	for _, st := range s.streams {
		out = append(out, st)
	}
	return out
}

// SetState atomically transitions a stream and wakes the scheduler. Terminal
// states are sticky: a late prelude completing or a late trailer must never
// revive a stream that was already cancelled/replaced/failed (this closed a
// race where sendPrelude's final StReady overwrote a concurrent CANCEL).
func (s *Session) SetState(st *Stream, state StreamState) {
	if old := StreamState(st.State.Load()); old.Terminal() {
		s.Wakeup()
		return
	}
	st.State.Store(int32(state))
	if state.Terminal() {
		st.FinishedNs.Store(time.Now().UnixNano())
	}
	s.Wakeup()
}

func (s *Session) readLoop() {
	defer s.wg.Done()
	defer s.readerAlive.Store(false)
	var readSeq uint64
	for {
		f, err := proto.ReadFrame(s.Conn)
		if err != nil {
			s.readErrMu.Lock()
			s.readErr = err
			s.readErrMu.Unlock()
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrClosedPipe) {
				// Unexpected framing/transport error; report to the owner.
				if s.OnClose != nil {
					s.OnClose(s, err)
				}
			}
			return
		}
		readSeq++
		s.emit(f, readSeq, true, 0)
		if s.OnFrame != nil {
			func() {
				defer func() {
					if r := recover(); r != nil {
						// A bad handler must not kill the connection reader.
						_ = r
					}
				}()
				s.OnFrame(s, f)
			}()
		}
	}
}

// WriteFrame enqueues one frame to the single writer and waits until it has
// been serialized to the connection, so callers (the scheduler) keep exact
// pacing/accounting order. Safe for concurrent callers; control frames get
// priority over queued DATA chunks.
func (s *Session) WriteFrame(f *proto.Frame) error {
	req := writeReq{f: f, done: make(chan error, 1)}
	ch := s.ctrlCh
	if f.Type == proto.TypeData {
		ch = s.dataCh
	}
	select {
	case ch <- req:
	case <-s.ctx.Done():
		return io.ErrClosedPipe
	}
	select {
	case err := <-req.done:
		return err
	case <-s.ctx.Done():
		return io.ErrClosedPipe
	}
}

// writeLoop is the unique owner of conn writes and therefore of the on-wire
// frame order for this endpoint.
func (s *Session) writeLoop() {
	defer s.wg.Done()
	for {
		// Drain pending control frames first whenever possible.
		select {
		case req := <-s.ctrlCh:
			s.doWrite(req)
			continue
		default:
		}
		select {
		case <-s.ctx.Done():
			return
		case req := <-s.ctrlCh:
			s.doWrite(req)
		case req := <-s.dataCh:
			s.doWrite(req)
		}
	}
}

func (s *Session) doWrite(req writeReq) {
	frameBytes := req.f.Encode()
	start := time.Now()
	err := writeFull(s.Conn, frameBytes)
	wireMs := float64(time.Since(start).Microseconds()) / 1000.0
	if err == nil {
		s.txSeq++
		s.emit(req.f, s.txSeq, false, wireMs)
	}
	req.done <- err
}

func writeFull(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

// emit builds and dispatches a frame event. Dir is the connection-wide
// direction: this endpoint's transmits are c2s for the client role and s2c
// for the server role; receives are the opposite.
func (s *Session) emit(f *proto.Frame, seq uint64, read bool, wireMs float64) {
	if s.Sink == nil {
		return
	}
	dir := s.txDir()
	if read {
		if dir == "c2s" {
			dir = "s2c"
		} else {
			dir = "c2s"
		}
	}
	ev := FrameEvent{
		ConnID:   s.ID,
		Dir:      dir,
		Seq:      seq,
		T:        time.Since(s.Epoch).Seconds(),
		At:       time.Now(),
		Type:     f.Type,
		TypeName: proto.TypeName(f.Type),
		StreamID: f.StreamID,
		Payload:  len(f.Payload),
		Wire:     proto.HeaderSize + len(f.Payload),
		WireMs:   wireMs,
		Read:     read,
	}
	s.Sink(ev)
}

func (s *Session) txDir() string {
	if s.Role == "client" {
		return "c2s"
	}
	return "s2c"
}
