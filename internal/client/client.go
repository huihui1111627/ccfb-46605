// Package client implements the GuideFlow client endpoint: it opens requests
// on a multiplexed session, receives ordered hint/header/data/trailer
// sequences, drains data at a simulated slow-consumer rate and issues
// absolute window grants, and exposes cancel / priority / language-replace
// / push-reject controls.
package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"guideflow/internal/mux"
	"guideflow/internal/proto"
)

// HeaderEvent is one metadata delivery to the client upper layer, in wire order.
type HeaderEvent struct {
	Phase  string              `json:"phase"` // hint | headers | trailer
	Index  int                 `json:"index"`
	Fields []proto.HeaderField `json:"fields"`
	T      float64             `json:"t"`
}

// Result is the terminal outcome of a fully received request.
type Result struct {
	ConnID        string
	DeviceID      string
	StreamID      uint32
	Key           string
	Kind          string
	Lang          string
	Group         string
	Size          uint64
	TrailerSHA    string
	ComputedSHA   string
	ChecksumOK    bool
	Status        string
	HintCount     int
	HeaderFields  int
	TrailerFields int
	HintSeqOK     bool
	OrderOK       bool
	FirstByteMs   float64
	TotalMs       float64
	Got           []byte // assembled bytes (used by the self-test byte compare)
}

// Hooks lets the fleet observe client-side events.
type Hooks struct {
	OnResult      func(*Result)
	OnHeaderEvent func(connID string, ev HeaderEvent, st *mux.Stream)
	OnReplaceAck  func(connID string, ack proto.ReplaceAckMsg)
	OnPush        func(connID string, st *mux.Stream, msg proto.PushMsg, accepted bool, reason string)
	OnError       func(connID string, streamID uint32, code uint16, msg string)
	HasResource   func(key, sha string) bool
	PushDecider   func(msg proto.PushMsg) (accept bool, reason string)
}

// Config tunes the receiver behavior.
type Config struct {
	DeviceID      string
	ConnID        string
	Margin        uint64        // initial per-request receive margin B
	PushMargin    uint64        // margin granted for server-pushed streams
	DrainBps      float64       // slow-consumer drain rate per stream (bytes/s)
	GrantStep     uint64        // min absolute-window growth before a WINDOW_SET
	GrantMaxAge   time.Duration // force a grant at least this often
	PushPolicy    string        // missing-only | accept-all | reject-all
	DrainInterval time.Duration
}

// Client is one guide-device endpoint.
type Client struct {
	cfg   Config
	hooks Hooks
	sess  *mux.Session

	reqCount atomic.Uint32
	asm      sync.Map // uint32 -> *assembly

	grantMu   sync.Mutex
	lastGrant map[uint32]time.Time

	ctx    context.Context
	cancel context.CancelFunc
}

type assembly struct {
	mu       sync.Mutex
	got      []byte
	h        hash.Hash
	events   []HeaderEvent
	hintSeqs []int
	headers  []proto.HeaderField
	trailers []proto.HeaderField
	status   string
}

func newAssembly() *assembly {
	return &assembly{h: sha256.New()}
}

func (a *assembly) write(p []byte) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.got = append(a.got, p...)
	_, _ = a.h.Write(p)
}

func (a *assembly) addEvent(ev HeaderEvent) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, ev)
}

// New creates a client over conn. The session event sink is supplied by the
// fleet (frame trace hub).
func New(cfg Config, conn interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
}, epoch time.Time, sink func(mux.FrameEvent), hooks Hooks) *Client {
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{cfg: cfg, hooks: hooks, ctx: ctx, cancel: cancel, lastGrant: map[uint32]time.Time{}}
	if cfg.Margin == 0 {
		c.cfg.Margin = 64 << 10
	}
	if cfg.PushMargin == 0 {
		c.cfg.PushMargin = 64 << 10
	}
	if cfg.GrantStep == 0 {
		c.cfg.GrantStep = 4096
	}
	if cfg.GrantMaxAge == 0 {
		c.cfg.GrantMaxAge = 250 * time.Millisecond
	}
	if cfg.DrainInterval == 0 {
		c.cfg.DrainInterval = 20 * time.Millisecond
	}
	if cfg.PushPolicy == "" {
		c.cfg.PushPolicy = "missing-only"
	}
	c.sess = mux.NewSession(mux.SessionConfig{
		ID: cfg.ConnID, Role: "client", Conn: conn, Epoch: epoch,
		Sink: sink, OnFrame: c.handle,
	})
	return c
}

// Session exposes the underlying mux session (snapshots/auditor).
func (c *Client) Session() *mux.Session { return c.sess }

// Start launches the session loops, sends HELLO and starts the drainer.
func (c *Client) Start() {
	c.sess.Start() // writer/reader must run before any WriteFrame
	_ = c.sess.WriteFrame(&proto.Frame{
		Type: proto.TypeHello, StreamID: 0,
		Payload: proto.HelloMsg{DeviceID: c.cfg.DeviceID, ProtoVer: proto.Version, MaxFrame: uint32(mux.ChunkPayload)}.Encode(),
	})
	go c.drainLoop()
}

// Close stops the client.
func (c *Client) Close() {
	c.cancel()
	c.sess.Close()
}

// RequestSpec is what the upper layer asks for.
type RequestSpec struct {
	Key      string
	Lang     string
	Group    string
	Priority uint8
	Weight   uint16
	Margin   uint64 // 0 => Config.Margin
	Deps     []uint32
}

// Request opens a new client-owned stream (odd ID) and sends REQUEST.
func (c *Client) Request(spec RequestSpec) (*mux.Stream, error) {
	n := c.reqCount.Add(1)
	id := 2*n - 1 // client-owned odd stream IDs
	margin := spec.Margin
	if margin == 0 {
		margin = c.cfg.Margin
	}
	st := c.sess.AddStream(id)
	st.Key = spec.Key
	st.Kind = protoKind(spec.Key)
	st.Lang = spec.Lang
	st.Group = spec.Group
	st.Deps = append([]uint32(nil), spec.Deps...)
	st.Priority.Store(uint32(spec.Priority))
	if spec.Weight > 0 {
		st.Weight.Store(uint32(spec.Weight))
	} else {
		st.Weight.Store(1)
	}
	st.Margin.Store(margin)
	st.Advertised.Store(margin) // the REQUEST itself carries the first grant
	st.State.Store(int32(mux.StNew))
	c.asm.Store(id, newAssembly())

	msg := proto.RequestMsg{
		Key: spec.Key, Lang: spec.Lang, Group: spec.Group,
		Priority: spec.Priority, Weight: spec.Weight,
		InitialWindow: margin, Deps: spec.Deps,
	}
	if err := c.sess.WriteFrame(&proto.Frame{Type: proto.TypeRequest, StreamID: id, Payload: msg.Encode()}); err != nil {
		return nil, err
	}
	return st, nil
}

// SetMargin adjusts the receiver margin B for a stream mid-transfer and sends
// an absolute WINDOW_SET so the sender applies the new-old delta. A new
// ceiling below the sender's Sent makes its credit negative → it stalls.
func (c *Client) SetMargin(id uint32, margin uint64) error {
	st := c.sess.GetStream(id)
	if st == nil {
		return fmt.Errorf("client: unknown stream %d", id)
	}
	st.Margin.Store(margin)
	return c.grant(st, true)
}

// ChangePriority sends a PRIORITY frame (priority and weight) mid-flight.
func (c *Client) ChangePriority(id uint32, prio uint8, weight uint16) error {
	st := c.sess.GetStream(id)
	if st != nil {
		st.Priority.Store(uint32(prio))
		if weight > 0 {
			st.Weight.Store(uint32(weight))
		}
	}
	return c.sess.WriteFrame(&proto.Frame{
		Type: proto.TypePriority, StreamID: id,
		Payload: proto.PriorityMsg{Priority: prio, Weight: weight}.Encode(),
	})
}

// Cancel sends CANCEL and marks the local ledger. Frames already in flight
// for the stream are still counted as Received.
func (c *Client) Cancel(id uint32, reason uint8) error {
	st := c.sess.GetStream(id)
	if st != nil {
		c.sess.SetState(st, mux.StCancelled)
		st.ClearRecv()
	}
	c.asm.Delete(id)
	return c.sess.WriteFrame(&proto.Frame{
		Type: proto.TypeCancel, StreamID: id,
		Payload: proto.CancelMsg{Reason: reason}.Encode(),
	})
}

// ReplaceGroup declares new requests replacing an old language group.
func (c *Client) ReplaceGroup(oldGroup, newGroup, lang string) error {
	// Local receiver-side view: old group streams are replaced; their
	// buffered-but-undrained bytes are released (refunded to the device's
	// receive budget accounting).
	for _, st := range c.sess.Streams() {
		if st.Group == oldGroup && !mux.StreamState(st.State.Load()).Terminal() {
			c.sess.SetState(st, mux.StReplaced)
			st.ClearRecv()
			c.asm.Delete(st.ID)
		}
	}
	return c.sess.WriteFrame(&proto.Frame{
		Type: proto.TypeReplace, StreamID: 0,
		Payload: proto.ReplaceMsg{OldGroup: oldGroup, NewGroup: newGroup, Lang: lang}.Encode(),
	})
}

// SetPushPolicy changes the automatic push decision.
func (c *Client) SetPushPolicy(p string) { c.cfg.PushPolicy = p }

// PushPolicy returns the current push decision policy.
func (c *Client) PushPolicy() string { return c.cfg.PushPolicy }

// grant sends a WINDOW_SET with the absolute ceiling M = Consumed + Margin.
func (c *Client) grant(st *mux.Stream, force bool) error {
	m := st.Consumed.Load() + st.Margin.Load()
	last := st.Advertised.Load()
	now := time.Now()
	c.grantMu.Lock()
	lastT := c.lastGrant[st.ID]
	c.grantMu.Unlock()

	step := c.cfg.GrantStep
	should := force || st.WindowCount.Load() == 0 ||
		m >= last+step || m < last ||
		(!lastT.IsZero() && now.Sub(lastT) >= c.cfg.GrantMaxAge && m != last)
	if !should {
		return nil
	}
	msg := proto.WindowMsg{Window: m, Recv: st.Received.Load()}
	if err := c.sess.WriteFrame(&proto.Frame{Type: proto.TypeWindowSet, StreamID: st.ID, Payload: msg.Encode()}); err != nil {
		return err
	}
	st.Advertised.Store(m)
	st.WindowCount.Add(1)
	c.grantMu.Lock()
	c.lastGrant[st.ID] = now
	c.grantMu.Unlock()
	return nil
}

// drainLoop slowly consumes reassembled bytes per stream and slides windows.
func (c *Client) drainLoop() {
	interval := c.cfg.DrainInterval
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	last := time.Now()
	for {
		select {
		case <-c.ctx.Done():
			return
		case now := <-ticker.C:
			dt := now.Sub(last)
			last = now
			if dt > 250*time.Millisecond {
				dt = interval // guard against stalls
			}
			budget := uint64(c.cfg.DrainBps * dt.Seconds())
			for _, st := range c.sess.Streams() {
				state := mux.StreamState(st.State.Load())
				if state == mux.StDone || state == mux.StCancelled || state == mux.StReplaced || state == mux.StRejected || state == mux.StFailed {
					continue
				}
				if n := st.DrainReceived(int(budget)); n > 0 {
					st.Consumed.Add(uint64(n))
				}
				_ = c.grant(st, false)
			}
		}
	}
}

func (c *Client) handle(_ *mux.Session, f *proto.Frame) {
	switch f.Type {
	case proto.TypeHelloAck:
		if m, err := proto.DecodeHelloAck(f.Payload); err == nil {
			_ = m
		}
	case proto.TypeHint:
		c.onHeader(f.StreamID, "hint", f.Payload)
	case proto.TypeHeaders:
		c.onHeaders(f.StreamID, f.Payload)
	case proto.TypeData:
		c.onData(f)
	case proto.TypeTrailer:
		c.onTrailer(f)
	case proto.TypePush:
		c.onPush(f)
	case proto.TypePushAck:
		// client never receives its own acks
	case proto.TypeReplaceAck:
		if ack, err := proto.DecodeReplaceAck(f.Payload); err == nil && c.hooks.OnReplaceAck != nil {
			c.hooks.OnReplaceAck(c.cfg.ConnID, ack)
		}
	case proto.TypePing:
		if p, err := proto.DecodePing(f.Payload); err == nil {
			_ = c.sess.WriteFrame(&proto.Frame{Type: proto.TypePingAck, StreamID: 0, Payload: proto.PingMsg{Seq: p.Seq}.Encode()})
		}
	case proto.TypeError:
		if e, err := proto.DecodeError(f.Payload); err == nil {
			st := c.sess.GetStream(f.StreamID)
			if st != nil {
				c.sess.SetState(st, mux.StFailed)
			}
			if c.hooks.OnError != nil {
				c.hooks.OnError(c.cfg.ConnID, f.StreamID, e.Code, e.Message)
			}
		}
	}
}

func (c *Client) assemblyFor(id uint32) *assembly {
	v, _ := c.asm.LoadOrStore(id, newAssembly())
	return v.(*assembly)
}

func (c *Client) onHeader(id uint32, phase string, payload []byte) {
	fs, err := proto.DecodeHeaders(payload)
	if err != nil {
		return
	}
	st := c.sess.GetStream(id)
	asm := c.assemblyFor(id)
	idx := 0
	asm.mu.Lock()
	if phase == "hint" {
		for _, f := range fs {
			if f.K == "X-Hint-Seq" {
				if n, err := strconv.Atoi(f.V); err == nil {
					asm.hintSeqs = append(asm.hintSeqs, n)
				}
			}
		}
		idx = len(asm.events)
	}
	ev := HeaderEvent{Phase: phase, Index: idx, Fields: fs, T: 0}
	asm.events = append(asm.events, ev)
	asm.mu.Unlock()
	if c.hooks.OnHeaderEvent != nil && st != nil {
		c.hooks.OnHeaderEvent(c.cfg.ConnID, ev, st)
	}
}

func (c *Client) onHeaders(id uint32, payload []byte) {
	fs, err := proto.DecodeHeaders(payload)
	if err != nil {
		return
	}
	asm := c.assemblyFor(id)
	asm.mu.Lock()
	asm.headers = fs
	for _, f := range fs {
		if f.K == ":status" {
			asm.status = f.V
		}
	}
	ev := HeaderEvent{Phase: "headers", Index: len(asm.events), Fields: fs}
	asm.events = append(asm.events, ev)
	asm.mu.Unlock()
	if c.hooks.OnHeaderEvent != nil {
		if st := c.sess.GetStream(id); st != nil {
			c.hooks.OnHeaderEvent(c.cfg.ConnID, ev, st)
		}
	}
}

func (c *Client) onData(f *proto.Frame) {
	st := c.sess.GetStream(f.StreamID)
	if st == nil {
		return
	}
	n := uint64(len(f.Payload))
	st.Received.Add(n) // always counted: in-flight bytes stay in the ledger
	st.FrameCount.Add(1)
	st.DataFrames.Add(1)
	if st.FirstDataNs.Load() == 0 {
		st.FirstDataNs.Store(time.Now().UnixNano())
	}
	if mux.StreamState(st.State.Load()).Terminal() {
		// Cancelled/replaced/rejected stream: bytes still arrive reliably
		// and are counted, but the upper layer discards them.
		return
	}
	st.AppendReceived(f.Payload)
	if v, ok := c.asm.Load(f.StreamID); ok {
		v.(*assembly).write(f.Payload)
	}
}

func (c *Client) onTrailer(f *proto.Frame) {
	fs, err := proto.DecodeHeaders(f.Payload)
	if err != nil {
		return
	}
	st := c.sess.GetStream(f.StreamID)
	if st == nil {
		return
	}
	// A trailer may arrive for a stream the upper layer already cancelled or
	// replaced locally (its assembly was discarded). Ignore the terminal
	// delivery; DATA bytes were still counted in Received for reconciliation.
	if mux.StreamState(st.State.Load()).Terminal() {
		return
	}
	v, ok := c.asm.Load(f.StreamID)
	if !ok {
		return
	}
	asm := v.(*assembly)
	asm.mu.Lock()
	asm.trailers = fs
	ev := HeaderEvent{Phase: "trailer", Index: len(asm.events), Fields: fs}
	asm.events = append(asm.events, ev)
	got := append([]byte(nil), asm.got...)
	computed := hex.EncodeToString(asm.h.Sum(nil))
	hintSeqs := append([]int(nil), asm.hintSeqs...)
	status := asm.status
	hintCount := 0
	orderOK := true
	prevPhase := ""
	phaseOrder := map[string]int{"hint": 0, "headers": 1, "trailer": 2}
	lastOrder := -1
	for _, ev := range asm.events {
		o := phaseOrder[ev.Phase]
		if o < lastOrder {
			orderOK = false
		}
		lastOrder = o
		if ev.Phase == "hint" {
			hintCount++
		}
		_ = prevPhase
	}
	asm.mu.Unlock()

	trailerSHA := ""
	checkOK := false
	for _, hf := range fs {
		if hf.K == "X-Checksum-SHA256" {
			trailerSHA = hf.V
		}
	}
	checkOK = trailerSHA != "" && trailerSHA == computed
	hintSeqOK := true
	for i, s := range hintSeqs {
		if s != i+1 {
			hintSeqOK = false
		}
	}

	// Drain any bytes still buffered at the slow consumer so the receiver
	// ledger closes as Received == Consumed + Buffered(0).
	if leftover := st.RecvBufLen(); leftover > 0 {
		if n := st.DrainReceived(leftover); n > 0 {
			st.Consumed.Add(uint64(n))
		}
	}
	c.sess.SetState(st, mux.StDone)
	firstByteMs := 0.0
	if st != nil && st.FirstDataNs.Load() > 0 {
		firstByteMs = float64(st.FirstDataNs.Load()-st.CreatedAt.UnixNano()) / 1e6
	}
	res := &Result{
		ConnID: c.cfg.ConnID, DeviceID: c.cfg.DeviceID, StreamID: f.StreamID,
		Key: st.Key, Kind: st.Kind, Lang: st.Lang, Group: st.Group,
		Size: st.DataSize, TrailerSHA: trailerSHA, ComputedSHA: computed,
		ChecksumOK: checkOK, Status: status, HintCount: hintCount,
		HeaderFields: len(asm.headers), TrailerFields: len(fs),
		HintSeqOK: hintSeqOK, OrderOK: orderOK,
		FirstByteMs: firstByteMs, TotalMs: float64(time.Since(st.CreatedAt).Microseconds()) / 1000.0,
		Got: got,
	}
	if c.hooks.OnResult != nil {
		c.hooks.OnResult(res)
	}
	c.asm.Delete(f.StreamID)
}

func (c *Client) onPush(f *proto.Frame) {
	msg, err := proto.DecodePush(f.Payload)
	if err != nil {
		return
	}
	st := c.sess.GetStream(f.StreamID)
	if st == nil {
		st = c.sess.AddStream(f.StreamID)
		st.Push = true
		st.Key = msg.Key
		st.Kind = protoKind(msg.Key)
		st.Lang = msg.Lang
		st.Group = msg.Group
		st.DataSize = msg.Size
		st.Priority.Store(100)
		st.Weight.Store(2)
		st.Margin.Store(c.cfg.PushMargin)
		st.Advertised.Store(c.cfg.PushMargin)
		c.asm.Store(f.StreamID, newAssembly())
	}
	accept, reason := c.decidePush(msg)
	ack := proto.PushAckMsg{Accept: accept, Reason: reason}
	if accept {
		ack.InitialWindow = c.cfg.PushMargin
	}
	_ = c.sess.WriteFrame(&proto.Frame{Type: proto.TypePushAck, StreamID: f.StreamID, Payload: ack.Encode()})
	if !accept {
		c.sess.SetState(st, mux.StRejected)
		st.ClearRecv()
		c.asm.Delete(f.StreamID)
	}
	if c.hooks.OnPush != nil {
		c.hooks.OnPush(c.cfg.ConnID, st, msg, accept, reason)
	}
}

func (c *Client) decidePush(msg proto.PushMsg) (bool, string) {
	if c.hooks.PushDecider != nil {
		return c.hooks.PushDecider(msg)
	}
	switch c.cfg.PushPolicy {
	case "accept-all":
		return true, "policy-accept"
	case "reject-all":
		return false, "policy-reject"
	default: // missing-only
		if c.hooks.HasResource != nil && c.hooks.HasResource(msg.Key, msg.SHA256) {
			return false, "already-have"
		}
		return true, "predicted-needed"
	}
}

func protoKind(key string) string {
	for _, k := range []string{"audio", "subtitle", "image", "text"} {
		if len(key) >= len(k)+1 && key[:len(k)] == k {
			return k
		}
	}
	return "unknown"
}
