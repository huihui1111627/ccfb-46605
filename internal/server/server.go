// Package server implements the GuideFlow server endpoint: it accepts
// requests on a multiplexed session, emits ordered hint → headers → data →
// trailer sequences, schedules chunks with priority/weight/dependency
// awareness, honors cancel and language-group replacement, and performs
// predicted resource pushes.
package server

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"guideflow/internal/mux"
	"guideflow/internal/proto"
	"guideflow/internal/resource"
	"guideflow/internal/sched"
)

// Hooks observes server-side lifecycle events (fleet metrics / web).
type Hooks struct {
	OnRequest       func(connID string, st *mux.Stream, msg proto.RequestMsg)
	OnTerminal      func(connID string, st *mux.Stream)
	OnReplace       func(connID string, oldGroup string, recon []proto.StreamRecon)
	OnPushAnnounced func(connID string, st *mux.Stream, msg proto.PushMsg)
	OnPushResolved  func(connID string, st *mux.Stream, accepted bool, reason string)
	OnUnexpectedErr func(connID string, err error)
}

// Config configures a server session.
type Config struct {
	ConnID      string
	Conn        io.ReadWriteCloser
	Epoch       time.Time
	Store       *resource.Store
	Sink        func(mux.FrameEvent)
	Hooks       Hooks
	PushEnabled bool
	HintDelay   time.Duration
	SendTick    time.Duration // starve sampling / re-eval cadence when idle
	PushAckWait time.Duration
}

// Server is one server-side connection endpoint.
type Server struct {
	cfg  Config
	sess *mux.Session
	sch  *sched.Scheduler

	pushMu   sync.Mutex
	pushWait map[uint32]chan proto.PushAckMsg

	pushID atomic.Uint32 // server-owned even stream IDs: 2,4,6,...

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// stopMu linearizes chunk accounting against cancel/replace snapshots:
	// the send loop holds it for one chunk's pick+write+account, and
	// handleReplace holds it while marking a group stopped and reading the
	// final Sent totals, so a ReplaceAck never misses the chunk in flight.
	stopMu sync.Mutex

	starveMu    sync.Mutex
	starveSince map[uint32]time.Time
}

// Serve creates and starts a server session. It returns immediately; the
// session runs until Close or the connection breaks.
func Serve(cfg Config) *Server {
	if cfg.SendTick == 0 {
		cfg.SendTick = 5 * time.Millisecond
	}
	if cfg.PushAckWait == 0 {
		cfg.PushAckWait = 5 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		cfg: cfg, sch: sched.New(),
		pushWait:    make(map[uint32]chan proto.PushAckMsg),
		starveSince: make(map[uint32]time.Time),
		ctx:         ctx, cancel: cancel,
	}
	s.sess = mux.NewSession(mux.SessionConfig{
		ID: cfg.ConnID, Role: "server", Conn: cfg.Conn, Epoch: cfg.Epoch,
		Sink: cfg.Sink, OnFrame: s.handle,
		OnClose: func(_ *mux.Session, err error) {
			if cfg.Hooks.OnUnexpectedErr != nil {
				cfg.Hooks.OnUnexpectedErr(cfg.ConnID, err)
			}
		},
	})
	s.sess.Start()
	s.wg.Add(1)
	go s.sendLoop()
	return s
}

// Session exposes the mux session for snapshots/auditor.
func (s *Server) Session() *mux.Session { return s.sess }

// Close tears down the server session.
func (s *Server) Close() {
	s.cancel()
	s.sess.Close()
	s.wg.Wait()
}

// TriggerPush forces a predicted push of the subtitle for an active audio
// stream (used by the dashboard button / scenario). Returns the push stream
// id (0 if not possible).
func (s *Server) TriggerPush(audioStreamID uint32) uint32 {
	audio := s.sess.GetStream(audioStreamID)
	if audio == nil || audio.Kind != resource.KindAudio {
		return 0
	}
	subKey := resource.SubtitleKeyFor(audio.Key)
	subRes, ok := s.cfg.Store.Resource(subKey)
	if !ok {
		return 0
	}
	return s.announcePush(audio, subRes, "manual-push")
}

func (s *Server) handle(_ *mux.Session, f *proto.Frame) {
	switch f.Type {
	case proto.TypeHello:
		if _, err := proto.DecodeHello(f.Payload); err == nil {
			_ = s.sess.WriteFrame(&proto.Frame{
				Type: proto.TypeHelloAck, StreamID: 0,
				Payload: proto.HelloAckMsg{ServerID: "guide-server-1", SessionID: s.cfg.ConnID}.Encode(),
			})
		}
	case proto.TypeRequest:
		msg, err := proto.DecodeRequest(f.Payload)
		if err != nil {
			return
		}
		s.handleRequest(f.StreamID, msg)
	case proto.TypeWindowSet:
		msg, err := proto.DecodeWindow(f.Payload)
		if err != nil {
			return
		}
		if st := s.sess.GetStream(f.StreamID); st != nil {
			st.SendWindow.Store(msg.Window)
			st.PeerRecv.Store(msg.Recv)
			st.WinUpdateCnt.Add(1)
			s.sess.Wakeup()
		}
	case proto.TypeCancel:
		if _, err := proto.DecodeCancel(f.Payload); err == nil {
			if st := s.sess.GetStream(f.StreamID); st != nil && !mux.StreamState(st.State.Load()).Terminal() {
				s.sess.SetState(st, mux.StCancelled)
				if s.cfg.Hooks.OnTerminal != nil {
					s.cfg.Hooks.OnTerminal(s.cfg.ConnID, st)
				}
			}
		}
	case proto.TypeReplace:
		msg, err := proto.DecodeReplace(f.Payload)
		if err == nil {
			s.handleReplace(msg)
		}
	case proto.TypePriority:
		msg, err := proto.DecodePriority(f.Payload)
		if err != nil {
			return
		}
		if st := s.sess.GetStream(f.StreamID); st != nil {
			st.Priority.Store(uint32(msg.Priority))
			if msg.Weight > 0 {
				st.Weight.Store(uint32(msg.Weight))
			}
			s.sess.Wakeup()
		}
	case proto.TypePushAck:
		msg, err := proto.DecodePushAck(f.Payload)
		if err != nil {
			return
		}
		s.pushMu.Lock()
		ch := s.pushWait[f.StreamID]
		s.pushMu.Unlock()
		if ch != nil {
			select {
			case ch <- msg:
			default:
			}
		}
	case proto.TypePing:
		if p, err := proto.DecodePing(f.Payload); err == nil {
			_ = s.sess.WriteFrame(&proto.Frame{Type: proto.TypePingAck, StreamID: 0, Payload: proto.PingMsg{Seq: p.Seq}.Encode()})
		}
	}
}

func (s *Server) handleRequest(id uint32, msg proto.RequestMsg) {
	st := s.sess.AddStream(id)
	st.Key = msg.Key
	st.Kind = resource.KindOf(msg.Key)
	st.Lang = msg.Lang
	st.Group = msg.Group
	st.Deps = append([]uint32(nil), msg.Deps...)
	st.Priority.Store(uint32(msg.Priority))
	if msg.Weight > 0 {
		st.Weight.Store(uint32(msg.Weight))
	} else {
		st.Weight.Store(1)
	}
	st.SendWindow.Store(msg.InitialWindow) // first grant rides in REQUEST

	res, ok := s.cfg.Store.Resource(msg.Key)
	if !ok {
		_ = s.sess.WriteFrame(&proto.Frame{
			Type: proto.TypeError, StreamID: id,
			Payload: proto.ErrorMsg{Code: 404, Message: "unknown resource: " + msg.Key}.Encode(),
		})
		s.sess.SetState(st, mux.StFailed)
		if s.cfg.Hooks.OnTerminal != nil {
			s.cfg.Hooks.OnTerminal(s.cfg.ConnID, st)
		}
		return
	}
	st.DataSize = res.Size

	if s.cfg.Hooks.OnRequest != nil {
		s.cfg.Hooks.OnRequest(s.cfg.ConnID, st, msg)
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.sendPrelude(st, res)
	}()

	// Predictive push: an audio request is very likely followed by its
	// subtitle. The client decides whether it already has it / accepts.
	if s.cfg.PushEnabled && res.Kind == resource.KindAudio {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			subKey := resource.SubtitleKeyFor(res.Key)
			if subRes, ok := s.cfg.Store.Resource(subKey); ok {
				s.announcePush(st, subRes, "predicted-subtitle")
			}
		}()
	}
}

// sendPrelude emits the provisional hint groups and the formal headers in
// strict order, then opens the stream for the scheduler.
func (s *Server) sendPrelude(st *mux.Stream, res *resource.Resource) {
	for i, hints := range res.HintFields() {
		if s.terminal(st) {
			return
		}
		if s.cfg.HintDelay > 0 {
			select {
			case <-s.ctx.Done():
				return
			case <-time.After(s.cfg.HintDelay):
			}
		}
		if s.terminal(st) {
			return
		}
		_ = s.sess.WriteFrame(&proto.Frame{
			Type: proto.TypeHint, StreamID: st.ID,
			Payload: proto.EncodeHeaders(hints),
		})
		_ = i
	}
	if s.terminal(st) {
		return
	}
	if err := s.sess.WriteFrame(&proto.Frame{
		Type: proto.TypeHeaders, StreamID: st.ID,
		Payload: proto.EncodeHeaders(res.HeaderFields()),
	}); err != nil {
		return
	}
	s.sess.SetState(st, mux.StReady)
}

func (s *Server) terminal(st *mux.Stream) bool {
	return mux.StreamState(st.State.Load()).Terminal()
}

// announcePush opens a server-owned stream, sends PUSH and waits for the
// client's accept/reject. On accept it runs the normal prelude + data path.
func (s *Server) announcePush(audio *mux.Stream, sub *resource.Resource, reason string) uint32 {
	id := s.pushID.Add(2) // 2, 4, 6 ... (server-owned even IDs)
	st := s.sess.AddStream(id)
	st.Push = true
	st.Key = sub.Key
	st.Kind = sub.Kind
	st.Lang = sub.Lang
	st.Group = audio.Group // pushes belong to the same language group
	st.DataSize = sub.Size
	st.Priority.Store(100)
	st.Weight.Store(2)

	msg := proto.PushMsg{
		Key: sub.Key, Lang: sub.Lang, Group: audio.Group,
		Size: sub.Size, SHA256: sub.SHA256, ForStream: audio.ID, Reason: reason,
	}
	ch := make(chan proto.PushAckMsg, 1)
	s.pushMu.Lock()
	s.pushWait[id] = ch
	s.pushMu.Unlock()
	defer func() {
		s.pushMu.Lock()
		delete(s.pushWait, id)
		s.pushMu.Unlock()
	}()

	if err := s.sess.WriteFrame(&proto.Frame{Type: proto.TypePush, StreamID: id, Payload: msg.Encode()}); err != nil {
		s.sess.SetState(st, mux.StFailed)
		return id
	}
	if s.cfg.Hooks.OnPushAnnounced != nil {
		s.cfg.Hooks.OnPushAnnounced(s.cfg.ConnID, st, msg)
	}

	select {
	case ack := <-ch:
		if !ack.Accept {
			s.sess.SetState(st, mux.StRejected)
			if s.cfg.Hooks.OnPushResolved != nil {
				s.cfg.Hooks.OnPushResolved(s.cfg.ConnID, st, false, ack.Reason)
			}
			return id
		}
		st.SendWindow.Store(ack.InitialWindow)
		if ack.InitialWindow == 0 {
			st.SendWindow.Store(64 << 10)
		}
		if s.cfg.Hooks.OnPushResolved != nil {
			s.cfg.Hooks.OnPushResolved(s.cfg.ConnID, st, true, ack.Reason)
		}
		s.sendPrelude(st, sub)
		return id
	case <-time.After(s.cfg.PushAckWait):
		s.sess.SetState(st, mux.StFailed)
		return id
	case <-s.ctx.Done():
		return id
	}
}

func (s *Server) handleReplace(msg proto.ReplaceMsg) {
	// Linearize against the send loop's chunk critical section so the reported
	// Sent totals include every chunk already written and accounted.
	s.stopMu.Lock()
	var recon []proto.StreamRecon
	var refund uint64
	for _, st := range s.sess.Streams() {
		if st.Group == msg.OldGroup && !mux.StreamState(st.State.Load()).Terminal() {
			s.sess.SetState(st, mux.StReplaced)
			recon = append(recon, proto.StreamRecon{
				StreamID: st.ID, Sent: st.Sent.Load(), Reason: proto.ReasonReplaced,
			})
			refund += st.Sent.Load()
			if s.cfg.Hooks.OnTerminal != nil {
				s.cfg.Hooks.OnTerminal(s.cfg.ConnID, st)
			}
		}
	}
	s.stopMu.Unlock()
	ack := proto.ReplaceAckMsg{OldGroup: msg.OldGroup, Stopped: recon, Refunded: refund}
	_ = s.sess.WriteFrame(&proto.Frame{
		Type: proto.TypeReplaceAck, StreamID: 0, Payload: ack.Encode(),
	})
	if s.cfg.Hooks.OnReplace != nil {
		s.cfg.Hooks.OnReplace(s.cfg.ConnID, msg.OldGroup, recon)
	}
}

// sendLoop is the single scheduler/writer for server DATA frames. It picks
// chunks by priority/weight/credit/dependencies and writes them directly;
// each Write is paced by the simulated link.
func (s *Server) sendLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.cfg.SendTick)
	defer ticker.Stop()
	lastSample := time.Now()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.sess.Wake:
		case now := <-ticker.C:
			s.observeStarvation(time.Now(), time.Since(lastSample))
			lastSample = now
		}

		// Drain all currently schedulable chunks. Each Write blocks for the
		// link serialization time, so this is also the pacing loop.
		for s.sendOneChunk() {
		}
	}
}

// sendOneChunk picks, writes and accounts exactly one chunk. The stopMu
// critical section linearizes the accounting with cancel/replace snapshots.
// It returns false when no chunk is currently schedulable or the connection
// is gone.
func (s *Server) sendOneChunk() bool {
	s.stopMu.Lock()
	defer s.stopMu.Unlock()
	if s.ctx.Err() != nil {
		return false
	}
	dec := s.sch.Pick(s.sess.Streams())
	if dec == nil {
		return false
	}
	st := dec.Stream
	n := dec.Chunk
	res, ok := s.cfg.Store.Resource(st.Key)
	if !ok {
		s.sess.SetState(st, mux.StFailed)
		return false
	}
	off := st.Sent.Load()
	if int(off)+n > len(res.Content) {
		n = len(res.Content) - int(off)
	}
	if n <= 0 {
		s.maybeFinish(st, res)
		return false
	}
	chunk := res.Content[off : off+uint64(n)]
	if st.FirstDataNs.Load() == 0 {
		st.FirstDataNs.Store(time.Now().UnixNano())
	}
	err := s.sess.WriteFrame(&proto.Frame{
		Type: proto.TypeData, StreamID: st.ID, Payload: chunk,
	})
	if err != nil {
		return false // connection gone
	}
	st.Sent.Add(uint64(n))
	st.DataFrames.Add(1)
	st.FrameCount.Add(1)
	s.observeStarvation(time.Now(), 0)

	if st.Sent.Load() >= st.DataSize {
		s.maybeFinish(st, res)
	}
	// A cancel/replace may have landed while this chunk was on the wire
	// path; never emit a terminal trailer for a dead stream.
	return !s.terminal(st)
}

// maybeFinish sends the trailer with trailing checksum fields and completes
// the stream exactly once.
func (s *Server) maybeFinish(st *mux.Stream, res *resource.Resource) {
	if mux.StreamState(st.State.Load()).Terminal() {
		return
	}
	_ = s.sess.WriteFrame(&proto.Frame{
		Type:     proto.TypeTrailer,
		Flags:    proto.FlagEnd,
		StreamID: st.ID,
		Payload:  proto.EncodeHeaders(res.TrailerFields()),
	})
	s.sess.SetState(st, mux.StDone)
	if s.cfg.Hooks.OnTerminal != nil {
		s.cfg.Hooks.OnTerminal(s.cfg.ConnID, st)
	}
}

// observeStarvation accumulates credit-blocked waiting time per ready stream.
// dt is added to streams that were already starving across a tick; callers
// after a chunk pass dt=0 and use the timestamp tracker instead.
func (s *Server) observeStarvation(now time.Time, dt time.Duration) {
	s.starveMu.Lock()
	defer s.starveMu.Unlock()
	for _, st := range s.sess.Streams() {
		if mux.StreamState(st.State.Load()) != mux.StReady {
			delete(s.starveSince, st.ID)
			continue
		}
		if st.Sent.Load() >= st.DataSize {
			delete(s.starveSince, st.ID)
			continue
		}
		ok, _ := st.DepsSatisfied()
		if !ok {
			delete(s.starveSince, st.ID)
			continue
		}
		if st.Credit() > 0 {
			delete(s.starveSince, st.ID)
			continue
		}
		since, known := s.starveSince[st.ID]
		if !known {
			s.starveSince[st.ID] = now
			continue
		}
		elapsed := now.Sub(since)
		if dt > 0 && elapsed > dt {
			elapsed = dt // tick-driven sample: count at most one interval
		}
		st.StarveNs.Add(elapsed.Nanoseconds())
		s.starveSince[st.ID] = now
	}
}
