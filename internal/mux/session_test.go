package mux

import (
	"net"
	"testing"
	"time"

	"guideflow/internal/proto"
)

// TestSessionFrameExchange runs two real sessions over net.Pipe and checks
// that frames written by one endpoint are decoded and dispatched by the
// other, including the single-writer path and CRC framing.
func TestSessionFrameExchange(t *testing.T) {
	cliConn, srvConn := net.Pipe()
	got := make(chan *proto.Frame, 8)
	srv := NewSession(SessionConfig{
		ID: "pair", Role: "server", Conn: srvConn,
		OnFrame: func(_ *Session, f *proto.Frame) { got <- f },
	})
	cli := NewSession(SessionConfig{ID: "pair", Role: "client", Conn: cliConn})
	srv.Start()
	cli.Start()
	defer srv.Close()
	defer cli.Close()

	req := &proto.Frame{Type: proto.TypeRequest, StreamID: 11, Payload: []byte("multiplexed")}
	if err := cli.WriteFrame(req); err != nil {
		t.Fatalf("client WriteFrame: %v", err)
	}
	select {
	case f := <-got:
		if f.Type != proto.TypeRequest || f.StreamID != 11 || string(f.Payload) != "multiplexed" {
			t.Fatalf("server got unexpected frame: %+v", f)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not receive request frame")
	}

	// Server replies with a control frame; the client reader must decode it
	// without error (its OnFrame is nil).
	if err := srv.WriteFrame(&proto.Frame{
		Type: proto.TypeWindowSet, StreamID: 11,
		Payload: proto.WindowMsg{Window: 4096, Recv: 0}.Encode(),
	}); err != nil {
		t.Fatalf("server WriteFrame: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	if alive, err := cli.ReadStatus(); !alive {
		t.Fatalf("client reader died: %v", err)
	}

	// Closing the client connection must surface EOF on the server reader.
	cli.Close()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if alive, _ := srv.ReadStatus(); !alive {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("server reader stayed alive after peer close")
}

// TestStickyTerminalState guards the cancel/resurrect race fixed in the
// fleet regression: a terminal transition cannot be overwritten.
func TestStickyTerminalState(t *testing.T) {
	s := NewSession(SessionConfig{ID: "sticky", Role: "test"})
	st := s.AddStream(1)
	s.SetState(st, StReady)
	if st.State.Load() != int32(StReady) {
		t.Fatal("expected StReady")
	}
	s.SetState(st, StCancelled)
	s.SetState(st, StReady) // late prelude completion must not revive
	if StreamState(st.State.Load()) != StCancelled {
		t.Fatalf("terminal state not sticky: %s", StreamState(st.State.Load()))
	}
}
