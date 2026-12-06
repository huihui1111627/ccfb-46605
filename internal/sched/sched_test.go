package sched

import (
	"testing"

	"guideflow/internal/mux"
)

// newTestStream builds a ready stream with huge credit and size so the
// scheduler's selection policy (not accounting limits) is exercised.
func newTestStream(id uint32, prio uint8, weight uint16) *mux.Stream {
	st := &mux.Stream{ID: id, DataSize: 1 << 40}
	st.Priority.Store(uint32(prio))
	st.Weight.Store(uint32(weight))
	st.State.Store(int32(mux.StReady))
	st.SendWindow.Store(1 << 40)
	return st
}

// newTestSession creates a registry-only session (no transport started).
func newTestSession() *mux.Session {
	return mux.NewSession(mux.SessionConfig{ID: "sched-test", Role: "test"})
}

// account mimics the server send loop after a Pick: the chosen chunk is
// charged against Sent so Credit stays consistent.
func account(d *Decision) {
	d.Stream.Sent.Add(uint64(d.Chunk))
}

func TestCreditGatingAndNegative(t *testing.T) {
	st := newTestStream(1, 100, 1)
	st.SendWindow.Store(100)
	st.Sent.Store(100) // credit == 0
	if Runnable(st) {
		t.Fatal("stream with zero credit must not be runnable")
	}
	st.Sent.Store(150) // credit == -50 (margin lowered below sent)
	if Runnable(st) {
		t.Fatal("stream with negative credit must not be runnable")
	}
	st.SendWindow.Store(1 << 40)
	st.Sent.Store(0)
	if !Runnable(st) {
		t.Fatal("stream with positive credit must be runnable")
	}
	sc := New()
	if d := sc.Pick([]*mux.Stream{st}); d == nil || d.Chunk <= 0 {
		t.Fatalf("expected a decision, got %+v", d)
	}
}

func TestStrictPriority(t *testing.T) {
	low := newTestStream(1, 10, 1)
	high := newTestStream(2, 220, 4)
	sc := New()
	for i := 0; i < 200; i++ {
		d := sc.Pick([]*mux.Stream{low, high})
		if d == nil {
			t.Fatalf("pick %d: nil decision", i)
		}
		if d.Stream.ID != high.ID {
			t.Fatalf("pick %d: strict priority chose low stream #%d", i, d.Stream.ID)
		}
		account(d)
	}
	// High stream exhausts its credit -> low becomes the only choice.
	high.SendWindow.Store(high.Sent.Load())
	d := sc.Pick([]*mux.Stream{low, high})
	if d == nil || d.Stream.ID != low.ID {
		t.Fatalf("after high stalls, expected low pick, got %+v", d)
	}
}

func TestWeightedRoundRobinRatio(t *testing.T) {
	light := newTestStream(1, 100, 1)
	heavy := newTestStream(2, 100, 3)
	sc := New()
	counts := map[uint32]int{}
	for i := 0; i < 1200; i++ {
		d := sc.Pick([]*mux.Stream{light, heavy})
		if d == nil {
			t.Fatalf("pick %d nil", i)
		}
		counts[d.Stream.ID]++
		account(d)
	}
	got := float64(counts[2]) / float64(counts[1])
	// Expected weight ratio 3.0; the accumulator WRR converges tightly.
	if got < 2.4 || got > 3.6 {
		t.Fatalf("weighted share ratio heavy/light = %.2f (light=%d heavy=%d), want ~3", got, counts[1], counts[2])
	}
	t.Logf("WRR counts: light(w=1)=%d heavy(w=3)=%d ratio=%.2f", counts[1], counts[2], got)
}

func TestDependencyGate(t *testing.T) {
	sess := newTestSession()
	sess.AddStream(1)
	sess.AddStream(2)
	dep := sess.GetStream(1)
	dep.Priority.Store(100)
	dep.Weight.Store(1)
	dep.State.Store(int32(mux.StReady))
	dep.SendWindow.Store(1 << 40)
	child := sess.GetStream(2)
	child.DataSize = 1 << 40
	child.Priority.Store(200)
	child.Weight.Store(1)
	child.State.Store(int32(mux.StReady))
	child.SendWindow.Store(1 << 40)
	child.Deps = []uint32{1}

	if Runnable(child) {
		t.Fatal("child must wait while dependency is active")
	}
	sess.SetState(dep, mux.StDone)
	if !Runnable(child) {
		t.Fatal("child must run once dependency is done")
	}

	// A cancelled dependency fails the dependent.
	sess2 := newTestSession()
	sess2.AddStream(3)
	sess2.AddStream(4)
	sess2.GetStream(3).State.Store(int32(mux.StCancelled))
	c4 := sess2.GetStream(4)
	c4.State.Store(int32(mux.StReady))
	c4.Deps = []uint32{3}
	if ok, failed := c4.DepsSatisfied(); ok || failed != 3 {
		t.Fatalf("cancelled dep should report failure id=3, got ok=%v failed=%d", ok, failed)
	}
}
