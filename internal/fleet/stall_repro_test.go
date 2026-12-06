package fleet

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"guideflow/internal/mux"
	"guideflow/internal/resource"
)

type frameCollector struct {
	mu     sync.Mutex
	events []mux.FrameEvent
}

func (c *frameCollector) add(ev mux.FrameEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, ev)
	if len(c.events) > 40000 {
		c.events = c.events[len(c.events)-40000:]
	}
}

func (c *frameCollector) snapshot() []mux.FrameEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]mux.FrameEvent, len(c.events))
	copy(out, c.events)
	return out
}

// TestStallRepro reproduces the rare cancel-orphan stall and dumps the wire
// events around the affected stream.
func TestStallRepro(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 260*time.Second)
	defer cancel()
	coll := &frameCollector{}
	f := New(Options{
		N: 12, Seed: 20261204, Stress: true, Loop: false, Push: true,
		HintDelay: 4 * time.Millisecond, AuditEvery: 200 * time.Millisecond,
		Store:     resource.NewStressStore(20261204),
		FrameSink: coll.add,
	})
	cancelFleet, _ := f.Start(ctx)
	defer cancelFleet()

	f.WaitScenarios(ctx)
	f.WaitAllTerminal(ctx, 120*time.Second)
	linger := f.LingeringStreams(50)
	for _, line := range linger {
		t.Logf("LINGER %s", line)
	}
	if len(linger) != 0 {
		t.Errorf("expected all streams terminal after cancel-stickiness fix, got %d lingering", len(linger))
	}
	rep := f.Audit(true)
	t.Logf("audit ok=%v mismatches=%d", rep.OK, rep.Mismatches)
	if !rep.OK {
		t.Errorf("audit not clean: %+v", rep)
	}

	// Dump control-frame history for every lingering connection/stream.
	evs := coll.snapshot()
	for _, line := range linger {
		// crude conn id extraction
		conn := ""
		stream := uint32(0)
		if _, err := fmt.Sscanf(line, "%s #%d", &conn, &stream); err == nil {
			t.Logf("--- wire events for %s stream #%d (control frames) ---", conn, stream)
			counts := map[string]int{}
			for _, ev := range evs {
				if ev.ConnID != conn {
					continue
				}
				key := ev.TypeName + map[bool]string{true: "/rx", false: "/tx"}[ev.Read]
				counts[key]++
				if ev.StreamID == stream && (ev.TypeName == "CANCEL" || ev.TypeName == "REPLACE" ||
					ev.TypeName == "WINDOW_SET" || ev.TypeName == "PRIORITY" || ev.TypeName == "ERROR") {
					t.Logf("  ev t=%.3f %s %s sid=%d payload=%d read=%v wireMs=%.1f",
						ev.T, ev.Dir, ev.TypeName, ev.StreamID, ev.Payload, ev.Read, ev.WireMs)
				}
			}
			t.Logf("  event counts %v", counts)
		}
	}
	f.Stop()
}
