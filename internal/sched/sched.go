// Package sched implements the server-side request scheduler: strict
// priority levels with weighted fair interleaving inside one level, plus
// credit and dependency gating. It is pure selection logic; the server loop
// owns timing and writes.
package sched

import (
	"sort"
	"sync"

	"guideflow/internal/mux"
)

// Scheduler selects the next chunk to send. The sender loop is the only
// caller of Pick/Charged, so the accumulator needs no lock; the mutex only
// guards the rare reset path.
type Scheduler struct {
	mu  sync.Mutex
	acc map[uint32]int64 // weighted-round-robin accumulators per stream
}

func New() *Scheduler {
	return &Scheduler{acc: make(map[uint32]int64)}
}

// Decision is the picked stream plus the chunk size to write.
type Decision struct {
	Stream *mux.Stream
	Chunk  int
}

// Runnable reports whether st can send now: response open, dependency graph
// satisfied, resource bytes remain, and receiver credit is positive.
func Runnable(st *mux.Stream) bool {
	if mux.StreamState(st.State.Load()) != mux.StReady {
		return false
	}
	if st.Sent.Load() >= st.DataSize {
		return false
	}
	if st.Credit() <= 0 {
		return false
	}
	ok, _ := st.DepsSatisfied()
	return ok
}

// Pick chooses one chunk. Returns nil when no stream is runnable right now
// (caller should wait for a window update / state wake / timeout).
func (sc *Scheduler) Pick(streams []*mux.Stream) *Decision {
	type cand struct {
		st       *mux.Stream
		priority int
		weight   int64
		credit   int64
		remain   uint64
	}
	var runnable []cand
	maxPrio := -1
	for _, st := range streams {
		if !Runnable(st) {
			continue
		}
		p := int(st.Priority.Load())
		if p > maxPrio {
			maxPrio = p
		}
		runnable = append(runnable, cand{
			st: st, priority: p,
			weight: int64(st.Weight.Load()),
			credit: st.Credit(),
			remain: st.DataSize - st.Sent.Load(),
		})
	}
	if len(runnable) == 0 {
		return nil
	}

	// Strict priority: only the highest priority level participates.
	var level []cand
	for _, c := range runnable {
		if c.priority == maxPrio {
			level = append(level, c)
		}
	}

	// Weighted round-robin via accumulator transfer: each pick adds the
	// stream's current weight to its accumulator, then the largest
	// accumulator wins and pays back the sum of weights of the level. Over
	// time chunk counts are proportional to weights.
	sc.mu.Lock()
	defer sc.mu.Unlock()
	var sumW int64
	for _, c := range level {
		w := c.weight
		if w < 1 {
			w = 1
		}
		sc.acc[c.st.ID] += w
		sumW += w
	}
	best := level[0]
	for _, c := range level[1:] {
		ab := sc.acc[best.st.ID]
		ac := sc.acc[c.st.ID]
		if ac > ab || (ac == ab && c.st.ID < best.st.ID) {
			best = c
		}
	}
	sc.acc[best.st.ID] -= sumW

	chunk := mux.ChunkPayload
	if int64(chunk) > best.credit {
		chunk = int(best.credit)
	}
	if uint64(chunk) > best.remain {
		chunk = int(best.remain)
	}
	if chunk <= 0 {
		return nil
	}
	return &Decision{Stream: best.st, Chunk: chunk}
}

// StarveSample records wall time spent credit-blocked for every ready stream
// that has data but no credit. dt is the elapsed time since the last sample
// for that stream; the caller computes dt from its loop tick. It returns the
// IDs currently starving (for metrics).
func StarveSample(streams []*mux.Stream, dtNs int64) []uint32 {
	var starving []uint32
	for _, st := range streams {
		if mux.StreamState(st.State.Load()) != mux.StReady {
			continue
		}
		if st.Sent.Load() >= st.DataSize {
			continue
		}
		ok, _ := st.DepsSatisfied()
		if !ok {
			continue // dependency wait is not receiver-window starvation
		}
		if st.Credit() <= 0 {
			st.StarveNs.Add(dtNs)
			starving = append(starving, st.ID)
		}
	}
	sort.Slice(starving, func(i, j int) bool { return starving[i] < starving[j] })
	return starving
}
