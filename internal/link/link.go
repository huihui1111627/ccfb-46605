// Package link provides an in-process simulated network pair: two net.Conn-like
// endpoints whose traffic is shaped by a configurable bandwidth and a fixed
// propagation latency. Each Write is one protocol frame (the mux writes each
// frame in a single call); frames are serialized at the configured rate and
// then delayed by the propagation latency, preserving FIFO wire order.
package link

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Config is the live-shapable link profile. RateBps is bits per second,
// Latency is one-way propagation delay.
type Config struct {
	mu      sync.Mutex
	RateBps float64
	Latency time.Duration
}

func NewConfig(rateBps float64, latency time.Duration) *Config {
	return &Config{RateBps: rateBps, Latency: latency}
}

func (c *Config) Get() (float64, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.RateBps, c.Latency
}

func (c *Config) SetRate(bps float64) {
	c.mu.Lock()
	c.RateBps = bps
	c.mu.Unlock()
}

func (c *Config) SetLatency(d time.Duration) {
	c.mu.Lock()
	c.Latency = d
	c.mu.Unlock()
}

// Stats are cumulative counters for one direction or the whole pair.
type Stats struct {
	TxFrames   int64
	TxBytes    int64 // bytes written into the link (frame bytes)
	RxBytes    int64 // bytes delivered to the peer reader
	WireBusyNs int64 // total time the serializer was occupied
}

func (s *Stats) snapshot() Stats {
	return Stats{atomic.LoadInt64(&s.TxFrames), atomic.LoadInt64(&s.TxBytes), atomic.LoadInt64(&s.RxBytes), atomic.LoadInt64(&s.WireBusyNs)}
}

type job struct {
	data      []byte
	releaseAt time.Time
}

// direction carries bytes written by one endpoint to the reader of the other.
type direction struct {
	cfg *Config
	st  *Stats

	mu     sync.Mutex
	cond   sync.Cond
	jobs   []*job
	rbuf   []byte
	closed bool

	// nextWireFree is the earliest time the serializer can start the next frame.
	nextWireFree time.Time
}

func newDirection(cfg *Config, st *Stats) *direction {
	d := &direction{cfg: cfg, st: st}
	d.cond.L = &d.mu
	go d.pump()
	return d
}

// writeFrame serializes one full frame at the configured rate (blocking until
// the frame has hit the wire) and schedules its delivery after latency.
func (d *direction) writeFrame(p []byte) error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return io.ErrClosedPipe
	}
	rate, latency := d.cfg.Get()
	if rate <= 0 {
		rate = 1 << 30
	}
	now := time.Now()
	start := now
	if d.nextWireFree.After(start) {
		start = d.nextWireFree
	}
	serialDur := time.Duration(float64(len(p)) * 8 / rate * float64(time.Second))
	end := start.Add(serialDur)
	d.nextWireFree = end
	d.mu.Unlock()

	// Block until serialization completes — this is the link's transmit
	// occupancy and the head-of-line pacing point.
	if wait := time.Until(end); wait > 0 {
		time.Sleep(wait)
	}
	atomic.AddInt64(&d.st.TxFrames, 1)
	atomic.AddInt64(&d.st.TxBytes, int64(len(p)))
	atomic.AddInt64(&d.st.WireBusyNs, int64(serialDur.Nanoseconds()))

	releaseAt := end.Add(latency)
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return io.ErrClosedPipe
	}
	d.jobs = append(d.jobs, &job{data: append([]byte(nil), p...), releaseAt: releaseAt})
	d.cond.Broadcast()
	d.mu.Unlock()
	return nil
}

func (d *direction) read(p []byte) (int, error) {
	d.mu.Lock()
	for len(d.rbuf) == 0 && !d.closed {
		d.cond.Wait()
	}
	if len(d.rbuf) == 0 {
		d.mu.Unlock()
		return 0, io.EOF
	}
	n := copy(p, d.rbuf)
	d.rbuf = d.rbuf[n:]
	d.mu.Unlock()
	return n, nil
}

func (d *direction) pump() {
	for {
		d.mu.Lock()
		for len(d.jobs) == 0 && !d.closed {
			d.cond.Wait()
		}
		if len(d.jobs) == 0 && d.closed {
			d.mu.Unlock()
			return
		}
		j := d.jobs[0]
		wait := time.Until(j.releaseAt)
		d.mu.Unlock()
		if wait > 0 {
			time.Sleep(wait)
		}
		d.mu.Lock()
		if len(d.jobs) > 0 && d.jobs[0] == j {
			d.jobs = d.jobs[1:]
			d.rbuf = append(d.rbuf, j.data...)
			atomic.AddInt64(&d.st.RxBytes, int64(len(j.data)))
			d.cond.Broadcast()
		}
		d.mu.Unlock()
	}
}

func (d *direction) close() {
	d.mu.Lock()
	d.closed = true
	d.cond.Broadcast()
	d.mu.Unlock()
}

// pendingBytes returns frame bytes still in propagation queues (not yet
// delivered to the peer reader).
func (d *direction) pendingBytes() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := len(d.rbuf)
	for _, j := range d.jobs {
		n += len(j.data)
	}
	return n
}

// Conn is one end of a simulated link. It implements net.Conn minus deadlines
// (the mux does not use deadlines; shutdown is via Close/context).
type Conn struct {
	name      string
	writeDir  *direction // frames written here travel to the peer
	readDir   *direction // frames arrive here for Read
	pair      *Pair
	closeOnce sync.Once
}

func (c *Conn) Read(p []byte) (int, error) { return c.readDir.read(p) }
func (c *Conn) Write(p []byte) (int, error) {
	if err := c.writeDir.writeFrame(p); err != nil {
		return 0, err
	}
	return len(p), nil
}
func (c *Conn) Close() error                     { c.pair.Close(); return nil }
func (c *Conn) LocalAddr() net.Addr              { return fakeAddr(c.name) }
func (c *Conn) RemoteAddr() net.Addr             { return fakeAddr(c.name + "-peer") }
func (c *Conn) SetDeadline(time.Time) error      { return nil }
func (c *Conn) SetReadDeadline(time.Time) error  { return nil }
func (c *Conn) SetWriteDeadline(time.Time) error { return nil }

type fakeAddr string

func (a fakeAddr) Network() string { return "simlink" }
func (a fakeAddr) String() string  { return string(a) }

// Pair is a connected pair of simulated endpoints with shared link config.
type Pair struct {
	cfg    *Config
	ab     *direction // A -> B
	ba     *direction // B -> A
	StatAB Stats
	StatBA Stats
}

// NewPair creates a connected pair of simulated endpoints. A is conventionally
// the client side, B the server side. The Pair handle exposes live stats and
// teardown.
func NewPair(name string, cfg *Config) (p *Pair, a, b *Conn) {
	p = &Pair{cfg: cfg}
	p.ab = newDirection(cfg, &p.StatAB)
	p.ba = newDirection(cfg, &p.StatBA)
	a = &Conn{name: name + "-cli", writeDir: p.ab, readDir: p.ba, pair: p}
	b = &Conn{name: name + "-srv", writeDir: p.ba, readDir: p.ab, pair: p}
	return p, a, b
}

// Config returns the live link profile.
func (p *Pair) Config() *Config { return p.cfg }

// Stats returns snapshots of both directions.
func (p *Pair) Stats() (ab, ba Stats) {
	return p.StatAB.snapshot(), p.StatBA.snapshot()
}

// PendingBytes returns undelivered frame bytes in each direction.
func (p *Pair) PendingBytes() (ab, ba int) {
	return p.ab.pendingBytes(), p.ba.pendingBytes()
}

// Close tears down both directions.
func (p *Pair) Close() {
	p.ab.close()
	p.ba.close()
}

var ErrClosed = errors.New("simlink: closed")
