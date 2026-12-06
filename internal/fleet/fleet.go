// Package fleet wires hundreds of simulated guide devices (client endpoints)
// to guide-server endpoints over shaped sim links, drives deterministic
// seeded scenarios, verifies every completed resource byte-for-byte, and
// continuously audits the two sides' flow-control ledgers. It also produces
// the JSON snapshots consumed by the web dashboard and applies dashboard
// control actions.
package fleet

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"guideflow/internal/client"
	"guideflow/internal/link"
	"guideflow/internal/mux"
	"guideflow/internal/proto"
	"guideflow/internal/resource"
	"guideflow/internal/server"
)

// Profile is the simulated network + receiver behavior for one device.
type Profile struct {
	RateBps   float64       `json:"rateBps"`
	Latency   time.Duration `json:"-"`
	LatencyMs float64       `json:"latencyMs"`
	DrainBps  float64       `json:"drainBps"`
	Margin    uint64        `json:"margin"`
}

// Device is one simulated guide handset + its server-side session.
type Device struct {
	ID     string
	ConnID string
	Idx    int
	Rng    *rand.Rand
	Prof   Profile

	LinkCfg *link.Config
	Pair    *link.Pair
	Cli     *client.Client
	Srv     *server.Server

	muGroup sync.Mutex
	group   string
	lang    string

	profMu sync.RWMutex // guards Prof for dashboard link tuning

	haveMu sync.Mutex
	have   map[string]string // resource key -> verified SHA (already-held push dedup)

	// header observation counts + ordered field log per stream
	hdrMu  sync.Mutex
	hdr    map[uint32]HeaderInfo
	hdrLog map[uint32][]client.HeaderEvent

	rounds atomic.Int64
}

// HeaderInfo counts ordered metadata deliveries for a stream.
type HeaderInfo struct {
	Hints    int `json:"hints"`
	Headers  int `json:"headers"`
	Trailers int `json:"trailers"`
}

// Options configures a Fleet run.
type Options struct {
	N          int
	Seed       int64
	Stress     bool          // narrow links + slow receivers + small margins
	Loop       bool          // demo: keep issuing rounds forever
	Push       bool          // server predictive push enabled
	HintDelay  time.Duration // prelude hint spacing
	AuditEvery time.Duration
	FrameSink  func(mux.FrameEvent)
	// OnResult is called for every terminal client result; the self-test
	// uses it for byte comparison. Nil => fleet does its own accounting.
	OnResult func(d *Device, r *client.Result)
	// Store overrides the default deterministic catalog.
	Store *resource.Store
}

// CompletionRecord is one verified request outcome.
type CompletionRecord struct {
	ConnID   string  `json:"connId"`
	StreamID uint32  `json:"streamId"`
	Key      string  `json:"key"`
	Kind     string  `json:"kind"`
	Bytes    uint64  `json:"bytes"`
	ByteOK   bool    `json:"byteOk"`
	SHAOK    bool    `json:"shaOk"`
	HintOK   bool    `json:"hintOk"`
	OrderOK  bool    `json:"orderOk"`
	FirstMs  float64 `json:"firstByteMs"`
}

// Counters is the fleet-wide tally.
type Counters struct {
	Requests       int64 `json:"requests"`
	Completed      int64 `json:"completed"`
	ByteVerified   int64 `json:"byteVerified"`
	IntegrityFail  int64 `json:"integrityFail"`
	Cancelled      int64 `json:"cancelled"`
	Replaced       int64 `json:"replaced"`
	Failed         int64 `json:"failed"`
	PushAnnounced  int64 `json:"pushAnnounced"`
	PushAccepted   int64 `json:"pushAccepted"`
	PushRejected   int64 `json:"pushRejected"`
	MarginLowered  int64 `json:"marginLowered"`
	NegativeCredit int64 `json:"negativeCredit"`
	SwitchLang     int64 `json:"switchLang"`
	TimeoutRounds  int64 `json:"timeoutRounds"`
}

// Check is one audit assertion.
type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
}

// AuditReport is the ledger consistency verdict.
type AuditReport struct {
	OK         bool    `json:"ok"`
	Checks     []Check `json:"checks"`
	Mismatches int     `json:"mismatches"`
	AtMs       int64   `json:"atMs"`
}

// Fleet owns all devices and shared state.
type Fleet struct {
	opts  Options
	store *resource.Store
	epoch time.Time

	devices []*Device
	byConn  map[string]*Device

	mu      sync.RWMutex
	ctr     Counters
	records []CompletionRecord
	audit   AuditReport
	auditMu sync.Mutex
	started bool
	scenWg  sync.WaitGroup
}

// New builds the fleet (devices are created by Start).
func New(opts Options) *Fleet {
	if opts.N <= 0 {
		opts.N = 300
	}
	if opts.AuditEvery == 0 {
		opts.AuditEvery = 250 * time.Millisecond
	}
	store := opts.Store
	if store == nil {
		store = resource.NewStore(opts.Seed)
	}
	return &Fleet{
		opts:   opts,
		store:  store,
		epoch:  time.Now(),
		byConn: map[string]*Device{},
		audit:  AuditReport{OK: true},
	}
}

// Store exposes the catalog.
func (f *Fleet) Store() *resource.Store { return f.store }

// Epoch returns the timeline origin shared by all frame events.
func (f *Fleet) Epoch() time.Time { return f.epoch }

// Devices returns the device list.
func (f *Fleet) Devices() []*Device { return f.devices }

// DeviceByConn finds a device.
func (f *Fleet) DeviceByConn(id string) *Device {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.byConn[id]
}

// Counters snapshot.
func (f *Fleet) Counters() Counters {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.ctr
}

// Records returns completion records (self-test).
func (f *Fleet) Records() []CompletionRecord {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]CompletionRecord, len(f.records))
	copy(out, f.records)
	return out
}

// LastAudit returns the latest audit report.
func (f *Fleet) LastAudit() AuditReport {
	f.auditMu.Lock()
	defer f.auditMu.Unlock()
	return f.audit
}

// Start creates all connections/endpoints and launches device scenarios and
// the periodic auditor. It returns a cancel function and a Wait that blocks
// until the one-pass scenarios finish (Loop mode never finishes).
func (f *Fleet) Start(ctx context.Context) (cancel context.CancelFunc, wait func()) {
	ctx, cancel = context.WithCancel(ctx)
	f.mu.Lock()
	if f.started {
		f.mu.Unlock()
		return cancel, func() {}
	}
	f.started = true
	n := f.opts.N
	for i := 0; i < n; i++ {
		d := f.newDevice(i)
		f.devices = append(f.devices, d)
		f.byConn[d.ConnID] = d
	}
	f.mu.Unlock()

	f.scenWg.Add(n)
	for _, d := range f.devices {
		go func(d *Device) {
			d.RunScenario(ctx, f)
		}(d)
	}
	go f.auditLoop(ctx)
	return cancel, func() { f.scenWg.Wait() }
}

// Stop closes every endpoint.
func (f *Fleet) Stop() {
	for _, d := range f.devices {
		d.Cli.Close()
		d.Srv.Close()
		d.Pair.Close()
	}
}

func (f *Fleet) newDevice(i int) *Device {
	seed := f.opts.Seed + int64(i)*1000003 + 17
	rng := rand.New(rand.NewSource(seed))
	connID := fmt.Sprintf("dev-%04d", i+1)
	devID := fmt.Sprintf("GUIDE-%04d", i+1)

	prof := f.drawProfile(rng)
	cfg := link.NewConfig(prof.RateBps, prof.Latency)
	pair, cliConn, srvConn := link.NewPair(connID, cfg)

	d := &Device{
		ID: devID, ConnID: connID, Idx: i, Rng: rng, Prof: prof,
		LinkCfg: cfg, Pair: pair, have: map[string]string{},
		hdr: map[uint32]HeaderInfo{}, hdrLog: map[uint32][]client.HeaderEvent{},
	}

	sink := f.opts.FrameSink
	cl := client.New(client.Config{
		DeviceID: devID, ConnID: connID,
		Margin: prof.Margin, DrainBps: prof.DrainBps,
		GrantStep: 4096, GrantMaxAge: 250 * time.Millisecond,
		PushPolicy: "missing-only",
	}, cliConn, f.epoch, sink, client.Hooks{
		OnResult:      func(r *client.Result) { f.handleResult(d, r) },
		OnHeaderEvent: func(conn string, ev client.HeaderEvent, st *mux.Stream) { f.trackHeader(d, ev, st) },
		OnReplaceAck:  func(conn string, ack proto.ReplaceAckMsg) { f.handleReplaceAck(d, ack) },
		OnPush: func(conn string, st *mux.Stream, msg proto.PushMsg, accepted bool, reason string) {
			f.handlePush(d, accepted, reason)
		},
		OnError:     func(conn string, id uint32, code uint16, msg string) { f.bumpError(d, code) },
		HasResource: func(key, sha string) bool { return d.hasResource(key, sha) },
	})
	srv := server.Serve(server.Config{
		ConnID: connID, Conn: srvConn, Epoch: f.epoch, Store: f.store,
		Sink: sink, PushEnabled: f.opts.Push, HintDelay: f.opts.HintDelay,
		Hooks: server.Hooks{
			OnRequest: func(conn string, st *mux.Stream, msg proto.RequestMsg) {
				atomic.AddInt64(&f.ctr.Requests, 1)
			},
			OnTerminal: func(conn string, st *mux.Stream) {
				switch mux.StreamState(st.State.Load()) {
				case mux.StCancelled:
					atomic.AddInt64(&f.ctr.Cancelled, 1)
				case mux.StReplaced:
					atomic.AddInt64(&f.ctr.Replaced, 1)
				case mux.StFailed:
					atomic.AddInt64(&f.ctr.Failed, 1)
				}
			},
			OnReplace: func(conn string, old string, recon []proto.StreamRecon) {
				atomic.AddInt64(&f.ctr.SwitchLang, 1)
			},
			OnPushAnnounced: func(conn string, st *mux.Stream, msg proto.PushMsg) {
				atomic.AddInt64(&f.ctr.PushAnnounced, 1)
			},
			OnPushResolved: func(conn string, st *mux.Stream, accepted bool, reason string) {
				if accepted {
					atomic.AddInt64(&f.ctr.PushAccepted, 1)
				} else {
					atomic.AddInt64(&f.ctr.PushRejected, 1)
				}
			},
		},
	})
	cl.Start()
	d.Cli = cl
	d.Srv = srv
	return d
}

func (f *Fleet) drawProfile(r *rand.Rand) Profile {
	if f.opts.Stress {
		rate := []float64{64_000, 96_000, 128_000, 192_000, 256_000}[r.Intn(5)]
		lat := time.Duration(40+r.Intn(161)) * time.Millisecond
		drain := float64(2048 + r.Intn(14_000))  // 2–16 KB/s slow receiver
		margin := uint64(8<<10 + r.Intn(56)<<10) // 8–64 KB
		return Profile{RateBps: rate, Latency: lat, LatencyMs: float64(lat.Milliseconds()), DrainBps: drain, Margin: margin}
	}
	rate := []float64{256_000, 512_000, 1_000_000, 2_000_000, 4_000_000}[r.Intn(5)]
	lat := time.Duration(10+r.Intn(71)) * time.Millisecond
	drain := float64(16_000 + r.Intn(112_000))
	margin := uint64(32<<10 + r.Intn(224)<<10)
	return Profile{RateBps: rate, Latency: lat, LatencyMs: float64(lat.Milliseconds()), DrainBps: drain, Margin: margin}
}

func (d *Device) setGroup(g, lang string) {
	d.muGroup.Lock()
	d.group = g
	d.lang = lang
	d.muGroup.Unlock()
}

func (d *Device) currentGroup() (string, string) {
	d.muGroup.Lock()
	defer d.muGroup.Unlock()
	return d.group, d.lang
}

// profile returns a consistent copy of the live link/receiver profile.
func (d *Device) profile() Profile {
	d.profMu.RLock()
	defer d.profMu.RUnlock()
	return d.Prof
}

func (d *Device) hasResource(key, sha string) bool {
	d.haveMu.Lock()
	defer d.haveMu.Unlock()
	got, ok := d.have[key]
	return ok && (sha == "" || got == sha)
}

func (f *Fleet) trackHeader(d *Device, ev client.HeaderEvent, st *mux.Stream) {
	if st == nil {
		return
	}
	d.hdrMu.Lock()
	defer d.hdrMu.Unlock()
	hi := d.hdr[st.ID]
	switch ev.Phase {
	case "hint":
		hi.Hints++
	case "headers":
		hi.Headers++
	case "trailer":
		hi.Trailers++
	}
	d.hdr[st.ID] = hi
	log := d.hdrLog[st.ID]
	log = append(log, ev)
	if len(log) > 16 {
		log = log[len(log)-16:]
	}
	d.hdrLog[st.ID] = log
}

// handleResult verifies a completed request end-to-end.
func (f *Fleet) handleResult(d *Device, r *client.Result) {
	rec := CompletionRecord{
		ConnID: r.ConnID, StreamID: r.StreamID, Key: r.Key, Kind: r.Kind,
		Bytes: uint64(len(r.Got)), SHAOK: r.ChecksumOK, HintOK: r.HintSeqOK,
		OrderOK: r.OrderOK && r.Status == "200", FirstMs: r.FirstByteMs,
	}
	res, ok := f.store.Resource(r.Key)
	if ok {
		rec.ByteOK = bytes.Equal(r.Got, res.Content) && r.ComputedSHA == res.SHA256
		if rec.ByteOK {
			d.haveMu.Lock()
			d.have[r.Key] = r.TrailerSHA
			d.haveMu.Unlock()
		}
	}
	f.mu.Lock()
	f.ctr.Completed++
	if rec.ByteOK {
		f.ctr.ByteVerified++
	} else {
		f.ctr.IntegrityFail++
	}
	f.records = append(f.records, rec)
	f.mu.Unlock()
	if f.opts.OnResult != nil {
		f.opts.OnResult(d, r)
	}
}

func (f *Fleet) handleReplaceAck(d *Device, ack proto.ReplaceAckMsg) {
	// Reconciliation is performed by the auditor; the ack is retained via the
	// frame trace. Count refunded bytes for the device group view.
}

func (f *Fleet) handlePush(d *Device, accepted bool, reason string) {
	// counters are also bumped server-side; nothing extra needed.
}

func (f *Fleet) bumpError(d *Device, code uint16) {
	atomic.AddInt64(&f.ctr.Failed, 1)
}

// ---- audit ----

func (f *Fleet) auditLoop(ctx context.Context) {
	t := time.NewTicker(f.opts.AuditEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			rep := f.Audit(false)
			f.auditMu.Lock()
			f.audit = rep
			f.auditMu.Unlock()
		}
	}
}

// Audit checks ledger consistency across all device pairs. If reconciled is
// true it also requires all grants/counters to have converged after drain.
func (f *Fleet) Audit(reconciled bool) AuditReport {
	var checks []Check
	mismatch := 0

	add := func(name string, ok bool, detail string) {
		checks = append(checks, Check{Name: name, OK: ok, Detail: detail})
		if !ok {
			mismatch++
		}
	}

	liveOK := true
	reconOK := true
	deadReaders := 0
	for _, d := range f.devices {
		if alive, err := d.Srv.Session().ReadStatus(); !alive {
			deadReaders++
			liveOK = false
			checks = append(checks, Check{Name: "server-reader-alive", OK: false,
				Detail: fmt.Sprintf("%s server reader exited: %s", d.ConnID, err)})
		}
		if alive, err := d.Cli.Session().ReadStatus(); !alive {
			deadReaders++
			liveOK = false
			checks = append(checks, Check{Name: "client-reader-alive", OK: false,
				Detail: fmt.Sprintf("%s client reader exited: %s", d.ConnID, err)})
		}
		srvStreams := d.Srv.Session().Streams()
		cliStreams := d.Cli.Session().Streams()
		cliByID := map[uint32]*mux.Stream{}
		for _, st := range cliStreams {
			cliByID[st.ID] = st
		}
		for _, ss := range srvStreams {
			cs := cliByID[ss.ID]
			// Live invariant: server sent bytes can never be fewer than the
			// receiver's parsed bytes on a reliable ordered link.
			if cs != nil && ss.Sent.Load() < cs.Received.Load() {
				liveOK = false
				mismatch++
				checks = append(checks, Check{Name: "sent>=received", OK: false,
					Detail: fmt.Sprintf("%s stream %d: sent=%d recv=%d", d.ConnID, ss.ID, ss.Sent.Load(), cs.Received.Load())})
			}
			// Receiver buffer identity: Received == Consumed + buffered.
			if cs != nil && !mux.StreamState(cs.State.Load()).Terminal() {
				ident := cs.Consumed.Load() + uint64(cs.RecvBufLen())
				if ident != cs.Received.Load() {
					liveOK = false
					mismatch++
					checks = append(checks, Check{Name: "recv-ledger-identity", OK: false,
						Detail: fmt.Sprintf("%s stream %d: recv=%d consumed+buf=%d", d.ConnID, cs.ID, cs.Received.Load(), ident)})
				}
			}
			if !reconciled || cs == nil {
				continue
			}
			stState := mux.StreamState(ss.State.Load())
			// All DATA bytes are reliably delivered even after cancel/replace.
			if ss.Sent.Load() != cs.Received.Load() {
				reconOK = false
				mismatch++
				checks = append(checks, Check{Name: "byte-reconcile", OK: false,
					Detail: fmt.Sprintf("%s stream %d (%s): server sent=%d client recv=%d", d.ConnID, ss.ID, ss.Key, ss.Sent.Load(), cs.Received.Load())})
			}
			// Grant ceilings converge once frames drain, except pushes the
			// client rejected (no grant applied server-side).
			if stState != mux.StRejected && stState != mux.StFailed {
				if ss.SendWindow.Load() != cs.Advertised.Load() {
					reconOK = false
					mismatch++
					checks = append(checks, Check{Name: "window-converge", OK: false,
						Detail: fmt.Sprintf("%s stream %d: server Ws=%d client Mc=%d state=%s", d.ConnID, ss.ID, ss.SendWindow.Load(), cs.Advertised.Load(), stState)})
				}
			}
		}
	}
	add("live-counters-consistent", liveOK, "")
	if reconciled {
		add("final-reconciliation", reconOK, "")
	}
	return AuditReport{OK: mismatch == 0, Checks: checks, Mismatches: mismatch, AtMs: time.Since(f.epoch).Milliseconds()}
}
