package fleet

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"guideflow/internal/client"
	"guideflow/internal/mux"
	"guideflow/internal/proto"
	"guideflow/internal/resource"
)

// scenarioWG tracks running per-device scenario goroutines.
var _ = sync.WaitGroup{}

var marginChoices = []uint64{1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072, 262144}

// RunScenario drives one device. In Loop mode it repeats rounds forever.
func (d *Device) RunScenario(ctx context.Context, f *Fleet) {
	defer f.scenWg.Done()
	rounds := 1
	if f.opts.Loop {
		rounds = 100000
	}
	for r := 0; r < rounds; r++ {
		if ctx.Err() != nil {
			return
		}
		d.runRound(ctx, f, r)
		if f.opts.Loop {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Duration(150+d.Rng.Intn(500)) * time.Millisecond):
			}
		}
	}
}

type roundTracker struct {
	mu     sync.Mutex
	ids    []uint32
	groups map[string]bool
}

func (t *roundTracker) add(ids ...uint32) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ids = append(t.ids, ids...)
}

func (t *roundTracker) addGroup(g string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.groups[g] = true
}

func (t *roundTracker) snapshot() []uint32 {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]uint32, len(t.ids))
	copy(out, t.ids)
	return out
}

// allTerminal reports whether every stream belonging to the round's groups
// has reached a terminal state on the client ledger.
func (t *roundTracker) allTerminal(d *Device) bool {
	t.mu.Lock()
	groups := make([]string, 0, len(t.groups))
	for g := range t.groups {
		groups = append(groups, g)
	}
	t.mu.Unlock()
	for _, st := range d.Cli.Session().Streams() {
		if !groupMember(st.Group, groups) {
			continue
		}
		if !mux.StreamState(st.State.Load()).Terminal() {
			return false
		}
	}
	return true
}

func groupMember(g string, groups []string) bool {
	for _, x := range groups {
		if g == x {
			return true
		}
	}
	return false
}

func (d *Device) runRound(ctx context.Context, f *Fleet, round int) {
	rng := d.Rng
	lang := resource.Languages[rng.Intn(len(resource.Languages))]
	spot := resource.Spots[rng.Intn(len(resource.Spots))]
	group := fmt.Sprintf("g%d-r%d-%s-%d", d.Idx, round, lang, rng.Intn(1<<20))
	d.setGroup(group, lang)

	tr := &roundTracker{groups: map[string]bool{group: true}}

	// Two batch shapes: dependency batch (subtitle explicitly requested first
	// and audio depends on it) or audio-only (server push supplies subtitle).
	depBatch := rng.Intn(2) == 0
	withImage := rng.Intn(100) < 70
	ids := d.issueBatch(f, rng, group, lang, spot, depBatch, withImage, true)
	tr.add(ids...)

	chaosCtx, chaosCancel := context.WithCancel(ctx)
	chaosRng := rand.New(rand.NewSource(f.opts.Seed + int64(d.Idx)*97 + int64(round)*131 + 5))
	go d.chaosLoop(chaosCtx, f, chaosRng, tr)

	switchCh := make(chan struct{}, 1)
	willSwitch := rng.Intn(100) < map[bool]int{true: 65, false: 35}[f.opts.Stress]
	switched := atomic.Bool{}
	if willSwitch {
		delay := 300 + rng.Intn(900)
		time.AfterFunc(time.Duration(delay)*time.Millisecond, func() {
			select {
			case switchCh <- struct{}{}:
			default:
			}
		})
	}

	timeout := 90 * time.Second
	if f.opts.Loop {
		timeout = 45 * time.Second
	}
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()

	for {
		if tr.allTerminal(d) {
			break
		}
		if time.Now().After(deadline) {
			atomic.AddInt64(&f.ctr.TimeoutRounds, 1)
			break
		}
		select {
		case <-ctx.Done():
			chaosCancel()
			return
		case <-switchCh:
			if switched.CompareAndSwap(false, true) {
				d.doSwitch(f, tr, lang)
			}
		case <-ticker.C:
		}
	}
	chaosCancel()
}

// issueBatch sends a coherent request set. When highPriorityAudio is true the
// audio gets the dashboard's "tourist ear" priority.
func (d *Device) issueBatch(f *Fleet, rng *rand.Rand, group, lang, spot string,
	depBatch, withImage, highAudio bool) []uint32 {
	var ids []uint32
	margin := d.profile().Margin

	// Text fragment first (small, low urgency).
	if st, err := d.Cli.Request(client.RequestSpec{
		Key: resource.TextKey(lang, spot), Lang: lang, Group: group,
		Priority: 90, Weight: 1, Margin: margin,
	}); err == nil {
		ids = append(ids, st.ID)
	} else {
		fmt.Fprintf(os.Stderr, "device %s request text: %v\n", d.ConnID, err)
	}

	var subID uint32
	if depBatch {
		if st, err := d.Cli.Request(client.RequestSpec{
			Key: resource.SubtitleKey(lang, spot), Lang: lang, Group: group,
			Priority: 150, Weight: 2, Margin: margin,
		}); err == nil {
			subID = st.ID
			ids = append(ids, subID)
		}
	}

	audioPrio := uint8(220)
	if !highAudio {
		audioPrio = 120
	}
	var deps []uint32
	if depBatch && subID != 0 {
		deps = []uint32{subID}
	}
	if st, err := d.Cli.Request(client.RequestSpec{
		Key: resource.AudioKey(lang, spot), Lang: lang, Group: group,
		Priority: audioPrio, Weight: 4, Margin: margin, Deps: deps,
	}); err == nil {
		ids = append(ids, st.ID)
	} else {
		fmt.Fprintf(os.Stderr, "device %s request audio: %v\n", d.ConnID, err)
	}

	if withImage {
		// Large image: low priority, weight 1 — the HOL blocker audio must
		// cut in front of at most one 2 KB chunk.
		if st, err := d.Cli.Request(client.RequestSpec{
			Key: resource.ImageKey(lang, spot), Lang: lang, Group: group,
			Priority: 15, Weight: 1, Margin: margin,
		}); err == nil {
			ids = append(ids, st.ID)
		}
	}
	return ids
}

// chaosLoop injects random cancels / priority+weight changes / margin
// corrections while a round is in flight.
func (d *Device) chaosLoop(ctx context.Context, f *Fleet, rng *rand.Rand, tr *roundTracker) {
	interval := 70 + rng.Intn(130)
	if !f.opts.Stress {
		interval = 120 + rng.Intn(260)
	}
	ticker := time.NewTicker(time.Duration(interval) * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		active := d.activeTrackedStreams(tr)
		if len(active) == 0 {
			continue
		}
		action := rng.Intn(100)
		switch {
		case action < 16: // cancel
			st := active[rng.Intn(len(active))]
			_ = d.Cli.Cancel(st.ID, proto.ReasonUserCancel)
		case action < 46: // priority / weight change
			st := active[rng.Intn(len(active))]
			prio := uint8(rng.Intn(256))
			w := uint16(1 + rng.Intn(8))
			_ = d.Cli.ChangePriority(st.ID, prio, w)
		case action < 78: // receive-margin correction (may go negative)
			st := active[rng.Intn(len(active))]
			m := marginChoices[rng.Intn(len(marginChoices))]
			if m < st.Margin.Load() {
				atomic.AddInt64(&f.ctr.MarginLowered, 1)
			}
			_ = d.Cli.SetMargin(st.ID, m)
		default: // no-op tick
		}
	}
}

func (d *Device) activeTrackedStreams(tr *roundTracker) []*mux.Stream {
	tracked := map[uint32]bool{}
	for _, id := range tr.snapshot() {
		tracked[id] = true
	}
	var out []*mux.Stream
	for _, st := range d.Cli.Session().Streams() {
		if !tracked[st.ID] {
			continue
		}
		if mux.StreamState(st.State.Load()) == mux.StNew ||
			mux.StreamState(st.State.Load()) == mux.StReady {
			out = append(out, st)
		}
	}
	return out
}

// doSwitch performs the language replacement and starts the new group's
// request batch.
func (d *Device) doSwitch(f *Fleet, tr *roundTracker, oldLang string) {
	oldGroup, _ := d.currentGroup()
	newLang := oldLang
	for newLang == oldLang {
		newLang = resource.Languages[d.Rng.Intn(len(resource.Languages))]
	}
	newGroup := fmt.Sprintf("switch-%d-%d-%s", d.Idx, time.Now().UnixNano()%1_000_000, newLang)
	if err := d.Cli.ReplaceGroup(oldGroup, newGroup, newLang); err != nil {
		fmt.Fprintf(os.Stderr, "device %s replace: %v\n", d.ConnID, err)
		return
	}
	d.setGroup(newGroup, newLang)
	tr.addGroup(newGroup)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	ids := d.issueBatch(f, rng, newGroup, newLang, resource.Spots[rng.Intn(len(resource.Spots))],
		true, rng.Intn(100) < 40, true)
	tr.add(ids...)
}

// WebSwitch is the dashboard-driven language switch.
func (d *Device) WebSwitch(f *Fleet, lang string) error {
	oldGroup, oldLang := d.currentGroup()
	if lang == "" || lang == oldLang {
		for lang == oldLang {
			lang = resource.Languages[rand.Intn(len(resource.Languages))]
		}
	}
	newGroup := fmt.Sprintf("web-%d-%d-%s", d.Idx, time.Now().UnixNano()%1_000_000, lang)
	if err := d.Cli.ReplaceGroup(oldGroup, newGroup, lang); err != nil {
		return err
	}
	d.setGroup(newGroup, lang)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	ids := d.issueBatch(f, rng, newGroup, lang, resource.Spots[rng.Intn(len(resource.Spots))],
		true, true, true)
	_ = ids
	return nil
}

// ControlRequest is a dashboard control action.
type ControlRequest struct {
	Action    string  `json:"action"`
	ConnID    string  `json:"connId"`
	StreamID  uint32  `json:"streamId"`
	Margin    uint64  `json:"margin"`
	Priority  uint8   `json:"priority"`
	Weight    uint16  `json:"weight"`
	Lang      string  `json:"lang"`
	RateBps   float64 `json:"rateBps"`
	LatencyMs float64 `json:"latencyMs"`
	Policy    string  `json:"policy"`
}

// Control applies a dashboard action to one device.
func (f *Fleet) Control(req ControlRequest) error {
	d := f.DeviceByConn(req.ConnID)
	if d == nil {
		return fmt.Errorf("unknown connection %q", req.ConnID)
	}
	switch req.Action {
	case "cancel":
		return d.Cli.Cancel(req.StreamID, proto.ReasonUserCancel)
	case "setMargin":
		return d.Cli.SetMargin(req.StreamID, req.Margin)
	case "setPriority":
		return d.Cli.ChangePriority(req.StreamID, req.Priority, req.Weight)
	case "replace":
		return d.WebSwitch(f, req.Lang)
	case "push":
		if id := d.Srv.TriggerPush(req.StreamID); id == 0 {
			return fmt.Errorf("no pushable audio stream %d on %s", req.StreamID, req.ConnID)
		}
		return nil
	case "pushPolicy":
		d.Cli.SetPushPolicy(req.Policy)
		return nil
	case "setLink":
		lat := time.Duration(req.LatencyMs) * time.Millisecond
		d.LinkCfg.SetRate(req.RateBps)
		d.LinkCfg.SetLatency(lat)
		d.profMu.Lock()
		d.Prof.RateBps = req.RateBps
		d.Prof.Latency = lat
		d.Prof.LatencyMs = req.LatencyMs
		d.profMu.Unlock()
		return nil
	default:
		return fmt.Errorf("unknown action %q", req.Action)
	}
}

// WaitScenarios blocks until all one-pass scenario goroutines finish.
func (f *Fleet) WaitScenarios(ctx context.Context) {
	done := make(chan struct{})
	go func() { f.scenWg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// WaitAllTerminal polls until every server stream of every device is terminal
// (used by the self-test before final reconciliation).
func (f *Fleet) WaitAllTerminal(ctx context.Context, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		all := true
		for _, d := range f.devices {
			for _, st := range d.Srv.Session().Streams() {
				if !mux.StreamState(st.State.Load()).Terminal() {
					all = false
				}
			}
		}
		if all {
			return true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
		}
	}
}

// LingeringStreams describes server streams that are still non-terminal,
// including the paired client receiver ledger, for self-test diagnostics.
func (f *Fleet) LingeringStreams(limit int) []string {
	var out []string
	for _, d := range f.devices {
		cliByID := map[uint32]*mux.Stream{}
		for _, st := range d.Cli.Session().Streams() {
			cliByID[st.ID] = st
		}
		for _, st := range d.Srv.Session().Streams() {
			if mux.StreamState(st.State.Load()).Terminal() {
				continue
			}
			line := fmt.Sprintf("%s #%d %s srvState=%s sent=%d/%d Ws=%d credit=%d starveMs=%d",
				d.ConnID, st.ID, st.Key, mux.StreamState(st.State.Load()),
				st.Sent.Load(), st.DataSize, st.SendWindow.Load(), st.Credit(), st.StarveNs.Load()/1e6)
			if alive, err := d.Srv.Session().ReadStatus(); !alive {
				line += fmt.Sprintf(" | SRV READER DEAD err=%q", err)
			}
			if alive, err := d.Cli.Session().ReadStatus(); !alive {
				line += fmt.Sprintf(" | CLI READER DEAD err=%q", err)
			}
			if cs := cliByID[st.ID]; cs != nil {
				line += fmt.Sprintf(" | cliState=%s recv=%d consumed=%d buf=%d B=%d Mc=%d grants=%d",
					mux.StreamState(cs.State.Load()), cs.Received.Load(), cs.Consumed.Load(),
					cs.RecvBufLen(), cs.Margin.Load(), cs.Advertised.Load(), cs.WindowCount.Load())
			} else {
				line += " | client stream MISSING"
			}
			out = append(out, line)
			if len(out) >= limit {
				return out
			}
		}
	}
	return out
}

// WaitReconciled polls the strict final audit until it passes or timeout.
func (f *Fleet) WaitReconciled(ctx context.Context, timeout time.Duration) AuditReport {
	deadline := time.Now().Add(timeout)
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	var rep AuditReport
	for {
		rep = f.Audit(true)
		if rep.OK {
			return rep
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return rep
		}
		select {
		case <-ctx.Done():
			return rep
		case <-t.C:
		}
	}
}

// NegativeCreditCount counts server streams currently with negative credit.
func (f *Fleet) NegativeCreditCount() int {
	n := 0
	for _, d := range f.devices {
		for _, st := range d.Srv.Session().Streams() {
			if mux.StreamState(st.State.Load()) == mux.StReady && st.Credit() < 0 {
				n++
			}
		}
	}
	return n
}
