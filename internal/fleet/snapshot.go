package fleet

import (
	"sort"
	"time"

	"guideflow/internal/client"
	"guideflow/internal/mux"
)

// StreamView is the per-request dashboard row, merging the server sender
// ledger and the client receiver ledger for the same stream ID.
type StreamView struct {
	ID            uint32               `json:"id"`
	Kind          string               `json:"kind"`
	Key           string               `json:"key"`
	Lang          string               `json:"lang"`
	Group         string               `json:"group"`
	Push          bool                 `json:"push"`
	Priority      int                  `json:"priority"`
	Weight        int                  `json:"weight"`
	Deps          []uint32             `json:"deps"`
	State         string               `json:"state"`
	ClientState   string               `json:"clientState"`
	Size          uint64               `json:"size"`
	Sent          uint64               `json:"sent"`
	Received      uint64               `json:"received"`
	Consumed      uint64               `json:"consumed"`
	Buffered      uint64               `json:"buffered"`
	Window        int64                `json:"window"` // server-known absolute grant M
	Credit        int64                `json:"credit"` // M - Sent (signed; <0 = stopped)
	Margin        uint64               `json:"margin"` // receiver knob B
	Advertised    uint64               `json:"advertised"`
	ReceiverFree  int64                `json:"receiverFree"` // M - Received
	Progress      float64              `json:"progress"`
	IdleRatio     float64              `json:"idleRatio"`
	StarveMs      int64                `json:"starveMs"`
	FirstByteMs   float64              `json:"firstByteMs"`
	TotalMs       float64              `json:"totalMs"`
	WindowUpdates int64                `json:"windowUpdates"`
	DataFrames    uint64               `json:"dataFrames"`
	HeaderInfo    HeaderInfo           `json:"headers"`
	HeaderEvents  []client.HeaderEvent `json:"headerEvents,omitempty"`
}

// GroupView aggregates a replacement/language group.
type GroupView struct {
	Group         string `json:"group"`
	Lang          string `json:"lang"`
	Active        int    `json:"active"`
	Done          int    `json:"done"`
	Cancelled     int    `json:"cancelled"`
	Replaced      int    `json:"replaced"`
	Failed        int    `json:"failed"`
	RefundedBytes uint64 `json:"refundedBytes"`
	Bytes         uint64 `json:"bytes"`
}

// ConnSummary is one row in the connection list.
type ConnSummary struct {
	ID             string  `json:"id"`
	DeviceID       string  `json:"deviceId"`
	RateBps        float64 `json:"rateBps"`
	LatencyMs      float64 `json:"latencyMs"`
	DrainBps       float64 `json:"drainBps"`
	Margin         uint64  `json:"margin"`
	Active         int     `json:"active"`
	Total          int     `json:"total"`
	Done           int     `json:"done"`
	Cancelled      int     `json:"cancelled"`
	Replaced       int     `json:"replaced"`
	Failed         int     `json:"failed"`
	PushAccepted   int     `json:"pushAccepted"`
	PushRejected   int     `json:"pushRejected"`
	C2sBytes       int64   `json:"c2sBytes"`
	S2cBytes       int64   `json:"s2cBytes"`
	Frames         int64   `json:"frames"`
	WindowUpdates  int64   `json:"windowUpdates"`
	IdleRatio      float64 `json:"idleRatio"`
	StarveMs       int64   `json:"starveMs"`
	NegativeCredit int     `json:"negativeCredit"`
	Running        bool    `json:"running"`
}

// ConnDetail is the selected connection's full view.
type ConnDetail struct {
	ConnSummary
	Streams    []StreamView          `json:"streams"`
	Groups     []GroupView           `json:"groups"`
	FrameTail  []mux.FrameEvent      `json:"frameTail"`
	PushPolicy string                `json:"pushPolicy"`
	HeaderInfo map[uint32]HeaderInfo `json:"headerInfo"`
}

// Snapshot is the full dashboard state pushed over SSE / fetched via API.
type Snapshot struct {
	T           float64       `json:"t"`
	Counters    Counters      `json:"counters"`
	Audit       AuditReport   `json:"audit"`
	NegativeNow int           `json:"negativeNow"`
	Connections []ConnSummary `json:"connections"`
	Selected    *ConnDetail   `json:"selected,omitempty"`
}

// capViews keeps every non-terminal stream plus the newest terminal ones up
// to max, so long-running Loop demos do not push an ever-growing detail JSON.
func capViews(views []StreamView, max int) []StreamView {
	if len(views) <= max {
		return views
	}
	isTerminal := func(v StreamView) bool {
		switch v.State {
		case "done", "cancelled", "replaced", "rejected", "failed":
			return true
		default:
			return false
		}
	}
	kept := make([]StreamView, 0, max)
	for _, v := range views {
		if !isTerminal(v) {
			kept = append(kept, v)
		}
	}
	for i := len(views) - 1; i >= 0 && len(kept) < max; i-- {
		if isTerminal(views[i]) {
			kept = append(kept, views[i])
		}
	}
	sort.Slice(kept, func(i, j int) bool { return kept[i].ID < kept[j].ID })
	return kept
}

// FrameTailFunc returns recent frame events for a connection (web hub ring).
type FrameTailFunc func(connID string, n int) []mux.FrameEvent

// Snapshot builds the current state. selected may be "" for the fleet list
// only; tail may be nil.
func (f *Fleet) Snapshot(selected string, tail FrameTailFunc) Snapshot {
	now := time.Since(f.epoch).Seconds()
	snap := Snapshot{T: now, Counters: f.Counters(), Audit: f.LastAudit(), NegativeNow: f.NegativeCreditCount()}
	if snap.Audit.AtMs == 0 {
		snap.Audit.OK = true
	}

	conns := make([]ConnSummary, 0, len(f.devices))
	var sel *ConnDetail
	for _, d := range f.devices {
		cs, views, groups := d.buildView(f)
		conns = append(conns, cs)
		if d.ConnID == selected {
			detail := &ConnDetail{ConnSummary: cs, Streams: capViews(views, 160), Groups: groups,
				PushPolicy: d.Cli.PushPolicy(), HeaderInfo: map[uint32]HeaderInfo{}}
			d.hdrMu.Lock()
			for k, v := range d.hdr {
				detail.HeaderInfo[k] = v
			}
			d.hdrMu.Unlock()
			if tail != nil {
				detail.FrameTail = tail(d.ConnID, 240)
			}
			sel = detail
		}
	}
	sort.Slice(conns, func(i, j int) bool { return conns[i].ID < conns[j].ID })
	snap.Connections = conns
	snap.Selected = sel
	return snap
}

func (d *Device) buildView(f *Fleet) (ConnSummary, []StreamView, []GroupView) {
	srvStreams := d.Srv.Session().Streams()
	cliByID := map[uint32]*mux.Stream{}
	var winUpdates int64
	for _, st := range d.Cli.Session().Streams() {
		cliByID[st.ID] = st
		winUpdates += int64(st.WindowCount.Load())
	}
	ab, ba := d.Pair.Stats()
	prof := d.profile()

	cs := ConnSummary{
		ID: d.ConnID, DeviceID: d.ID,
		RateBps: prof.RateBps, LatencyMs: prof.LatencyMs,
		DrainBps: prof.DrainBps, Margin: prof.Margin,
		C2sBytes: ab.TxBytes, S2cBytes: ba.TxBytes,
		Frames: ab.TxFrames + ba.TxFrames, WindowUpdates: winUpdates,
		Running: true,
	}

	views := make([]StreamView, 0, len(srvStreams))
	var starveSum, durSum int64
	neg := 0
	groupMap := map[string]*GroupView{}
	var groupOrder []string

	for _, ss := range srvStreams {
		cs.Total++
		state := mux.StreamState(ss.State.Load())
		switch state {
		case mux.StDone:
			cs.Done++
		case mux.StCancelled:
			cs.Cancelled++
		case mux.StReplaced:
			cs.Replaced++
		case mux.StFailed:
			cs.Failed++
		case mux.StRejected:
			cs.PushRejected++
		default:
			cs.Active++
		}
		if ss.Push && state == mux.StDone {
			cs.PushAccepted++
		}
		if state == mux.StReady && ss.Credit() < 0 {
			neg++
		}

		cv := StreamView{
			ID: ss.ID, Kind: ss.Kind, Key: ss.Key, Lang: ss.Lang, Group: ss.Group,
			Push: ss.Push, Priority: int(ss.Priority.Load()), Weight: int(ss.Weight.Load()),
			Deps:  append([]uint32(nil), ss.Deps...),
			State: state.String(),
			Size:  ss.DataSize, Sent: ss.Sent.Load(),
			Window: int64(ss.SendWindow.Load()), Credit: ss.Credit(),
			Progress: 0, StarveMs: ss.StarveNs.Load() / 1e6,
			WindowUpdates: int64(ss.WinUpdateCnt.Load()),
			DataFrames:    ss.DataFrames.Load(),
		}
		if ss.DataSize > 0 {
			cv.Progress = float64(ss.Sent.Load()) / float64(ss.DataSize)
		}
		if fn := ss.FirstDataNs.Load(); fn > 0 {
			cv.FirstByteMs = float64(fn-ss.CreatedAt.UnixNano()) / 1e6
		}
		fin := ss.FinishedNs.Load()
		durNs := int64(0)
		if fin > 0 {
			durNs = fin - ss.CreatedAt.UnixNano()
			cv.TotalMs = float64(durNs) / 1e6
		} else {
			durNs = time.Since(ss.CreatedAt).Nanoseconds()
			cv.TotalMs = float64(durNs) / 1e6
		}
		if ss.StarveNs.Load() > 0 && durNs > 0 {
			cv.IdleRatio = float64(ss.StarveNs.Load()) / float64(durNs)
			if cv.IdleRatio > 1 {
				cv.IdleRatio = 1
			}
			starveSum += ss.StarveNs.Load()
			durSum += durNs
		}

		if cs2 := cliByID[ss.ID]; cs2 != nil {
			cv.ClientState = mux.StreamState(cs2.State.Load()).String()
			cv.Received = cs2.Received.Load()
			cv.Consumed = cs2.Consumed.Load()
			cv.Buffered = cs2.Buffered()
			cv.Margin = cs2.Margin.Load()
			cv.Advertised = cs2.Advertised.Load()
			cv.ReceiverFree = cs2.ReceiverFree()
			d.hdrMu.Lock()
			cv.HeaderInfo = d.hdr[ss.ID]
			cv.HeaderEvents = append([]client.HeaderEvent(nil), d.hdrLog[ss.ID]...)
			d.hdrMu.Unlock()
		}
		views = append(views, cv)

		g, ok := groupMap[ss.Group]
		if !ok {
			g = &GroupView{Group: ss.Group, Lang: ss.Lang}
			groupMap[ss.Group] = g
			groupOrder = append(groupOrder, ss.Group)
		}
		g.Bytes += ss.Sent.Load()
		switch state {
		case mux.StDone:
			g.Done++
		case mux.StCancelled:
			g.Cancelled++
		case mux.StReplaced:
			g.Replaced++
			g.RefundedBytes += ss.Sent.Load()
		case mux.StFailed:
			g.Failed++
		default:
			g.Active++
		}
	}
	cs.NegativeCredit = neg
	cs.StarveMs = starveSum / 1e6
	if durSum > 0 {
		cs.IdleRatio = float64(starveSum) / float64(durSum)
		if cs.IdleRatio > 1 {
			cs.IdleRatio = 1
		}
	}

	sort.Slice(views, func(i, j int) bool { return views[i].ID < views[j].ID })
	groups := make([]GroupView, 0, len(groupOrder))
	for _, g := range groupOrder {
		groups = append(groups, *groupMap[g])
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].Group > groups[j].Group })
	return cs, views, groups
}
