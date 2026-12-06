package fleet

import (
	"bytes"
	"fmt"
	"sync"
	"time"

	"guideflow/internal/client"
	"guideflow/internal/link"
	"guideflow/internal/mux"
	"guideflow/internal/proto"
	"guideflow/internal/resource"
	"guideflow/internal/server"
)

// CaseResult is one targeted feature/acceptance case.
type CaseResult struct {
	Name    string             `json:"name"`
	OK      bool               `json:"ok"`
	Detail  string             `json:"detail"`
	Metrics map[string]float64 `json:"metrics,omitempty"`
}

type pushEvent struct {
	streamID uint32
	key      string
	accepted bool
	reason   string
}

type caseEnv struct {
	name  string
	store *resource.Store
	pair  *link.Pair
	cli   *client.Client
	srv   *server.Server

	resMu     sync.Mutex
	results   []*client.Result
	pushCh    chan pushEvent
	replaceCh chan proto.ReplaceAckMsg
}

func newCaseEnv(name string, seed int64, rateBps float64, latency, drain time.Duration, margin uint64, push bool,
	hasResource func(key, sha string) bool) *caseEnv {
	store := resource.NewStore(seed)
	cfg := link.NewConfig(rateBps, latency)
	pair, cc, sc := link.NewPair("case-"+name, cfg)
	e := &caseEnv{
		name: name, store: store, pair: pair,
		pushCh:    make(chan pushEvent, 8),
		replaceCh: make(chan proto.ReplaceAckMsg, 4),
	}
	hooks := client.Hooks{
		OnResult: func(r *client.Result) {
			e.resMu.Lock()
			e.results = append(e.results, r)
			e.resMu.Unlock()
		},
		OnReplaceAck: func(_ string, a proto.ReplaceAckMsg) {
			select {
			case e.replaceCh <- a:
			default:
			}
		},
		OnPush: func(_ string, st *mux.Stream, msg proto.PushMsg, accepted bool, reason string) {
			e.pushCh <- pushEvent{streamID: st.ID, key: msg.Key, accepted: accepted, reason: reason}
		},
		HasResource: hasResource,
	}
	e.cli = client.New(client.Config{
		DeviceID: "case-" + name, ConnID: "case-" + name,
		Margin: margin, PushMargin: margin,
		DrainBps:  float64(drain) / float64(time.Second),
		GrantStep: 1024, GrantMaxAge: 100 * time.Millisecond,
		PushPolicy: "missing-only", DrainInterval: 10 * time.Millisecond,
	}, cc, time.Now(), nil, hooks)
	e.srv = server.Serve(server.Config{
		ConnID: "case-" + name, Conn: sc, Epoch: time.Now(), Store: store,
		PushEnabled: push, HintDelay: 0, SendTick: 2 * time.Millisecond, PushAckWait: 2 * time.Second,
	})
	e.cli.Start()
	return e
}

func (e *caseEnv) close() {
	e.cli.Close()
	e.srv.Close()
	e.pair.Close()
}

func (e *caseEnv) resultFor(id uint32) *client.Result {
	e.resMu.Lock()
	defer e.resMu.Unlock()
	for _, r := range e.results {
		if r.StreamID == id {
			return r
		}
	}
	return nil
}

func (e *caseEnv) waitResult(id uint32, timeout time.Duration) *client.Result {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if r := e.resultFor(id); r != nil {
			return r
		}
		time.Sleep(10 * time.Millisecond)
	}
	return e.resultFor(id)
}

func (e *caseEnv) waitServerState(id uint32, want mux.StreamState, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if st := e.srv.Session().GetStream(id); st != nil && mux.StreamState(st.State.Load()) == want {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

func (e *caseEnv) waitCreditNegative(id uint32, timeout time.Duration) (int64, bool) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if st := e.srv.Session().GetStream(id); st != nil && st.Credit() < 0 {
			return st.Credit(), true
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st := e.srv.Session().GetStream(id); st != nil {
		return st.Credit(), false
	}
	return 0, false
}

func (e *caseEnv) waitSentAtLeast(id uint32, n uint64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if st := e.srv.Session().GetStream(id); st != nil && st.Sent.Load() >= n {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// waitSentStable samples Sent until it is unchanged across one gap (longer
// than a max chunk's serialization time) or the timeout elapses.
func (e *caseEnv) waitSentStable(id uint32, gap, timeout time.Duration) (uint64, uint64, bool) {
	deadline := time.Now().Add(timeout)
	last := uint64(0)
	if st := e.srv.Session().GetStream(id); st != nil {
		last = st.Sent.Load()
	}
	for time.Now().Before(deadline) {
		time.Sleep(gap)
		cur := uint64(0)
		if st := e.srv.Session().GetStream(id); st != nil {
			cur = st.Sent.Load()
		}
		if cur == last {
			return last, cur, true
		}
		last = cur
	}
	return last, last, false
}

func (e *caseEnv) quiesce(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ab, ba := e.pair.PendingBytes()
		if ab == 0 && ba == 0 {
			time.Sleep(150 * time.Millisecond) // let the reader parse final frames
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func byteCheck(e *caseEnv, r *client.Result) (bool, string) {
	if r == nil {
		return false, "no result"
	}
	res, ok := e.store.Resource(r.Key)
	if !ok {
		return false, "catalog missing " + r.Key
	}
	if !r.ChecksumOK {
		return false, fmt.Sprintf("trailer checksum mismatch trailer=%s computed=%s", r.TrailerSHA, r.ComputedSHA)
	}
	if !r.HintSeqOK || r.HintCount != 2 {
		return false, fmt.Sprintf("hint ordering/count wrong: count=%d seqOK=%v", r.HintCount, r.HintSeqOK)
	}
	if !r.OrderOK || r.Status != "200" {
		return false, fmt.Sprintf("header order/status wrong: orderOK=%v status=%q", r.OrderOK, r.Status)
	}
	if !bytes.Equal(r.Got, res.Content) {
		return false, fmt.Sprintf("byte mismatch for %s: got %d bytes want %d", r.Key, len(r.Got), len(res.Content))
	}
	if r.ComputedSHA != res.SHA256 {
		return false, "sha mismatch vs catalog"
	}
	return true, fmt.Sprintf("%s %d bytes verified; hints=%d headers=%d trailers=%d", r.Kind, len(r.Got), r.HintCount, r.HeaderFields, r.TrailerFields)
}

// RunFeatureCases executes the seven acceptance scenarios deterministically.
func RunFeatureCases() []CaseResult {
	var out []CaseResult
	out = append(out, caseByteCorrect())
	out = append(out, casePriorityContention())
	out = append(out, caseNegativeMargin())
	out = append(out, caseCancelInflight())
	out = append(out, caseReplaceRefund())
	out = append(out, casePushReject())
	out = append(out, casePushAccept())
	return out
}

// 1. One large resource: every byte correct + ordered hints/headers/trailer.
func caseByteCorrect() CaseResult {
	e := newCaseEnv("byte", 101, 2_000_000, 10*time.Millisecond, 1<<20, 4<<20, false, nil)
	defer e.close()
	key := resource.ImageKey("zh", "spot-01")
	st, err := e.cli.Request(client.RequestSpec{Key: key, Lang: "zh", Group: "g", Priority: 100, Weight: 1, Margin: 4 << 20})
	if err != nil {
		return CaseResult{Name: "byte-correct", OK: false, Detail: err.Error()}
	}
	r := e.waitResult(st.ID, 15*time.Second)
	ok, detail := byteCheck(e, r)
	return CaseResult{Name: "byte-correct", OK: ok, Detail: detail}
}

// 2. Big low-priority image in flight; high-priority audio must get its first
// byte within the bound despite the narrow link.
func casePriorityContention() CaseResult {
	e := newCaseEnv("prio", 202, 64_000, 100*time.Millisecond, 64<<10, 1<<20, false, nil)
	defer e.close()
	imgKey := resource.ImageKey("en", "spot-02")
	img, err := e.cli.Request(client.RequestSpec{Key: imgKey, Lang: "en", Group: "g", Priority: 10, Weight: 1, Margin: 1 << 20})
	if err != nil {
		return CaseResult{Name: "priority-contention", OK: false, Detail: err.Error()}
	}
	if !e.waitSentAtLeast(img.ID, mux.ChunkPayload, 10*time.Second) {
		return CaseResult{Name: "priority-contention", OK: false, Detail: "image never started"}
	}
	time.Sleep(120 * time.Millisecond) // let an image chunk be in the pipe

	audioKey := resource.AudioKey("zh", "spot-03")
	t0 := time.Now()
	audio, err := e.cli.Request(client.RequestSpec{Key: audioKey, Lang: "zh", Group: "g", Priority: 255, Weight: 4, Margin: 1 << 20})
	if err != nil {
		return CaseResult{Name: "priority-contention", OK: false, Detail: err.Error()}
	}
	r := e.waitResult(audio.ID, 30*time.Second)
	if r == nil {
		return CaseResult{Name: "priority-contention", OK: false, Detail: "audio timed out", Metrics: map[string]float64{"elapsedMs": float64(time.Since(t0).Milliseconds())}}
	}
	ok, detail := byteCheck(e, r)
	firstMs := r.FirstByteMs
	const boundMs = 3000.0
	pass := ok && firstMs <= boundMs
	return CaseResult{
		Name: "priority-contention", OK: pass,
		Detail:  fmt.Sprintf("audio first byte %.0f ms (bound %.0f ms); %s", firstMs, boundMs, detail),
		Metrics: map[string]float64{"audioFirstByteMs": firstMs, "boundMs": boundMs, "audioBytes": float64(len(r.Got))},
	}
}

// 3. Lower the receiver margin below bytes already sent -> negative credit,
// sender starves; reopening restores and the resource verifies.
func caseNegativeMargin() CaseResult {
	e := newCaseEnv("negwin", 303, 256_000, 20*time.Millisecond, 4096, 64<<10, false, nil)
	defer e.close()
	key := resource.AudioKey("zh", "spot-04")
	st, err := e.cli.Request(client.RequestSpec{Key: key, Lang: "zh", Group: "g", Priority: 200, Weight: 2, Margin: 64 << 10})
	if err != nil {
		return CaseResult{Name: "negative-margin", OK: false, Detail: err.Error()}
	}
	if !e.waitSentAtLeast(st.ID, 20_000, 15*time.Second) {
		return CaseResult{Name: "negative-margin", OK: false, Detail: "stream did not send 20KB"}
	}
	if err := e.cli.SetMargin(st.ID, 2048); err != nil {
		return CaseResult{Name: "negative-margin", OK: false, Detail: err.Error()}
	}
	credit, neg := e.waitCreditNegative(st.ID, 3*time.Second)
	time.Sleep(500 * time.Millisecond)
	ss := e.srv.Session().GetStream(st.ID)
	starveMs := int64(0)
	if ss != nil {
		starveMs = ss.StarveNs.Load() / 1e6
	}
	if err := e.cli.SetMargin(st.ID, 1<<20); err != nil {
		return CaseResult{Name: "negative-margin", OK: false, Detail: err.Error()}
	}
	r := e.waitResult(st.ID, 25*time.Second)
	ok, detail := byteCheck(e, r)
	pass := neg && starveMs > 50 && ok
	return CaseResult{
		Name: "negative-margin", OK: pass,
		Detail:  fmt.Sprintf("negativeCredit=%v credit=%d starveMs=%d; %s", neg, credit, starveMs, detail),
		Metrics: map[string]float64{"creditAtCorrection": float64(credit), "starveMs": float64(starveMs)},
	}
}

// 4. Cancel mid-transfer: server stops, in-flight bytes reconcile exactly.
func caseCancelInflight() CaseResult {
	e := newCaseEnv("cancel", 404, 64_000, 150*time.Millisecond, 1024, 16<<10, false, nil)
	defer e.close()
	key := resource.ImageKey("zh", "spot-05")
	st, err := e.cli.Request(client.RequestSpec{Key: key, Lang: "zh", Group: "g", Priority: 50, Weight: 1, Margin: 16 << 10})
	if err != nil {
		return CaseResult{Name: "cancel-inflight", OK: false, Detail: err.Error()}
	}
	if !e.waitSentAtLeast(st.ID, 4096, 10*time.Second) {
		return CaseResult{Name: "cancel-inflight", OK: false, Detail: "no data before cancel"}
	}
	if err := e.cli.Cancel(st.ID, proto.ReasonUserCancel); err != nil {
		return CaseResult{Name: "cancel-inflight", OK: false, Detail: err.Error()}
	}
	if !e.waitServerState(st.ID, mux.StCancelled, 4*time.Second) {
		return CaseResult{Name: "cancel-inflight", OK: false, Detail: "server did not mark cancelled"}
	}
	ss := e.srv.Session().GetStream(st.ID)
	// The chunk already being serialized when CANCEL was processed is allowed
	// to land and be accounted; then Sent must stay stable.
	sentA, sentB, stopped := e.waitSentStable(st.ID, 350*time.Millisecond, 4*time.Second)
	e.quiesce(5 * time.Second)
	cs := e.cli.Session().GetStream(st.ID)
	reconciled := cs != nil && ss.Sent.Load() == cs.Received.Load() && cs.Received.Load() > 0
	noResult := e.resultFor(st.ID) == nil
	pass := stopped && reconciled && noResult
	detail := fmt.Sprintf("sentAtCancel=%d sentAfter=%d stopped=%v; serverSent=%d clientRecv=%d reconciled=%v; completedResult=%v",
		sentA, sentB, stopped, ss.Sent.Load(), func() uint64 {
			if cs != nil {
				return cs.Received.Load()
			}
			return 0
		}(), reconciled, !noResult)
	return CaseResult{Name: "cancel-inflight", OK: pass, Detail: detail}
}

// 5. Language replacement: old group stopped, per-stream sent/received
// reconciliation and refund totals; new group completes.
func caseReplaceRefund() CaseResult {
	e := newCaseEnv("replace", 505, 1_000_000, 10*time.Millisecond, 1<<20, 1<<20, false, nil)
	defer e.close()
	g1 := "case-g1"
	audioKey := resource.AudioKey("zh", "spot-06")
	a, err := e.cli.Request(client.RequestSpec{Key: audioKey, Lang: "zh", Group: g1, Priority: 220, Weight: 4, Margin: 1 << 20})
	if err != nil {
		return CaseResult{Name: "replace-refund", OK: false, Detail: err.Error()}
	}
	imgKey := resource.ImageKey("zh", "spot-06")
	img, err := e.cli.Request(client.RequestSpec{Key: imgKey, Lang: "zh", Group: g1, Priority: 15, Weight: 1, Margin: 1 << 20})
	if err != nil {
		return CaseResult{Name: "replace-refund", OK: false, Detail: err.Error()}
	}
	if !e.waitSentAtLeast(a.ID, 1, 10*time.Second) {
		return CaseResult{Name: "replace-refund", OK: false, Detail: "old group never sent"}
	}
	time.Sleep(100 * time.Millisecond)
	if err := e.cli.ReplaceGroup(g1, "case-g2", "en"); err != nil {
		return CaseResult{Name: "replace-refund", OK: false, Detail: err.Error()}
	}
	text, err := e.cli.Request(client.RequestSpec{Key: resource.TextKey("en", "spot-06"), Lang: "en", Group: "case-g2", Priority: 100, Weight: 1, Margin: 1 << 20})
	if err != nil {
		return CaseResult{Name: "replace-refund", OK: false, Detail: err.Error()}
	}
	var ack proto.ReplaceAckMsg
	select {
	case ack = <-e.replaceCh:
	case <-time.After(4 * time.Second):
		return CaseResult{Name: "replace-refund", OK: false, Detail: "no ReplaceAck"}
	}
	e.quiesce(5 * time.Second)
	allReconciled := len(ack.Stopped) > 0
	var refundSum uint64
	for _, rc := range ack.Stopped {
		refundSum += rc.Sent
		cs := e.cli.Session().GetStream(rc.StreamID)
		if cs == nil || cs.Received.Load() != rc.Sent {
			allReconciled = false
		}
		if st := e.srv.Session().GetStream(rc.StreamID); st == nil || mux.StreamState(st.State.Load()) != mux.StReplaced {
			allReconciled = false
		}
	}
	ackOK := ack.Refunded == refundSum
	r := e.waitResult(text.ID, 10*time.Second)
	ok2, detail2 := byteCheck(e, r)
	// Old-group streams must not produce completion results (they were replaced).
	oldNoResult := e.resultFor(a.ID) == nil && e.resultFor(img.ID) == nil
	pass := allReconciled && ackOK && ok2 && oldNoResult
	return CaseResult{
		Name: "replace-refund", OK: pass,
		Detail: fmt.Sprintf("stopped=%d refunded=%d sumSent=%d reconciled=%v; newGroup: %s; oldResultsAbsent=%v",
			len(ack.Stopped), ack.Refunded, refundSum, allReconciled, detail2, oldNoResult),
		Metrics: map[string]float64{"refundedBytes": float64(ack.Refunded), "stoppedStreams": float64(len(ack.Stopped))},
	}
}

// 6. Server pushes a subtitle the client already has -> reject, no duplicate.
func casePushReject() CaseResult {
	subKey := resource.SubtitleKeyFor(resource.AudioKey("ja", "spot-07"))
	e := newCaseEnv("pushrej", 606, 1_000_000, 10*time.Millisecond, 1<<20, 1<<20, true,
		func(key, sha string) bool { return key == subKey })
	defer e.close()
	audioKey := resource.AudioKey("ja", "spot-07")
	a, err := e.cli.Request(client.RequestSpec{Key: audioKey, Lang: "ja", Group: "g", Priority: 220, Weight: 4, Margin: 1 << 20})
	if err != nil {
		return CaseResult{Name: "push-reject-already-have", OK: false, Detail: err.Error()}
	}
	var ev pushEvent
	got := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case ev = <-e.pushCh:
			if ev.key == subKey {
				got = true
			}
		default:
			if got {
				goto checked
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
checked:
	if !got {
		return CaseResult{Name: "push-reject-already-have", OK: false, Detail: "no push announcement"}
	}
	if ev.accepted || ev.reason != "already-have" {
		return CaseResult{Name: "push-reject-already-have", OK: false, Detail: fmt.Sprintf("unexpected decision accepted=%v reason=%q", ev.accepted, ev.reason)}
	}
	if !e.waitServerState(ev.streamID, mux.StRejected, 3*time.Second) {
		return CaseResult{Name: "push-reject-already-have", OK: false, Detail: "push stream not rejected server-side"}
	}
	r := e.waitResult(a.ID, 15*time.Second)
	ok, detail := byteCheck(e, r)
	return CaseResult{Name: "push-reject-already-have", OK: ok, Detail: "push rejected as already-have; audio: " + detail}
}

// 7. Server push accepted and delivered as its own stream, byte-correct.
func casePushAccept() CaseResult {
	e := newCaseEnv("pushacc", 707, 1_000_000, 10*time.Millisecond, 1<<20, 1<<20, true, nil)
	defer e.close()
	audioKey := resource.AudioKey("fr", "spot-08")
	subKey := resource.SubtitleKeyFor(audioKey)
	a, err := e.cli.Request(client.RequestSpec{Key: audioKey, Lang: "fr", Group: "g", Priority: 220, Weight: 4, Margin: 1 << 20})
	if err != nil {
		return CaseResult{Name: "push-accept", OK: false, Detail: err.Error()}
	}
	var ev pushEvent
	got := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case ev = <-e.pushCh:
			if ev.key == subKey {
				got = true
			}
		case <-time.After(10 * time.Millisecond):
		}
		if got {
			break
		}
	}
	if !got {
		return CaseResult{Name: "push-accept", OK: false, Detail: "no push announcement"}
	}
	if !ev.accepted {
		return CaseResult{Name: "push-accept", OK: false, Detail: "push was rejected: " + ev.reason}
	}
	pr := e.waitResult(ev.streamID, 15*time.Second)
	okPush, detailPush := byteCheck(e, pr)
	ar := e.waitResult(a.ID, 15*time.Second)
	okAudio, detailAudio := byteCheck(e, ar)
	pass := okPush && okAudio
	return CaseResult{
		Name: "push-accept", OK: pass,
		Detail:  fmt.Sprintf("push stream %d: %s; audio: %s", ev.streamID, detailPush, detailAudio),
		Metrics: map[string]float64{"pushStreamID": float64(ev.streamID)},
	}
}
