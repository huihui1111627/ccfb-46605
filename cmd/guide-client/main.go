// Command guide-client is a standalone GuideFlow client over a real TCP
// connection. It opens ONE connection to guide-server and multiplexes a
// coherent visitor batch on it: text fragment, subtitle, an audio clip that
// depends on the subtitle, and a large image — with per-request priorities,
// weights and receive margins. It then exercises a mid-transfer margin
// correction (new-minus-old delta, possibly negative credit) and a priority
// change, optionally performs a full language-group replacement, verifies
// every completed resource (trailer SHA-256 + deterministic catalog bytes),
// and writes the received payloads to -out.
//
// It is the socket-level companion of cmd/demo (which drives hundreds of
// shaped in-process devices for the dashboard/self-test).
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"guideflow/internal/client"
	"guideflow/internal/mux"
	"guideflow/internal/proto"
	"guideflow/internal/resource"
)

type collector struct {
	mu      sync.Mutex
	results []*client.Result
	notify  chan struct{}
	acks    []proto.ReplaceAckMsg
	ackCh   chan struct{}
}

func newCollector() *collector {
	return &collector{notify: make(chan struct{}, 64), ackCh: make(chan struct{}, 8)}
}

func (c *collector) onResult(r *client.Result) {
	c.mu.Lock()
	c.results = append(c.results, r)
	c.mu.Unlock()
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

func (c *collector) onReplaceAck(_ string, a proto.ReplaceAckMsg) {
	c.mu.Lock()
	c.acks = append(c.acks, a)
	c.mu.Unlock()
	select {
	case c.ackCh <- struct{}{}:
	default:
	}
}

func (c *collector) find(id uint32) *client.Result {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.results {
		if r.StreamID == id {
			return r
		}
	}
	return nil
}

func (c *collector) all() []*client.Result {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*client.Result, len(c.results))
	copy(out, c.results)
	return out
}

func (c *collector) lastAck() (proto.ReplaceAckMsg, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.acks) == 0 {
		return proto.ReplaceAckMsg{}, false
	}
	return c.acks[len(c.acks)-1], true
}

func main() {
	addr := flag.String("addr", "127.0.0.1:31277", "guide-server TCP address")
	seed := flag.Int64("seed", 20261204, "catalog seed (match guide-server for byte compare)")
	lang := flag.String("lang", "zh", "initial language: zh|en|ja|fr")
	spot := flag.String("spot", "spot-01", "scenic spot id, e.g. spot-01")
	outDir := flag.String("out", "./guide-out", "directory to save verified resources (empty = do not save)")
	margin := flag.Uint64("margin", 262144, "per-request initial receive margin B (bytes)")
	drainBps := flag.Float64("drain-bps", 2_000_000, "simulated upper-layer drain rate (bytes/s)")
	chaos := flag.Bool("chaos", true, "lower the image margin mid-transfer (negative credit) then reopen")
	switchLang := flag.String("switch", "", "if set (e.g. en), replace the language group mid-run with this language")
	timeout := flag.Duration("timeout", 90*time.Second, "overall wait timeout")
	flag.Parse()

	if err := run(*addr, *seed, *lang, *spot, *outDir, *margin, *drainBps, *chaos, *switchLang, *timeout); err != nil {
		fmt.Fprintf(os.Stderr, "guide-client: FAIL: %v\n", err)
		os.Exit(1)
	}
}

func run(addr string, seed int64, lang, spot, outDir string, margin uint64, drainBps float64,
	chaos bool, switchLang string, timeout time.Duration) error {
	dialer := net.Dialer{Timeout: 10 * time.Second}
	conn, err := dialer.Dial("tcp", addr)
	if err != nil {
		return fmt.Errorf("dial %s: %w", addr, err)
	}
	defer conn.Close()

	store := resource.NewStore(seed)
	coll := newCollector()
	cl := client.New(client.Config{
		DeviceID:    "tcp-client-0001",
		ConnID:      "tcp-cli-" + addr,
		Margin:      margin,
		PushMargin:  margin,
		DrainBps:    drainBps,
		GrantStep:   4096,
		GrantMaxAge: 200 * time.Millisecond,
		PushPolicy:  "missing-only",
	}, conn, time.Now(), nil, client.Hooks{
		OnResult:     coll.onResult,
		OnReplaceAck: coll.onReplaceAck,
		HasResource:  func(string, string) bool { return false }, // fresh handset: accept predicted pushes
	})
	cl.Start()
	defer cl.Close()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	group := fmt.Sprintf("tcp-g-%s-%d", lang, time.Now().UnixNano()%1_000_000)
	expected := map[uint32]string{}

	// ---- coherent batch on the single connection ----
	textID := mustRequest(cl, client.RequestSpec{
		Key: resource.TextKey(lang, spot), Lang: lang, Group: group,
		Priority: 90, Weight: 1, Margin: margin,
	}, expected, "text")
	subID := mustRequest(cl, client.RequestSpec{
		Key: resource.SubtitleKey(lang, spot), Lang: lang, Group: group,
		Priority: 150, Weight: 2, Margin: margin,
	}, expected, "subtitle")
	audioID := mustRequest(cl, client.RequestSpec{
		Key: resource.AudioKey(lang, spot), Lang: lang, Group: group,
		Priority: 220, Weight: 4, Margin: margin, Deps: []uint32{subID},
	}, expected, "audio")
	imgID := mustRequest(cl, client.RequestSpec{
		Key: resource.ImageKey(lang, spot), Lang: lang, Group: group,
		Priority: 15, Weight: 1, Margin: margin,
	}, expected, "image")

	fmt.Printf("opened %d concurrent requests on one TCP connection %s\n", len(expected), addr)
	fmt.Printf("  #%d text  %s\n  #%d subtitle %s (audio depends on it)\n  #%d audio %s\n  #%d image %s\n",
		textID, resource.TextKey(lang, spot), subID, resource.SubtitleKey(lang, spot),
		audioID, resource.AudioKey(lang, spot), imgID, resource.ImageKey(lang, spot))

	// ---- mid-transfer priority change on the audio ----
	if err := cl.ChangePriority(audioID, 255, 8); err != nil {
		fmt.Fprintf(os.Stderr, "priority change: %v\n", err)
	} else {
		fmt.Printf("  -> PRIORITY #%d changed to prio=255 weight=8 mid-flight\n", audioID)
	}

	// ---- margin correction with a possible negative-credit stall ----
	if chaos {
		runMarginChaos(cl, imgID, margin)
	}

	// ---- optional language-group replacement ----
	var newExpected map[uint32]string
	var switchAck proto.ReplaceAckMsg
	if switchLang != "" {
		newGroup := fmt.Sprintf("tcp-g-%s-%d", switchLang, time.Now().UnixNano()%1_000_000)
		// Let the old group have some bytes in flight, then replace.
		oldImg := cl.Session().GetStream(imgID)
		_ = waitReceived(oldImg, 8192, 10*time.Second)
		time.Sleep(120 * time.Millisecond)
		if err := cl.ReplaceGroup(group, newGroup, switchLang); err != nil {
			return fmt.Errorf("ReplaceGroup: %w", err)
		}
		fmt.Printf("  -> REPLACE group %s -> %s (%s): server stops old group and reconciles refund\n", group, newGroup, switchLang)

		select {
		case <-coll.ackCh:
		case <-ctx.Done():
			return fmt.Errorf("timeout waiting ReplaceAck")
		}
		var ok bool
		switchAck, ok = coll.lastAck()
		if !ok {
			return fmt.Errorf("missing ReplaceAck")
		}
		refundSum := uint64(0)
		for _, rc := range switchAck.Stopped {
			refundSum += rc.Sent
			// Last DATA frames may still be in the socket/reader pipeline;
			// poll until the receiver ledger converges to the server snapshot.
			cs := cl.Session().GetStream(rc.StreamID)
			recv := waitRecvConverge(cs, rc.Sent, 5*time.Second)
			fmt.Printf("     recon #%d sent=%d clientRecv=%d reason=%d\n", rc.StreamID, rc.Sent, recv, rc.Reason)
			if cs == nil || recv != rc.Sent {
				return fmt.Errorf("replace reconciliation mismatch on #%d: sent=%d recv=%d", rc.StreamID, rc.Sent, recv)
			}
		}
		if switchAck.Refunded != refundSum {
			return fmt.Errorf("refund total %d != sum sent %d", switchAck.Refunded, refundSum)
		}
		fmt.Printf("     ReplaceAck: stopped=%d refunded=%d (== sum sent, reconciled)\n", len(switchAck.Stopped), switchAck.Refunded)

		newExpected = map[uint32]string{}
		nText := mustRequest(cl, client.RequestSpec{Key: resource.TextKey(switchLang, spot), Lang: switchLang, Group: newGroup, Priority: 90, Weight: 1, Margin: margin}, newExpected, "new-text")
		nSub := mustRequest(cl, client.RequestSpec{Key: resource.SubtitleKey(switchLang, spot), Lang: switchLang, Group: newGroup, Priority: 150, Weight: 2, Margin: margin}, newExpected, "new-subtitle")
		nAudio := mustRequest(cl, client.RequestSpec{Key: resource.AudioKey(switchLang, spot), Lang: switchLang, Group: newGroup, Priority: 220, Weight: 4, Margin: margin, Deps: []uint32{nSub}}, newExpected, "new-audio")
		_ = nText
		_ = nSub
		_ = nAudio
	}

	// Streams the server actually stopped via the replacement are expected
	// to produce NO completion result (their assemblies were discarded).
	stoppedOld := map[uint32]bool{}
	if switchLang != "" {
		for _, rc := range switchAck.Stopped {
			stoppedOld[rc.StreamID] = true
		}
	}

	// ---- wait for the batch results (excluding replaced-away old streams) ----
	oldRequired := map[uint32]string{}
	for id, key := range expected {
		if !stoppedOld[id] {
			oldRequired[id] = key
		}
	}
	waitForResults(ctx, coll, oldRequired)
	if newExpected != nil {
		waitForResults(ctx, coll, newExpected)
	}

	// ---- verify every requested result ----
	failed := 0
	checked := 0
	allIDs := make([]uint32, 0, len(expected))
	for id := range expected {
		allIDs = append(allIDs, id)
	}
	sort.Slice(allIDs, func(i, j int) bool { return allIDs[i] < allIDs[j] })
	for _, id := range allIDs {
		if stoppedOld[id] {
			if r := coll.find(id); r != nil {
				fmt.Printf("[FAIL] replaced old stream #%d unexpectedly produced a result\n", id)
				failed++
			} else {
				fmt.Printf("[REPLACED] #%d %-38s stopped by language switch, no completion result (correct)\n", id, expected[id])
			}
			continue
		}
		r := coll.find(id)
		if r == nil {
			fmt.Printf("[FAIL] #%d %s: no result before timeout\n", id, expected[id])
			failed++
			continue
		}
		if err := verifyResult(r, store, outDir); err != nil {
			fmt.Printf("[FAIL] #%d %s: %v\n", id, r.Key, err)
			failed++
			continue
		}
		checked++
		fmt.Printf("[OK]   #%d %-42s %7d B sha=%v hints=%d order=%v firstByte=%7.0fms\n",
			id, r.Key, len(r.Got), r.ChecksumOK, r.HintCount, r.OrderOK, r.FirstByteMs)
	}
	if newExpected != nil {
		newIDs := make([]uint32, 0, len(newExpected))
		for id := range newExpected {
			newIDs = append(newIDs, id)
		}
		sort.Slice(newIDs, func(i, j int) bool { return newIDs[i] < newIDs[j] })
		for _, id := range newIDs {
			r := coll.find(id)
			if r == nil {
				fmt.Printf("[FAIL] new-group #%d: no result\n", id)
				failed++
				continue
			}
			if err := verifyResult(r, store, outDir); err != nil {
				fmt.Printf("[FAIL] new #%d %s: %v\n", id, r.Key, err)
				failed++
				continue
			}
			checked++
			fmt.Printf("[OK]   new #%d %-38s %7d B sha=%v hints=%d order=%v firstByte=%7.0fms\n",
				id, r.Key, len(r.Got), r.ChecksumOK, r.HintCount, r.OrderOK, r.FirstByteMs)
		}
	}

	// Report any server-pushed streams that also completed.
	for _, r := range coll.all() {
		if r.Kind == resource.KindSubtitle && !isRequested(expected, r.StreamID) && (newExpected == nil || !isRequested(newExpected, r.StreamID)) {
			fmt.Printf("[PUSH] #%d %-42s %7d B sha=%v (predicted push delivered on same connection)\n",
				r.StreamID, r.Key, len(r.Got), r.ChecksumOK)
			if err := verifyResult(r, store, outDir); err != nil {
				fmt.Printf("[FAIL] push #%d: %v\n", r.StreamID, err)
				failed++
			} else {
				checked++
			}
		}
	}

	fmt.Printf("\n connection %s: %d requested streams verified, %d failures\n", addr, checked, failed)
	if switchLang != "" {
		fmt.Printf(" language replacement verified: ack refunded=%d\n", switchAck.Refunded)
	}
	if failed > 0 {
		return fmt.Errorf("%d verification failure(s)", failed)
	}
	fmt.Println("guide-client: ALL REQUESTS BYTE-CORRECT AND PROTOCOL CHECKS PASSED")
	return nil
}

func mustRequest(cl *client.Client, spec client.RequestSpec, bucket map[uint32]string, label string) uint32 {
	st, err := cl.Request(spec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "request %s failed: %v\n", label, err)
		os.Exit(2)
	}
	bucket[st.ID] = spec.Key
	return st.ID
}

func waitReceived(st *mux.Stream, want uint64, timeout time.Duration) bool {
	if st == nil {
		return false
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if st.Received.Load() >= want {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return st.Received.Load() >= want
}

// runMarginChaos lowers the image's receive margin mid-transfer (the WINDOW_SET
// carries the new absolute ceiling M = Consumed + B, so the sender applies the
// new-minus-old delta; M can drop below the sender's Sent and its credit turns
// negative, stopping the scheduler), observes the receive stall, then reopens.
// The deterministic negative-credit/starve assertion is covered by the
// self-check's negative-margin feature case over the shaped link; here we only
// report the observed effect over a fast real socket.
func runMarginChaos(cl *client.Client, imgID uint32, oldMargin uint64) {
	st := cl.Session().GetStream(imgID)
	if !waitReceived(st, 20_000, 8*time.Second) {
		fmt.Printf("  ! image did not reach 20KB before margin correction\n")
		return
	}
	r0 := st.Received.Load()
	if err := cl.SetMargin(imgID, 2048); err != nil {
		fmt.Fprintf(os.Stderr, "setMargin down: %v\n", err)
		return
	}
	fmt.Printf("  -> margin B #%d: %d -> 2048 (delta补正; M=%d, sender credit may go negative)\n",
		imgID, oldMargin, st.Advertised.Load())
	time.Sleep(400 * time.Millisecond)
	r1 := st.Received.Load()
	fmt.Printf("     tightened window 400ms: client received +%d B (in-flight drain; near-zero growth = sender stopped)\n", r1-r0)
	if err := cl.SetMargin(imgID, 1<<20); err != nil {
		fmt.Fprintf(os.Stderr, "setMargin up: %v\n", err)
		return
	}
	fmt.Printf("  -> margin B #%d reopened to 1 MiB; WINDOW_SET M=%d, sender resumes\n", imgID, st.Advertised.Load())
}

// waitRecvConverge polls the client receiver ledger until it equals the
// server's snapshot Sent (all in-flight frames drained) or the timeout.
func waitRecvConverge(st *mux.Stream, want uint64, timeout time.Duration) uint64 {
	if st == nil {
		return 0
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got := st.Received.Load(); got == want {
			return got
		}
		time.Sleep(10 * time.Millisecond)
	}
	return st.Received.Load()
}

func waitForResults(ctx context.Context, coll *collector, ids map[uint32]string) {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(60 * time.Second)
	}
	for time.Now().Before(deadline) {
		all := true
		for id := range ids {
			if coll.find(id) == nil {
				all = false
				break
			}
		}
		if all {
			return
		}
		select {
		case <-coll.notify:
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return
		}
	}
}

func isRequested(bucket map[uint32]string, id uint32) bool {
	_, ok := bucket[id]
	return ok
}

func verifyResult(r *client.Result, store *resource.Store, outDir string) error {
	if r.Status != "200" {
		return fmt.Errorf("status=%q", r.Status)
	}
	if !r.ChecksumOK {
		return fmt.Errorf("trailer SHA mismatch: trailer=%s computed=%s", r.TrailerSHA, r.ComputedSHA)
	}
	if !r.OrderOK || r.HintCount != 2 || !r.HintSeqOK {
		return fmt.Errorf("metadata order/hints wrong: order=%v hints=%d seqOK=%v", r.OrderOK, r.HintCount, r.HintSeqOK)
	}
	if res, ok := store.Resource(r.Key); ok {
		if !bytes.Equal(r.Got, res.Content) {
			return fmt.Errorf("catalog byte mismatch: got %d want %d", len(r.Got), len(res.Content))
		}
		if r.ComputedSHA != res.SHA256 {
			return fmt.Errorf("catalog sha mismatch")
		}
	}
	if outDir != "" {
		p := filepath.Join(outDir, r.Key)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return fmt.Errorf("mkdir: %w", err)
		}
		if err := os.WriteFile(p, r.Got, 0o644); err != nil {
			return fmt.Errorf("save: %w", err)
		}
	}
	return nil
}
