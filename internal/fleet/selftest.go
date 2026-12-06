package fleet

import (
	"context"
	"fmt"
	"time"

	"guideflow/internal/resource"
)

// SelfTestReport is the machine-readable acceptance verdict.
type SelfTestReport struct {
	Seed          int64        `json:"seed"`
	Devices       int          `json:"devices"`
	DurationMs    int64        `json:"durationMs"`
	Counters      Counters     `json:"counters"`
	Records       int          `json:"records"`
	ByteVerified  int          `json:"byteVerified"`
	IntegrityFail int          `json:"integrityFail"`
	Audit         AuditReport  `json:"audit"`
	Cases         []CaseResult `json:"cases"`
	ContentionMs  float64      `json:"contentionFirstByteMs"`
	Pass          bool         `json:"pass"`
	Failures      []string     `json:"failures"`
}

// RunSelfTest runs the fixed-seed hundreds-device stress simulation and the
// targeted feature cases, then evaluates every acceptance criterion.
func RunSelfTest(ctx context.Context, n int, seed int64) SelfTestReport {
	start := time.Now()
	rep := SelfTestReport{Seed: seed, Devices: n}
	addFailure := func(format string, args ...any) {
		rep.Failures = append(rep.Failures, fmt.Sprintf(format, args...))
	}

	store := resource.NewStressStore(seed)
	f := New(Options{
		N: n, Seed: seed, Stress: true, Loop: false, Push: true,
		HintDelay: 4 * time.Millisecond, AuditEvery: 200 * time.Millisecond,
		Store: store,
	})

	runCtx, cancelRun := context.WithTimeout(ctx, 10*time.Minute)
	defer cancelRun()
	cancelFleet, _ := f.Start(runCtx)

	f.WaitScenarios(runCtx)
	allTerminal := f.WaitAllTerminal(runCtx, 240*time.Second)
	if !allTerminal {
		for _, line := range f.LingeringStreams(24) {
			addFailure("lingering stream: %s", line)
		}
	}
	audit := f.WaitReconciled(runCtx, 30*time.Second)
	rep.Audit = audit

	// Targeted protocol/feature cases (isolated pairs with strict asserts).
	rep.Cases = RunFeatureCases()
	for _, c := range rep.Cases {
		if !c.OK {
			addFailure("case %s failed: %s", c.Name, c.Detail)
		}
		if c.Name == "priority-contention" {
			rep.ContentionMs = c.Metrics["audioFirstByteMs"]
			if rep.ContentionMs > 3000 {
				addFailure("high-priority audio first byte %.0fms exceeds 3000ms bound", rep.ContentionMs)
			}
		}
	}

	finalAudit := f.Audit(true)
	rep.Audit = finalAudit
	if !finalAudit.OK {
		addFailure("ledger consistency audit found %d mismatch(es)", finalAudit.Mismatches)
		for _, c := range finalAudit.Checks {
			if !c.OK {
				addFailure("audit: %s — %s", c.Name, c.Detail)
			}
		}
	}

	ctr := f.Counters()
	rep.Counters = ctr
	recs := f.Records()
	rep.Records = len(recs)
	rep.ByteVerified = int(ctr.ByteVerified)
	rep.IntegrityFail = int(ctr.IntegrityFail)

	if ctr.IntegrityFail != 0 {
		addFailure("%d completed requests failed byte/checksum verification", ctr.IntegrityFail)
	}
	if int(ctr.ByteVerified) != len(recs) {
		addFailure("verified count %d != completion records %d", ctr.ByteVerified, len(recs))
	}
	if len(recs) < n*2 {
		addFailure("only %d completed requests across %d devices (expected >= %d)", len(recs), n, n*2)
	}
	// Every recorded completion must be byte-perfect (defensive double check).
	for _, r := range recs {
		if !r.ByteOK {
			addFailure("record %s#%d %s not byte-correct (checksumOK=%v)", r.ConnID, r.StreamID, r.Key, r.SHAOK)
		}
	}
	// The stress run must actually have exercised negative credit and the
	// dashboard-visible starvation path somewhere in the fleet.
	if ctr.MarginLowered == 0 {
		addFailure("no mid-transfer margin corrections were exercised")
	}

	cancelFleet()
	f.Stop()
	rep.DurationMs = time.Since(start).Milliseconds()
	rep.Pass = len(rep.Failures) == 0
	return rep
}

// FormatReport renders the human-readable self-test report.
func FormatReport(r SelfTestReport) string {
	s := ""
	s += "============================================================\n"
	s += " GuideFlow self-test (fixed seed)\n"
	s += "============================================================\n"
	s += fmt.Sprintf("seed=%d devices=%d duration=%dms pass=%v\n", r.Seed, r.Devices, r.DurationMs, r.Pass)
	s += "------------------------------------------------------------\n"
	c := r.Counters
	s += fmt.Sprintf("requests=%d completed=%d byteVerified=%d integrityFail=%d\n",
		c.Requests, c.Completed, c.ByteVerified, c.IntegrityFail)
	s += fmt.Sprintf("cancelled=%d replaced=%d failed=%d timeoutRounds=%d\n",
		c.Cancelled, c.Replaced, c.Failed, c.TimeoutRounds)
	s += fmt.Sprintf("push announced=%d accepted=%d rejected=%d\n",
		c.PushAnnounced, c.PushAccepted, c.PushRejected)
	s += fmt.Sprintf("marginLowered=%d langSwitches=%d\n", c.MarginLowered, c.SwitchLang)
	s += fmt.Sprintf("contention audio first-byte=%.0fms (bound 3000ms)\n", r.ContentionMs)
	s += "------------------------------------------------------------\n"
	s += "feature cases:\n"
	for _, tc := range r.Cases {
		mark := "PASS"
		if !tc.OK {
			mark = "FAIL"
		}
		s += fmt.Sprintf("  [%s] %-26s %s\n", mark, tc.Name, tc.Detail)
	}
	s += "------------------------------------------------------------\n"
	if r.Audit.OK {
		s += "ledger audit: OK (both endpoints' receive-capacity counters consistent)\n"
	} else {
		s += fmt.Sprintf("ledger audit: FAIL (%d mismatches)\n", r.Audit.Mismatches)
		for _, chk := range r.Audit.Checks {
			if !chk.OK {
				s += fmt.Sprintf("  - %s: %s\n", chk.Name, chk.Detail)
			}
		}
	}
	if len(r.Failures) > 0 {
		s += "------------------------------------------------------------\nFAILURES:\n"
		for _, fl := range r.Failures {
			s += "  * " + fl + "\n"
		}
	}
	s += "============================================================\n"
	return s
}
