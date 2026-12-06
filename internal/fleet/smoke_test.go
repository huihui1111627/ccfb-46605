package fleet

import (
	"context"
	"testing"
	"time"
)

// TestSelfTestSmall runs the full acceptance pipeline (seeded fleet + all
// seven feature cases) at a small device count and requires a green verdict.
// The canonical hundreds-device run is `go run ./cmd/selfcheck -n 300`.
func TestSelfTestSmall(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	rep := RunSelfTest(ctx, 6, 424242)
	if !rep.Pass {
		t.Fatalf("self-test failed:\n%s", FormatReport(rep))
	}
	if rep.ByteVerified == 0 || rep.IntegrityFail != 0 {
		t.Fatalf("unexpected verification counts: verified=%d fail=%d", rep.ByteVerified, rep.IntegrityFail)
	}
	for _, c := range rep.Cases {
		if !c.OK {
			t.Errorf("feature case %s failed: %s", c.Name, c.Detail)
		}
	}
	if !rep.Audit.OK {
		t.Errorf("ledger audit mismatch: %+v", rep.Audit)
	}
}
