// Command selfcheck runs the fixed-seed acceptance simulation: hundreds of
// guide devices over narrow/slow simulated links with random resource sizes,
// cancels, priority changes and margin corrections, plus seven isolated
// feature cases. It verifies byte correctness of every completed request and
// cross-end receive-capacity ledger consistency, then exits non-zero on any
// failed criterion.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"guideflow/internal/fleet"
)

func main() {
	n := flag.Int("n", 300, "number of simulated guide devices")
	seed := flag.Int64("seed", 20261204, "fixed random seed")
	timeout := flag.Duration("timeout", 15*time.Minute, "overall run timeout")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	rep := fleet.RunSelfTest(ctx, *n, *seed)
	fmt.Print(fleet.FormatReport(rep))
	if !rep.Pass {
		os.Exit(1)
	}
}
