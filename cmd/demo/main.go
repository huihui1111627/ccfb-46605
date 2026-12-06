// Command demo runs the GuideFlow dashboard plus a continuously running
// fleet of simulated guide devices (each a client endpoint over a shaped
// simulated link) connected to in-process GuideFlow server endpoints.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"guideflow/internal/fleet"
	"guideflow/internal/web"
)

func main() {
	n := flag.Int("devices", 200, "number of simulated guide devices")
	seed := flag.Int64("seed", 20261204, "fixed random seed for scenarios/profiles")
	addr := flag.String("addr", ":8080", "dashboard HTTP listen address")
	stress := flag.Bool("stress", false, "use narrow links and slow receivers for all devices")
	flag.Parse()

	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	hub := web.NewHub()
	f := fleet.New(fleet.Options{
		N:          *n,
		Seed:       *seed,
		Stress:     *stress,
		Loop:       true, // keep generating visitor rounds so the dashboard stays live
		Push:       true,
		HintDelay:  6 * time.Millisecond,
		AuditEvery: 500 * time.Millisecond,
		FrameSink:  hub.Publish,
	})
	cancelFleet, _ := f.Start(ctx)
	defer cancelFleet()
	defer f.Stop()

	log.Printf("GuideFlow demo: %d devices, seed=%d, stress=%v", *n, *seed, *stress)
	srv := web.NewServer(*addr, f, hub, web.StaticFS())
	if err := srv.Run(ctx); err != nil {
		log.Fatalf("dashboard: %v", err)
	}
	log.Printf("shutting down")
}
