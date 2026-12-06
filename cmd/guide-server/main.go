// Command guide-server is a standalone GuideFlow server over a real TCP
// connection. It uses the exact same custom binary framing, multiplexed
// session, flow-control and scheduling code as the in-process simulation
// fleet; the bandwidth/latency shaping lives in internal/link and is used by
// cmd/demo and cmd/selfcheck, while this command demonstrates the protocol
// over an ordinary socket (together with cmd/guide-client).
//
// Each accepted TCP connection carries many concurrent requests on the single
// GuideFlow multiplexed session.
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"guideflow/internal/mux"
	"guideflow/internal/proto"
	"guideflow/internal/resource"
	"guideflow/internal/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:31277", "TCP listen address")
	seed := flag.Int64("seed", 20261204, "deterministic catalog seed (match guide-client)")
	push := flag.Bool("push", true, "enable predictive subtitle push for audio requests")
	flag.Parse()

	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen %s: %v", *addr, err)
	}
	log.Printf("GuideFlow TCP server listening on %s (seed=%d, push=%v)", *addr, *seed, *push)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store := resource.NewStore(*seed)

	var mu sync.Mutex
	var srvs []*server.Server
	closeAll := func() {
		mu.Lock()
		all := srvs
		srvs = nil
		mu.Unlock()
		for _, s := range all {
			s.Close()
		}
	}
	go func() {
		<-ctx.Done()
		closeAll()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("accept: %v", err)
			continue
		}
		connID := "tcp-" + conn.RemoteAddr().String()
		log.Printf("connection from %s", conn.RemoteAddr())

		srv := server.Serve(server.Config{
			ConnID:      connID,
			Conn:        conn,
			Epoch:       time.Now(),
			Store:       store,
			PushEnabled: *push,
			HintDelay:   2 * time.Millisecond,
			SendTick:    5 * time.Millisecond,
			Hooks: server.Hooks{
				OnRequest: func(_ string, st *mux.Stream, msg proto.RequestMsg) {
					log.Printf("[%s] REQUEST #%d %s lang=%s prio=%d w=%d win=%d deps=%v",
						connID, st.ID, msg.Key, msg.Lang, msg.Priority, msg.Weight, msg.InitialWindow, msg.Deps)
				},
				OnTerminal: func(_ string, st *mux.Stream) {
					log.Printf("[%s] stream #%d terminal=%s sent=%d/%d",
						connID, st.ID, mux.StreamState(st.State.Load()).String(), st.Sent.Load(), st.DataSize)
				},
				OnReplace: func(_ string, oldGroup string, recon []proto.StreamRecon) {
					refund := uint64(0)
					for _, r := range recon {
						refund += r.Sent
					}
					log.Printf("[%s] REPLACE old=%s stopped=%d refunded=%d", connID, oldGroup, len(recon), refund)
				},
				OnPushAnnounced: func(_ string, st *mux.Stream, msg proto.PushMsg) {
					log.Printf("[%s] PUSH #%d %s (for #%d, %s)", connID, st.ID, msg.Key, msg.ForStream, msg.Reason)
				},
				OnPushResolved: func(_ string, st *mux.Stream, accepted bool, reason string) {
					log.Printf("[%s] PUSH #%d resolved accepted=%v reason=%s", connID, st.ID, accepted, reason)
				},
				OnUnexpectedErr: func(_ string, err error) {
					log.Printf("[%s] session error: %v", connID, err)
				},
			},
		})

		mu.Lock()
		srvs = append(srvs, srv)
		mu.Unlock()

		// Reap the endpoint when the peer closes (the session reader exits).
		go func(s *server.Server, c net.Conn) {
			t := time.NewTicker(200 * time.Millisecond)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					if alive, _ := s.Session().ReadStatus(); !alive {
						log.Printf("connection %s closed by peer", c.RemoteAddr())
						s.Close()
						_ = c.Close()
						mu.Lock()
						for i, x := range srvs {
							if x == s {
								srvs = append(srvs[:i], srvs[i+1:]...)
								break
							}
						}
						mu.Unlock()
						return
					}
				}
			}
		}(srv, conn)
	}
}
