//go:build !linux

/*
File:    server_udp_stub.go
Version: 1.6.0
Last Updated: 30-Nov-2026 12:33 CET

Description:
  Non-Linux fallback UDP listener pool using a shared channel.

Changes:
  1.6.0 - [OPTIMIZE/DEDUP] Replaced manual shutdown-watcher goroutine with
          shared `closeOnShutdown` (`server_init.go` 1.34.0).
  1.5.0 - [FIX] Incremented `thr.droppedQueries` when `udpQueue` is full.
  1.4.0 - [SECURITY/FIX] Wrapped non-Linux UDP listeners in `superviseListener`
          and tied server teardown to `shutdownCh`.
  1.3.0 - [SECURITY/FIX] Switched peer address extraction to `remoteIPFromAddr`.
  1.2.0 - [LOGGING] Attached binding events to `logSystem`.
*/

package main

import (
	"fmt"
	"log"

	"github.com/miekg/dns"
)

type udpJob struct {
	w dns.ResponseWriter
	r *dns.Msg
}

var udpQueue chan udpJob

func startUDPServers(addrs []string, workers int) {
	if len(addrs) == 0 {
		return
	}
	if workers <= 0 {
		workers = 10
	}

	udpQueue = make(chan udpJob, workers*10)
	for i := 0; i < workers; i++ {
		go func() {
			for {
				select {
				case job, ok := <-udpQueue:
					if !ok {
						return
					}
					ProcessDNS(job.w, job.r, remoteIPFromAddr(job.w.RemoteAddr()), "UDP", "", "")
				case <-shutdownCh:
					return
				}
			}
		}()
	}

	if logSystem {
		log.Printf("[LISTEN] UDP Worker Pool: %d goroutines (channel-based, non-Linux)", workers)
	}

	for _, addr := range addrs {
		addr := addr
		go superviseListener("UDP", addr, func(attempt int) error {
			server := &dns.Server{Addr: addr, Net: "udp", Handler: dns.HandlerFunc(handleUDP)}
			if logSystem {
				log.Printf("[LISTEN] UDP on %s", addr)
			}
			defer closeOnShutdown(func() { _ = server.Shutdown() })()

			if err := server.ListenAndServe(); err != nil {
				if attempt == 0 {
					log.Fatalf("[FATAL] UDP failed on %s: %v", addr, err)
				}
				return fmt.Errorf("rebind: %w", err)
			}
			return nil
		})
	}
}

func handleUDP(w dns.ResponseWriter, r *dns.Msg) {
	select {
	case udpQueue <- udpJob{w: w, r: r}:
	case <-shutdownCh:
	default:
		thr.droppedQueries.Add(1)
	}
}
