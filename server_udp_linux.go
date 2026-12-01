//go:build linux

/*
File:    server_udp_linux.go
Version: 1.7.0
Last Updated: 30-Nov-2026 12:33 CET
Description:
  Linux-only SO_REUSEPORT UDP listener pool.

Changes:
  1.7.0 - [OPTIMIZE/DEDUP] Replaced manual shutdown-watcher goroutine with
          shared `closeOnShutdown` (`server_init.go` 1.34.0).
  1.6.0 - [SECURITY/FIX] Wrapped each SO_REUSEPORT UDP worker in `superviseListener`
          and tied socket closure to `shutdownCh`.
  1.5.0 - [SECURITY/FIX] Type-agnostic peer IP extraction via `remoteIPFromAddr`.
  1.4.0 - [LOGGING] Bound port multiplexing logs to `logSystem`.
  1.3.0 - [PERF/SECURITY] Scaled `SO_RCVBUF` / `SO_SNDBUF` by `memory_limit_mb`.
*/

package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"syscall"

	"github.com/miekg/dns"
	"golang.org/x/sys/unix"
)

func startUDPServers(addrs []string, workers int) {
	if len(addrs) == 0 {
		return
	}
	if workers <= 0 {
		workers = 10
	}
	for _, addr := range addrs {
		addr := addr
		for i := 0; i < workers; i++ {
			workerID := i
			go superviseListener(fmt.Sprintf("UDP-worker-%d", workerID), addr, func(attempt int) error {
				err := runReusePortWorker(addr, workers)
				if err != nil && attempt == 0 {
					log.Fatalf("[FATAL] UDP SO_REUSEPORT worker %d on %s: %v", workerID, addr, err)
				}
				return err
			})
		}
		if logSystem {
			log.Printf("[LISTEN] UDP on %s (%d SO_REUSEPORT workers)", addr, workers)
		}
	}
}

func runReusePortWorker(addr string, workers int) error {
	conn, err := newReusePortConn(addr, workers)
	if err != nil {
		return err
	}
	srv := &dns.Server{
		PacketConn: conn,
		Net:        "udp",
		Handler:    dns.HandlerFunc(handleUDPDirect),
	}
	defer closeOnShutdown(func() { _ = srv.Shutdown() })()
	return srv.ActivateAndServe()
}

func handleUDPDirect(w dns.ResponseWriter, r *dns.Msg) {
	ProcessDNS(w, r, remoteIPFromAddr(w.RemoteAddr()), "UDP", "", "")
}

func newReusePortConn(addr string, workers int) (net.PacketConn, error) {
	lc := net.ListenConfig{
		Control: func(_, _ string, c syscall.RawConn) error {
			var setSockOptErr error
			err := c.Control(func(fd uintptr) {
				if err := unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
					setSockOptErr = err
					return
				}
				if err := unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEPORT, 1); err != nil {
					setSockOptErr = err
					return
				}

				totalBudget := 8 * 1024 * 1024
				switch {
				case cfg.Server.MemoryLimitMB > 0 && cfg.Server.MemoryLimitMB < 128:
					totalBudget = 1024 * 1024
				case cfg.Server.MemoryLimitMB >= 128 && cfg.Server.MemoryLimitMB < 512:
					totalBudget = 2 * 1024 * 1024
				case cfg.Server.MemoryLimitMB >= 512 && cfg.Server.MemoryLimitMB < 1024:
					totalBudget = 4 * 1024 * 1024
				}

				bufferSize := max(totalBudget/max(workers, 1), 64*1024)
				_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF, bufferSize)
				_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF, bufferSize)
			})
			if err != nil {
				return err
			}
			return setSockOptErr
		},
	}
	return lc.ListenPacket(context.Background(), "udp", addr)
}
