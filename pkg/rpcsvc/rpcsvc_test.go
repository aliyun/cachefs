/*
 * Copyright 2025 Alibaba Cloud, Inc. or its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package rpcsvc

import (
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func listenerAddrs(listeners []net.Listener) []string {
	addrs := make([]string, 0, len(listeners))
	for _, ln := range listeners {
		addrs = append(addrs, ln.Addr().String())
	}
	return addrs
}

func loopbackListenerAddrs(svc RpcService) []string {
	rpcSvc, ok := svc.(*rpcService)
	if !ok {
		return nil
	}
	return listenerAddrs(rpcSvc.loopbackListeners)
}

func nonLoopbackIPv4() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, addr := range addrs {
		ipNet, ok := addr.(*net.IPNet)
		if !ok || ipNet.IP.IsLoopback() || ipNet.IP.IsUnspecified() {
			continue
		}
		if ip4 := ipNet.IP.To4(); ip4 != nil {
			return ip4.String()
		}
	}
	return ""
}

// TestNewRpcService verifies service creation with listener and gRPC server
func TestNewRpcService(t *testing.T) {
	cfg := &RpcConfig{Addr: "127.0.0.1:4872"}

	svc, err := NewRpcService(cfg)
	if err != nil {
		t.Errorf("NewRpcService failed: %v", err)
		return
	}
	svc.Serve()
	defer svc.Stop()

	// Sleep for a while to let serve run
	time.Sleep(time.Second)
	rpcSvc, ok := svc.(*rpcService)
	if !ok {
		t.Error("expected *rpcService")
	}
	if rpcSvc.listener == nil {
		t.Error("expected listener to be created")
	}
	if rpcSvc.grpcServer == nil {
		t.Error("expected grpcServer to be created")
	}
	if rpcSvc.config.Addr == "" {
		t.Error("config.Addr should not be empty")
	}
	assert.Equal(t, rpcSvc.grpcServer, svc.GetServer())
	assert.Equal(t, rpcSvc.config.Addr, svc.Addr())
}

// TestStop ensures Stop is safe to call multiple times
func TestStop(t *testing.T) {
	svc, err := NewRpcService(&RpcConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Errorf("NewRpcService failed: %s", err)
		return
	}
	svc.Serve()

	// Sleep for a while to let serve run
	time.Sleep(time.Second)
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			svc.Stop()
		}()
	}
	wg.Wait()

	svc.Stop() // Call again

	rpcSvc, ok := svc.(*rpcService)
	if !ok {
		t.Error("expected *rpcService")
	}
	if rpcSvc.grpcServer != nil {
		t.Error("grpcServer should be nil after Stop")
	}
	if rpcSvc.listener != nil {
		t.Error("listener should be nil after Stop")
	}
}

// TestServeAfterStop verifies Serve() is a no-op when the service is already
// stopped: the snapshotted server and listener are nil, and the old code would
// have spawned a goroutine that dereferences them.
func TestServeAfterStop(t *testing.T) {
	svc, err := NewRpcService(&RpcConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Errorf("NewRpcService failed: %s", err)
		return
	}
	svc.Serve()
	svc.Stop()
	svc.Serve() // must not panic
}

// TestServeConcurrentWithStop verifies Serve() and Stop() racing does not
// crash. Stop() nils grpcServer and listener while Serve()'s goroutine reads
// both; before the fix the goroutine could dereference nil. Run with -race to
// actually catch the data race; the crash itself is a nil deref.
func TestServeConcurrentWithStop(t *testing.T) {
	svc, err := NewRpcService(&RpcConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Errorf("NewRpcService failed: %s", err)
		return
	}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			svc.Serve()
		}()
		go func() {
			defer wg.Done()
			svc.Stop()
		}()
	}
	wg.Wait()
	svc.Stop()
}

// TestGetServerAddrConcurrentWithStop verifies GetServer() and Addr() are
// race-free against Stop(): both snapshot under the lock and return nil/""
// once stopped. Before the fix both read the fields without the lock while
// Stop() nils them. Run with -race to catch the data race.
func TestGetServerAddrConcurrentWithStop(t *testing.T) {
	svc, err := NewRpcService(&RpcConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Errorf("NewRpcService failed: %s", err)
		return
	}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(4)
		go func() {
			defer wg.Done()
			svc.Serve()
		}()
		go func() {
			defer wg.Done()
			svc.GetServer()
		}()
		go func() {
			defer wg.Done()
			svc.Addr()
		}()
		go func() {
			defer wg.Done()
			svc.Stop()
		}()
	}
	wg.Wait()
	svc.Stop()

	if svc.GetServer() != nil {
		t.Error("GetServer should return nil after Stop")
	}
	if svc.Addr() != "" {
		t.Error("Addr should return empty string after Stop")
	}
}

func TestLoopbackPort(t *testing.T) {
	cases := []struct {
		name   string
		addr   net.Addr
		want   int
		wantOK bool
	}{
		{"non-loopback IPv4", &net.TCPAddr{IP: net.ParseIP("10.0.0.1"), Port: 7788}, 7788, true},
		{"non-loopback IPv6", &net.TCPAddr{IP: net.ParseIP("fd00::1"), Port: 7788}, 7788, true},
		{"loopback IPv4", &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 7788}, 0, false},
		{"loopback IPv6", &net.TCPAddr{IP: net.ParseIP("::1"), Port: 7788}, 0, false},
		{"wildcard IPv4", &net.TCPAddr{IP: net.IPv4zero, Port: 7788}, 0, false},
		{"wildcard IPv6", &net.TCPAddr{IP: net.IPv6unspecified, Port: 7788}, 0, false},
		{"non-TCP", &net.UnixAddr{Name: "/tmp/rpc.sock", Net: "unix"}, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			port, ok := loopbackPort(tc.addr)
			if port != tc.want || ok != tc.wantOK {
				t.Errorf("loopbackPort(%v) = (%d, %v), want (%d, %v)", tc.addr, port, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestRpcServiceLoopback(t *testing.T) {
	ip := nonLoopbackIPv4()
	if ip == "" {
		t.Skip("no non-loopback IPv4 interface available")
	}

	t.Run("enabled", func(t *testing.T) {
		svc, err := NewRpcService(&RpcConfig{Addr: net.JoinHostPort(ip, "0"), Loopback: true})
		if err != nil {
			t.Errorf("NewRpcService failed: %v", err)
			return
		}
		svc.Serve()

		_, portStr, err := net.SplitHostPort(svc.Addr())
		if err != nil {
			t.Errorf("SplitHostPort(%q): %v", svc.Addr(), err)
			svc.Stop()
			return
		}
		port, err := strconv.Atoi(portStr)
		if err != nil {
			t.Errorf("invalid port %q: %v", portStr, err)
			svc.Stop()
			return
		}

		rpcSvc, ok := svc.(*rpcService)
		if !ok {
			t.Errorf("expected *rpcService")
			svc.Stop()
			return
		}
		if len(rpcSvc.loopbackListeners) == 0 {
			t.Errorf("expected loopback listeners, got none")
			svc.Stop()
			return
		}
		savedListeners := append([]net.Listener(nil), rpcSvc.loopbackListeners...)
		foundV4 := false
		for _, ln := range savedListeners {
			tcpAddr, ok := ln.Addr().(*net.TCPAddr)
			if !ok {
				t.Errorf("unexpected loopback listener addr type %T", ln.Addr())
				continue
			}
			if tcpAddr.Port != port {
				t.Errorf("loopback port = %d, want %d", tcpAddr.Port, port)
			}
			if tcpAddr.IP.Equal(net.ParseIP("127.0.0.1")) {
				foundV4 = true
			}
		}
		if !foundV4 {
			t.Errorf("expected 127.0.0.1 loopback listener, got %v", loopbackListenerAddrs(svc))
		}

		for _, ln := range savedListeners {
			addr := ln.Addr().String()
			conn, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				t.Errorf("dial %s: %v", addr, err)
				continue
			}
			_ = conn.Close()
		}

		svc.Stop()
		for _, ln := range savedListeners {
			if _, err := ln.Accept(); err == nil {
				t.Errorf("loopback listener %s still accepting after Stop", ln.Addr())
			}
		}
		if rpcSvc.loopbackListeners != nil {
			t.Errorf("loopbackListeners should be nil after Stop")
		}
	})

	t.Run("disabled", func(t *testing.T) {
		svc, err := NewRpcService(&RpcConfig{Addr: net.JoinHostPort(ip, "0")})
		if err != nil {
			t.Errorf("NewRpcService failed: %v", err)
			return
		}
		svc.Serve()
		defer svc.Stop()

		rpcSvc, ok := svc.(*rpcService)
		if !ok {
			t.Errorf("expected *rpcService")
			return
		}
		if len(rpcSvc.loopbackListeners) != 0 {
			t.Errorf("expected no loopback listeners, got %v", rpcSvc.loopbackListeners)
			return
		}
	})

	t.Run("bind conflict", func(t *testing.T) {
		for attempt := 0; attempt < 10; attempt++ {
			blocker, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Errorf("listen blocker: %v", err)
				return
			}
			blockerPort := blocker.Addr().(*net.TCPAddr).Port
			svc, err := NewRpcService(&RpcConfig{
				Addr:     net.JoinHostPort(ip, strconv.Itoa(blockerPort)),
				Loopback: true,
			})
			if err != nil {
				_ = blocker.Close()
				continue
			}
			rpcSvc, ok := svc.(*rpcService)
			if !ok {
				t.Errorf("expected *rpcService")
				svc.Stop()
				_ = blocker.Close()
				return
			}
			for _, ln := range rpcSvc.loopbackListeners {
				tcpAddr, ok := ln.Addr().(*net.TCPAddr)
				if ok && tcpAddr.IP.Equal(net.ParseIP("127.0.0.1")) {
					t.Errorf("127.0.0.1:%d should not be bound while occupied", blockerPort)
				}
			}
			svc.Stop()
			_ = blocker.Close()
			return
		}
		t.Errorf("could not bind primary on %s on a port occupied on 127.0.0.1", ip)
	})
}

func TestListenLoopback(t *testing.T) {
	t.Run("non-loopback primary", func(t *testing.T) {
		ip := nonLoopbackIPv4()
		if ip == "" {
			t.Skip("no non-loopback IPv4 interface available")
		}
		primary, err := net.Listen("tcp", net.JoinHostPort(ip, "0"))
		if err != nil {
			t.Errorf("listen primary: %v", err)
			return
		}
		defer primary.Close()

		listeners := listenLoopback(primary.Addr())
		defer func() {
			for _, ln := range listeners {
				_ = ln.Close()
			}
		}()
		if len(listeners) == 0 {
			t.Errorf("listenLoopback(%v) returned no listeners", primary.Addr())
			return
		}

		port := primary.Addr().(*net.TCPAddr).Port
		foundV4 := false
		for _, ln := range listeners {
			tcpAddr, ok := ln.Addr().(*net.TCPAddr)
			if !ok {
				t.Errorf("unexpected listener addr type %T", ln.Addr())
				continue
			}
			if tcpAddr.Port != port {
				t.Errorf("listener port = %d, want %d", tcpAddr.Port, port)
			}
			if tcpAddr.IP.Equal(net.ParseIP("127.0.0.1")) {
				foundV4 = true
			}
		}
		if !foundV4 {
			t.Errorf("expected 127.0.0.1 listener, got %v", listenerAddrs(listeners))
		}
	})

	t.Run("loopback primary skipped", func(t *testing.T) {
		primary, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Errorf("listen primary: %v", err)
			return
		}
		defer primary.Close()

		listeners := listenLoopback(primary.Addr())
		defer func() {
			for _, ln := range listeners {
				_ = ln.Close()
			}
		}()
		if len(listeners) != 0 {
			t.Errorf("listenLoopback(%v) = %v, want none", primary.Addr(), listenerAddrs(listeners))
		}
	})

	t.Run("127 occupied", func(t *testing.T) {
		ip := nonLoopbackIPv4()
		if ip == "" {
			t.Skip("no non-loopback IPv4 interface available")
		}
		blocker, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Errorf("listen blocker: %v", err)
			return
		}
		defer blocker.Close()
		port := blocker.Addr().(*net.TCPAddr).Port

		listeners := listenLoopback(&net.TCPAddr{IP: net.ParseIP(ip), Port: port})
		defer func() {
			for _, ln := range listeners {
				_ = ln.Close()
			}
		}()
		for _, ln := range listeners {
			tcpAddr, ok := ln.Addr().(*net.TCPAddr)
			if ok && tcpAddr.IP.Equal(net.ParseIP("127.0.0.1")) {
				t.Errorf("127.0.0.1:%d should not be bound while occupied", port)
			}
		}
	})
}
