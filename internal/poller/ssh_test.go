package poller

import (
	"bufio"
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

func TestProbeSSHHealthy(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start listener: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		// Consume the client identification banner before replying.
		br := bufio.NewReader(conn)
		_, _ = br.ReadString('\n')
		_, _ = conn.Write([]byte("SSH-2.0-OpenSSH_9.6\r\n"))
	}()

	res, err := ProbeSSH(context.Background(), ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("expected healthy SSH probe, got error: %v", err)
	}
	if res.StatusCode != 200 {
		t.Errorf("expected synthetic status 200, got %d", res.StatusCode)
	}
	if res.Latency <= 0 {
		t.Errorf("expected positive latency, got %v", res.Latency)
	}
}

func TestProbeSSHSkipsPreBannerLines(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start listener: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		br := bufio.NewReader(conn)
		_, _ = br.ReadString('\n')
		_, _ = conn.Write([]byte("Welcome to the server\r\nSSH-2.0-custom\r\n"))
	}()

	res, err := ProbeSSH(context.Background(), ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("expected pre-banner lines to be skipped, got error: %v", err)
	}
	if res.StatusCode != 200 {
		t.Errorf("expected synthetic status 200, got %d", res.StatusCode)
	}
}

func TestProbeSSHRejectsNonSSHService(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start listener: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		br := bufio.NewReader(conn)
		_, _ = br.ReadString('\n')
		_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nServer: nginx\r\n\r\n"))
	}()

	res, err := ProbeSSH(context.Background(), ln.Addr().String(), 2*time.Second)
	if err == nil {
		t.Fatalf("expected non-SSH service to be rejected, got status %d", res.StatusCode)
	}
	if res.StatusCode != 0 {
		t.Errorf("expected zero status code on failure, got %d", res.StatusCode)
	}
}

func TestProbeSSHTimesOutWithoutBanner(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start listener: %v", err)
	}
	defer ln.Close()

	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		<-release
	}()

	start := time.Now()
	_, err = ProbeSSH(context.Background(), ln.Addr().String(), 250*time.Millisecond)
	elapsed := time.Since(start)

	close(release)
	<-done

	if err == nil {
		t.Fatal("expected timeout error when no banner is sent")
	}
	if elapsed > 2*time.Second {
		t.Errorf("probe took too long to time out: %v", elapsed)
	}
}

func TestProbeSSHRejectsOversizedBannerLine(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start listener: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		br := bufio.NewReader(conn)
		_, _ = br.ReadString('\n')
		_, _ = conn.Write([]byte(strings.Repeat("A", maxSSHBannerLine+1)))
	}()

	_, err = ProbeSSH(context.Background(), ln.Addr().String(), 2*time.Second)
	if err == nil {
		t.Fatal("expected oversized banner line to be rejected")
	}
	if !strings.Contains(err.Error(), "exceeds") {
		t.Errorf("expected line-length error, got %q", err.Error())
	}
}

func TestProbeSSHClosedPort(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start listener: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("failed to close listener: %v", err)
	}

	start := time.Now()
	_, err = ProbeSSH(context.Background(), addr, time.Second)
	if err == nil {
		t.Fatal("expected closed port probe to fail")
	}
	if time.Since(start) > time.Second {
		t.Errorf("closed port probe took too long: %v", time.Since(start))
	}
}

func TestParseSSHTarget(t *testing.T) {
	tests := []struct {
		name     string
		raw      string
		wantHost string
		wantPort int
		wantErr  bool
	}{
		{name: "scheme with port", raw: "ssh://example.com:2222", wantHost: "example.com", wantPort: 2222},
		{name: "uppercase scheme with port", raw: "SSH://example.com:2222", wantHost: "example.com", wantPort: 2222},
		{name: "scheme without port", raw: "ssh://example.com", wantHost: "example.com", wantPort: 22},
		{name: "bare host and port", raw: "example.com:2200", wantHost: "example.com", wantPort: 2200},
		{name: "bare host", raw: "example.com", wantHost: "example.com", wantPort: 22},
		{name: "ssh prefix", raw: "ssh:example.com", wantHost: "example.com", wantPort: 22},
		{name: "userinfo", raw: "ssh://deploy@example.com:2222", wantHost: "example.com", wantPort: 2222},
		{name: "userinfo without port", raw: "ssh://deploy@example.com", wantHost: "example.com", wantPort: 22},
		{name: "url path", raw: "ssh://example.com/path", wantHost: "example.com", wantPort: 22},
		{name: "ipv6 with port", raw: "ssh://[::1]:2222", wantHost: "::1", wantPort: 2222},
		{name: "ipv6 without port", raw: "ssh://[::1]", wantHost: "::1", wantPort: 22},
		{name: "query string", raw: "ssh://example.com:2222?timeout=5s", wantHost: "example.com", wantPort: 2222},
		{name: "port zero", raw: "ssh://example.com:0", wantErr: true},
		{name: "port too large", raw: "ssh://example.com:70000", wantErr: true},
		{name: "non numeric port", raw: "ssh://example.com:ssh", wantErr: true},
		{name: "empty host", raw: "ssh://:22", wantErr: true},
		{name: "empty target", raw: "ssh:", wantErr: true},
		{name: "unbracketed ipv6", raw: "ssh://2001:db8::1", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			host, port, err := ParseSSHTarget(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got host=%q port=%d", tc.raw, host, port)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tc.raw, err)
			}
			if host != tc.wantHost || port != tc.wantPort {
				t.Errorf("ParseSSHTarget(%q) = (%q, %d), want (%q, %d)", tc.raw, host, port, tc.wantHost, tc.wantPort)
			}
		})
	}
}

func TestIsSSHURL(t *testing.T) {
	if !IsSSHURL("ssh://example.com:22") {
		t.Error("expected ssh:// URL to be recognized")
	}
	if !IsSSHURL("  SSH:example.com  ") {
		t.Error("expected ssh: URL to be recognized case-insensitively")
	}
	if IsSSHURL("https://example.com") {
		t.Error("expected https URL not to be recognized as SSH")
	}
}

func TestCheckWithRetrySSHURL(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start listener: %v", err)
	}
	defer ln.Close()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				_, _ = br.ReadString('\n')
				_, _ = c.Write([]byte("SSH-2.0-OpenSSH_9.6\r\n"))
			}(conn)
		}
	}()

	targetURL := "ssh://" + ln.Addr().String()
	result := CheckWithRetry(context.Background(), "MockSSH", targetURL, 2*time.Second, 200, 1, 10*time.Millisecond)
	if !result.IsHealthy {
		t.Fatalf("expected healthy SSH check via CheckWithRetry, got error: %v", result.Error)
	}
	if result.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", result.StatusCode)
	}
}
