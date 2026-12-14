package poller

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

// maxSSHBannerLine bounds a single line read while waiting for the SSH
// identification string. RFC 4253 limits identification strings to 255 bytes;
// 4 KiB leaves room for pre-banner text while preventing unbounded reads.
const maxSSHBannerLine = 4096

// ProbeSSH checks if an SSH server is actively running on targetAddr (host:port).
// It connects via TCP, exchanges protocol banners (RFC 4253 Section 4.2),
// and verifies that the server responds with a valid "SSH-..." identification string.
func ProbeSSH(ctx context.Context, targetAddr string, timeout time.Duration) (rawResult, error) {
	start := time.Now()

	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", targetAddr)
	if err != nil {
		return rawResult{Latency: time.Since(start)}, fmt.Errorf("ssh tcp connect failed to %s: %w", targetAddr, err)
	}
	defer conn.Close()

	deadline := time.Now().Add(timeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	_ = conn.SetDeadline(deadline)

	// Send client identification banner (RFC 4253 Section 4.2)
	clientBanner := "SSH-2.0-Jerry-Health-Monitor_1.0\r\n"
	if _, err := conn.Write([]byte(clientBanner)); err != nil {
		return rawResult{Latency: time.Since(start)}, fmt.Errorf("writing client banner to %s: %w", targetAddr, err)
	}

	// Read the server identification string. RFC 4253 permits the server to
	// send other lines before the "SSH-" banner, so skip anything else. ReadSlice
	// caps each line so a misbehaving peer cannot make us allocate without bound.
	reader := bufio.NewReaderSize(conn, maxSSHBannerLine)
	var serverBanner string
	for {
		lineBytes, err := reader.ReadSlice('\n')
		if err == bufio.ErrBufferFull {
			return rawResult{Latency: time.Since(start)}, fmt.Errorf("ssh banner line from %s exceeds %d bytes", targetAddr, maxSSHBannerLine)
		}
		if err != nil {
			return rawResult{Latency: time.Since(start)}, fmt.Errorf("reading ssh banner from %s: %w", targetAddr, err)
		}
		line := strings.TrimRight(string(lineBytes), "\r\n")
		if strings.HasPrefix(line, "SSH-") {
			serverBanner = line
			break
		}
	}

	if serverBanner == "" {
		return rawResult{Latency: time.Since(start)}, fmt.Errorf("missing ssh banner from %s", targetAddr)
	}

	return rawResult{
		StatusCode: 200,
		Latency:    time.Since(start),
	}, nil
}

// ParseSSHTarget extracts host and port from an SSH target address or URL.
// Defaults to port 22 if none is specified.
func ParseSSHTarget(raw string) (host string, port int, err error) {
	clean := strings.TrimSpace(raw)
	lower := strings.ToLower(clean)
	if strings.HasPrefix(lower, "ssh://") {
		clean = clean[len("ssh://"):]
	} else if strings.HasPrefix(lower, "ssh:") {
		clean = clean[len("ssh:"):]
	}

	if idx := strings.Index(clean, "?"); idx != -1 {
		clean = clean[:idx]
	}
	// Drop optional userinfo (ssh://user@host) and URL paths before splitting.
	if idx := strings.LastIndex(clean, "@"); idx != -1 {
		clean = clean[idx+1:]
	}
	if idx := strings.Index(clean, "/"); idx != -1 {
		clean = clean[:idx]
	}

	if clean == "" {
		return "", 0, fmt.Errorf("empty ssh target %q", raw)
	}

	h, pStr, splitErr := net.SplitHostPort(clean)
	if splitErr != nil {
		// No port supplied: accept a bare hostname or bracketed IPv6 literal.
		if strings.Contains(clean, ":") && !strings.HasPrefix(clean, "[") {
			return "", 0, fmt.Errorf("invalid ssh target %q: %w", raw, splitErr)
		}
		return strings.Trim(clean, "[]"), 22, nil
	}

	if h == "" {
		return "", 0, fmt.Errorf("empty host in ssh target %q", raw)
	}

	p, convErr := strconv.Atoi(pStr)
	if convErr != nil {
		return "", 0, fmt.Errorf("invalid port in ssh target %q: %w", raw, convErr)
	}
	if p <= 0 || p > 65535 {
		return "", 0, fmt.Errorf("invalid port %d in ssh target %q", p, raw)
	}

	return h, p, nil
}

// IsSSHURL checks whether targetURL specifies an SSH endpoint.
func IsSSHURL(rawURL string) bool {
	u := strings.ToLower(strings.TrimSpace(rawURL))
	return strings.HasPrefix(u, "ssh://") || strings.HasPrefix(u, "ssh:")
}
