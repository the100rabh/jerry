package poller

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	// StunMagicCookie is the fixed 32-bit value defined in RFC 5389.
	StunMagicCookie uint32 = 0x2112A442

	// StunBindingRequest is the message type for a STUN Binding Request (RFC 5389).
	StunBindingRequest uint16 = 0x0001

	// StunBindingSuccessResponse is the response type indicating successful STUN binding.
	StunBindingSuccessResponse uint16 = 0x0101

	// StunBindingErrorResponse indicates a STUN binding error response.
	StunBindingErrorResponse uint16 = 0x0111

	// StunAttrXORMappedAddress is the XOR-MAPPED-ADDRESS attribute type (0x0020).
	StunAttrXORMappedAddress uint16 = 0x0020

	// StunAttrMappedAddress is the legacy MAPPED-ADDRESS attribute type (0x0001).
	StunAttrMappedAddress uint16 = 0x0001

	// StunAttrFingerprint is the FINGERPRINT attribute type (0x8028) required by hardened Coturn.
	StunAttrFingerprint uint16 = 0x8028
)

// BuildSTUNBindingRequest constructs an RFC 5389 STUN Binding Request with FINGERPRINT attribute.
// It returns the 28-byte message and the generated 12-byte transaction ID.
func BuildSTUNBindingRequest() ([]byte, []byte, error) {
	// 20 bytes STUN header + 8 bytes FINGERPRINT attribute = 28 bytes
	pkt := make([]byte, 28)

	// Message Type: 0x0001 (Binding Request)
	binary.BigEndian.PutUint16(pkt[0:2], StunBindingRequest)

	// Message Length: 8 bytes (FINGERPRINT attribute)
	binary.BigEndian.PutUint16(pkt[2:4], 8)

	// Magic Cookie: 0x2112A442
	binary.BigEndian.PutUint32(pkt[4:8], StunMagicCookie)

	// Transaction ID: 12 cryptographically random bytes
	txID := make([]byte, 12)
	if _, err := rand.Read(txID); err != nil {
		return nil, nil, fmt.Errorf("generating transaction id: %w", err)
	}
	copy(pkt[8:20], txID)

	// FINGERPRINT attribute header: Type 0x8028, Length 4
	binary.BigEndian.PutUint16(pkt[20:22], StunAttrFingerprint)
	binary.BigEndian.PutUint16(pkt[22:24], 4)

	// FINGERPRINT value: CRC32 of preceding 20 bytes XOR'd with 0x5354554e (RFC 5389 Section 15.5)
	fp := crc32.ChecksumIEEE(pkt[:20]) ^ 0x5354554E
	binary.BigEndian.PutUint32(pkt[24:28], fp)

	return pkt, txID, nil
}

// ValidateSTUNResponse parses and validates a received STUN response against the expected transaction ID.
// It supports both raw STUN and RFC 4571 framed TCP responses.
func ValidateSTUNResponse(resp []byte, expectedTxID []byte) (uint16, string, error) {
	// Detect RFC 4571 framing (2-byte length header preceding STUN message on TCP)
	if len(resp) >= 22 && binary.BigEndian.Uint32(resp[6:10]) == StunMagicCookie {
		resp = resp[2:]
	}

	if len(resp) < 20 {
		return 0, "", fmt.Errorf("response too short: got %d bytes, minimum STUN header is 20 bytes", len(resp))
	}

	msgType := binary.BigEndian.Uint16(resp[0:2])
	attrLen := int(binary.BigEndian.Uint16(resp[2:4]))
	cookie := binary.BigEndian.Uint32(resp[4:8])

	if cookie != StunMagicCookie {
		return 0, "", fmt.Errorf("invalid STUN magic cookie 0x%08X (expected 0x%08X)", cookie, StunMagicCookie)
	}

	if !bytes.Equal(resp[8:20], expectedTxID) {
		return 0, "", fmt.Errorf("STUN transaction ID mismatch")
	}

	// STUN message class check:
	// In RFC 5389 Section 6, bit 8 (0x0100) is set for all responses (0b10 Success or 0b11 Error).
	if (msgType & 0x0100) == 0 {
		return msgType, "", fmt.Errorf("unexpected STUN message type 0x%04X (not a response)", msgType)
	}

	// Try extracting reflected address from attributes if present
	reflectedAddr := extractReflectedAddress(resp[20:], attrLen)

	return msgType, reflectedAddr, nil
}

func extractReflectedAddress(attrs []byte, maxLen int) string {
	if len(attrs) < maxLen {
		maxLen = len(attrs)
	}
	offset := 0
	for offset+4 <= maxLen {
		attrType := binary.BigEndian.Uint16(attrs[offset : offset+2])
		attrLen := int(binary.BigEndian.Uint16(attrs[offset+2 : offset+4]))
		valOffset := offset + 4
		paddedLen := (attrLen + 3) &^ 3 // 4-byte aligned
		offset = valOffset + paddedLen

		if attrType == StunAttrXORMappedAddress && attrLen >= 8 && valOffset+8 <= len(attrs) {
			family := attrs[valOffset+1]
			if family == 0x01 { // IPv4
				rawPort := binary.BigEndian.Uint16(attrs[valOffset+2 : valOffset+4])
				port := rawPort ^ uint16(StunMagicCookie>>16)
				ip := net.IPv4(
					attrs[valOffset+4]^0x21,
					attrs[valOffset+5]^0x12,
					attrs[valOffset+6]^0xa4,
					attrs[valOffset+7]^0x42,
				)
				return net.JoinHostPort(ip.String(), strconv.Itoa(int(port)))
			}
		}
	}
	return ""
}

// ParseSTUNTarget parses targets like "stun://1.2.3.4:3478?transport=udp" or "1.2.3.4:3478"
func ParseSTUNTarget(raw string) (host string, port int, transport string, err error) {
	clean := strings.TrimSpace(raw)
	clean = strings.TrimPrefix(clean, "stun://")
	clean = strings.TrimPrefix(clean, "turn://")
	clean = strings.TrimPrefix(clean, "coturn://")
	clean = strings.TrimPrefix(clean, "stun:")
	clean = strings.TrimPrefix(clean, "turn:")
	clean = strings.TrimPrefix(clean, "coturn:")

	transport = "udp"
	if idx := strings.Index(clean, "?"); idx != -1 {
		query := strings.ToLower(clean[idx+1:])
		clean = clean[:idx]
		if strings.Contains(query, "transport=tcp") {
			transport = "tcp"
		}
	}

	h, pStr, err := net.SplitHostPort(clean)
	if err != nil {
		cleanHost := strings.Trim(clean, "[]")
		return cleanHost, 3478, transport, nil
	}

	p, err := strconv.Atoi(pStr)
	if err != nil || p <= 0 || p > 65535 {
		return "", 0, "", fmt.Errorf("invalid port in %q: %w", raw, err)
	}

	return h, p, transport, nil
}

// IsSTUNURL checks whether a URL or URI string refers to a STUN/TURN target.
func IsSTUNURL(rawURL string) bool {
	u := strings.ToLower(strings.TrimSpace(rawURL))
	return strings.HasPrefix(u, "stun:") ||
		strings.HasPrefix(u, "turn:") ||
		strings.HasPrefix(u, "coturn:") ||
		strings.HasPrefix(u, "stun://") ||
		strings.HasPrefix(u, "turn://") ||
		strings.HasPrefix(u, "coturn://")
}

// ProbeCoturn probes a coturn/STUN server on targetAddr ("ip:port" or "host:port")
// using the specified transport ("udp" or "tcp").
func ProbeCoturn(ctx context.Context, targetAddr, transport string, timeout time.Duration) (rawResult, error) {
	transport = strings.ToLower(strings.TrimSpace(transport))
	if transport == "" {
		transport = "udp"
	}

	pkt, txID, err := BuildSTUNBindingRequest()
	if err != nil {
		return rawResult{}, err
	}

	start := time.Now()

	switch transport {
	case "udp":
		return probeCoturnUDP(ctx, targetAddr, pkt, txID, timeout, start)
	case "tcp":
		return probeCoturnTCP(ctx, targetAddr, pkt, txID, timeout, start)
	default:
		return rawResult{}, fmt.Errorf("unsupported coturn transport %q (must be udp or tcp)", transport)
	}
}

// probeCoturnUDP probes Coturn over UDP with RFC 5389 exponential retransmissions.
func probeCoturnUDP(ctx context.Context, targetAddr string, pkt, txID []byte, timeout time.Duration, start time.Time) (rawResult, error) {
	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "udp", targetAddr)
	if err != nil {
		return rawResult{Latency: time.Since(start)}, fmt.Errorf("udp dial failed to %s: %w", targetAddr, err)
	}
	defer conn.Close()

	overallDeadline := time.Now().Add(timeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(overallDeadline) {
		overallDeadline = ctxDeadline
	}

	// RFC 5389 retransmission loop: start at 500ms RTO to tolerate transient packet loss
	rto := 500 * time.Millisecond
	resp := make([]byte, 1024)

	for {
		if _, err := conn.Write(pkt); err != nil {
			return rawResult{Latency: time.Since(start)}, fmt.Errorf("writing stun request to %s (udp): %w", targetAddr, err)
		}

		attemptDeadline := time.Now().Add(rto)
		if attemptDeadline.After(overallDeadline) {
			attemptDeadline = overallDeadline
		}
		_ = conn.SetDeadline(attemptDeadline)

		n, err := conn.Read(resp)
		if err == nil && n >= 20 {
			// Validate if received packet is a valid STUN response to our probe
			if _, _, valErr := ValidateSTUNResponse(resp[:n], txID); valErr == nil {
				return rawResult{
					StatusCode: 200, // Valid response received -> Coturn is alive!
					Latency:    time.Since(start),
				}, nil
			}
		} else if err != nil && strings.Contains(err.Error(), "connection refused") {
			return rawResult{Latency: time.Since(start)}, fmt.Errorf("udp connection refused / port unreachable on %s: %w", targetAddr, err)
		}

		// Check if probe deadline exceeded
		if time.Now().After(overallDeadline) || (ctx.Err() != nil) {
			if ctx.Err() != nil {
				return rawResult{Latency: time.Since(start)}, ctx.Err()
			}
			return rawResult{Latency: time.Since(start)}, fmt.Errorf("udp stun probe timed out after %v: no response from %s (verify UDP port is open in firewall and coturn is running)", timeout, targetAddr)
		}

		// Double RTO for next attempt (capped at 2s)
		rto *= 2
		if rto > 2*time.Second {
			rto = 2 * time.Second
		}
	}
}

// probeCoturnTCP probes Coturn over TCP supporting both RFC 4571 and raw STUN framing.
func probeCoturnTCP(ctx context.Context, targetAddr string, pkt, txID []byte, timeout time.Duration, start time.Time) (rawResult, error) {
	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", targetAddr)
	if err != nil {
		return rawResult{Latency: time.Since(start)}, fmt.Errorf("tcp connect failed to %s: %w", targetAddr, err)
	}
	defer conn.Close()

	deadline := time.Now().Add(timeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	_ = conn.SetDeadline(deadline)

	// In RFC 4571 / RFC 6544 (TURN/STUN over TCP), messages are prefixed with a 2-byte length
	tcpPkt := make([]byte, 2+len(pkt))
	binary.BigEndian.PutUint16(tcpPkt[0:2], uint16(len(pkt)))
	copy(tcpPkt[2:], pkt)

	if _, err := conn.Write(tcpPkt); err != nil {
		return rawResult{Latency: time.Since(start)}, fmt.Errorf("writing stun request to %s (tcp): %w", targetAddr, err)
	}

	resp := make([]byte, 1024)
	n, err := conn.Read(resp)
	latency := time.Since(start)
	if err != nil {
		return rawResult{Latency: latency}, fmt.Errorf("reading stun response from %s (tcp): %w", targetAddr, err)
	}

	_, _, err = ValidateSTUNResponse(resp[:n], txID)
	if err != nil {
		return rawResult{Latency: latency}, fmt.Errorf("invalid stun response from %s (tcp): %w", targetAddr, err)
	}

	// Valid STUN response received -> Coturn is alive!
	return rawResult{
		StatusCode: 200,
		Latency:    latency,
	}, nil
}
