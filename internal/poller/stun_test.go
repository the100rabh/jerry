package poller

import (
	"context"
	"encoding/binary"
	"net"
	"testing"
	"time"
)

func TestSTUNPacketBuildingAndValidation(t *testing.T) {
	pkt, txID, err := BuildSTUNBindingRequest()
	if err != nil {
		t.Fatalf("BuildSTUNBindingRequest failed: %v", err)
	}

	// 20-byte header + 8-byte FINGERPRINT = 28 bytes
	if len(pkt) != 28 {
		t.Fatalf("expected 28-byte packet, got %d", len(pkt))
	}

	msgType := binary.BigEndian.Uint16(pkt[0:2])
	if msgType != StunBindingRequest {
		t.Errorf("expected msgType 0x%04X, got 0x%04X", StunBindingRequest, msgType)
	}

	attrLen := binary.BigEndian.Uint16(pkt[2:4])
	if attrLen != 8 {
		t.Errorf("expected attrLen 8, got %d", attrLen)
	}

	cookie := binary.BigEndian.Uint32(pkt[4:8])
	if cookie != StunMagicCookie {
		t.Errorf("expected cookie 0x%08X, got 0x%08X", StunMagicCookie, cookie)
	}

	// Create valid mock success response
	resp := make([]byte, 20)
	binary.BigEndian.PutUint16(resp[0:2], StunBindingSuccessResponse)
	binary.BigEndian.PutUint16(resp[2:4], 0)
	binary.BigEndian.PutUint32(resp[4:8], StunMagicCookie)
	copy(resp[8:20], txID)

	validatedType, _, err := ValidateSTUNResponse(resp, txID)
	if err != nil {
		t.Fatalf("ValidateSTUNResponse failed on valid response: %v", err)
	}
	if validatedType != StunBindingSuccessResponse {
		t.Errorf("expected validatedType 0x%04X, got 0x%04X", StunBindingSuccessResponse, validatedType)
	}

	// Test RFC 4571 framed response (2-byte length prefix)
	framedResp := make([]byte, 22)
	binary.BigEndian.PutUint16(framedResp[0:2], 20)
	copy(framedResp[2:], resp)
	validatedType, _, err = ValidateSTUNResponse(framedResp, txID)
	if err != nil {
		t.Fatalf("ValidateSTUNResponse failed on RFC 4571 framed response: %v", err)
	}
	if validatedType != StunBindingSuccessResponse {
		t.Errorf("expected validatedType 0x%04X, got 0x%04X", StunBindingSuccessResponse, validatedType)
	}

	// Test invalid magic cookie
	invalidCookieResp := make([]byte, 20)
	copy(invalidCookieResp, resp)
	binary.BigEndian.PutUint32(invalidCookieResp[4:8], 0x12345678)
	if _, _, err := ValidateSTUNResponse(invalidCookieResp, txID); err == nil {
		t.Errorf("expected error for invalid cookie, got nil")
	}

	// Test mismatched transaction ID
	mismatchedTxResp := make([]byte, 20)
	copy(mismatchedTxResp, resp)
	mismatchedTxResp[8] ^= 0xFF
	if _, _, err := ValidateSTUNResponse(mismatchedTxResp, txID); err == nil {
		t.Errorf("expected error for mismatched txID, got nil")
	}

	// Test response too short
	if _, _, err := ValidateSTUNResponse(resp[:10], txID); err == nil {
		t.Errorf("expected error for truncated response, got nil")
	}
}

func TestProbeCoturnUDPSuccess(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on udp: %v", err)
	}
	defer pc.Close()

	// Mock UDP STUN Responder
	go func() {
		buf := make([]byte, 512)
		for {
			n, addr, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if n >= 20 {
				resp := make([]byte, 32)
				binary.BigEndian.PutUint16(resp[0:2], StunBindingSuccessResponse)
				binary.BigEndian.PutUint16(resp[2:4], 12) // 12-byte attribute
				binary.BigEndian.PutUint32(resp[4:8], StunMagicCookie)
				copy(resp[8:20], buf[8:20]) // Copy transaction ID

				// XOR-MAPPED-ADDRESS attribute (0x0020, len 8)
				binary.BigEndian.PutUint16(resp[20:22], StunAttrXORMappedAddress)
				binary.BigEndian.PutUint16(resp[22:24], 8)
				resp[24] = 0x00 // reserved
				resp[25] = 0x01 // IPv4
				binary.BigEndian.PutUint16(resp[26:28], 12345^0x2112)
				resp[28] = 127 ^ 0x21
				resp[29] = 0 ^ 0x12
				resp[30] = 0 ^ 0xa4
				resp[31] = 1 ^ 0x42

				_, _ = pc.WriteTo(resp, addr)
			}
		}
	}()

	ctx := context.Background()
	res, err := ProbeCoturn(ctx, pc.LocalAddr().String(), "udp", 2*time.Second)
	if err != nil {
		t.Fatalf("ProbeCoturn UDP failed: %v", err)
	}

	if res.StatusCode != 200 {
		t.Errorf("expected status code 200, got %d", res.StatusCode)
	}
	if res.Latency <= 0 {
		t.Errorf("expected positive latency, got %v", res.Latency)
	}
}

func TestProbeCoturnTCPSuccess(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on tcp: %v", err)
	}
	defer listener.Close()

	// Mock TCP STUN Responder with RFC 4571 framing
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 512)
				n, err := c.Read(buf)
				if err != nil || n < 22 {
					return
				}
				// Skip 2-byte RFC 4571 length prefix from client
				stunReq := buf[2:n]
				txID := stunReq[8:20]

				// Reply with RFC 4571 framed response (2 bytes length + 20 bytes STUN)
				resp := make([]byte, 22)
				binary.BigEndian.PutUint16(resp[0:2], 20)
				binary.BigEndian.PutUint16(resp[2:4], StunBindingSuccessResponse)
				binary.BigEndian.PutUint16(resp[4:6], 0)
				binary.BigEndian.PutUint32(resp[6:10], StunMagicCookie)
				copy(resp[10:22], txID)

				_, _ = c.Write(resp)
			}(conn)
		}
	}()

	ctx := context.Background()
	res, err := ProbeCoturn(ctx, listener.Addr().String(), "tcp", 2*time.Second)
	if err != nil {
		t.Fatalf("ProbeCoturn TCP failed: %v", err)
	}

	if res.StatusCode != 200 {
		t.Errorf("expected status code 200, got %d", res.StatusCode)
	}
}

func TestProbeCoturnFailureWhenServerDown(t *testing.T) {
	ctx := context.Background()
	// Connect to non-listening TCP port
	_, err := ProbeCoturn(ctx, "127.0.0.1:59998", "tcp", 500*time.Millisecond)
	if err == nil {
		t.Errorf("expected error when probing non-existent TCP port, got nil")
	}
}

func TestCheckWithRetryCoturnSTUNURL(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on udp: %v", err)
	}
	defer pc.Close()

	go func() {
		buf := make([]byte, 512)
		for {
			n, addr, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if n >= 20 {
				resp := make([]byte, 20)
				binary.BigEndian.PutUint16(resp[0:2], StunBindingSuccessResponse)
				binary.BigEndian.PutUint16(resp[2:4], 0)
				binary.BigEndian.PutUint32(resp[4:8], StunMagicCookie)
				copy(resp[8:20], buf[8:20])
				_, _ = pc.WriteTo(resp, addr)
			}
		}
	}()

	targetURL := "stun://" + pc.LocalAddr().String() + "?transport=udp"
	ctx := context.Background()
	result := CheckWithRetry(ctx, "MockCoturn", targetURL, 2*time.Second, 200, 1, 10*time.Millisecond)

	if !result.IsHealthy {
		t.Fatalf("expected healthy coturn check, got error: %v", result.Error)
	}
	if result.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", result.StatusCode)
	}
}
