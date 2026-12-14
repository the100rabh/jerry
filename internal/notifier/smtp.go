package notifier

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/smtp"
	"strings"
	"time"
)

// SMTP TLS modes.
const (
	SMTPTLSStartTLS = "starttls"
	SMTPTLSImplicit = "implicit"
	SMTPTLSNone     = "none"
)

// EmailSender allows injecting custom SMTP dispatch logic (e.g. for testing).
type EmailSender func(ctx context.Context, addr string, auth smtp.Auth, from string, to []string, msg []byte) error

// SMTPNotifier sends health alert emails over SMTP.
type SMTPNotifier struct {
	name       string
	host       string
	port       int
	username   string
	password   string
	from       string
	to         []string
	tlsMode    string
	sendMailFn EmailSender
}

// NewSMTPNotifier creates a new SMTPNotifier. The default TLS mode is
// STARTTLS; call SetTLSMode to select implicit TLS or explicitly disable TLS.
func NewSMTPNotifier(name, host string, port int, username, password, from string, to []string) *SMTPNotifier {
	if port <= 0 {
		port = 587
	}
	notifier := &SMTPNotifier{
		name:     name,
		host:     host,
		port:     port,
		username: username,
		password: password,
		from:     from,
		to:       to,
		tlsMode:  SMTPTLSStartTLS,
	}
	notifier.sendMailFn = func(ctx context.Context, addr string, auth smtp.Auth, from string, to []string, msg []byte) error {
		return sendMailWithTLSMode(ctx, addr, auth, from, to, msg, notifier.tlsMode)
	}
	return notifier
}

// Name returns the channel name.
func (s *SMTPNotifier) Name() string {
	return s.name
}

// SetTLSMode configures the SMTP transport security mode. Supported values are
// "starttls" (default), "implicit" (SMTPS, usually port 465), and "none".
func (s *SMTPNotifier) SetTLSMode(mode string) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode == "" {
		mode = SMTPTLSStartTLS
	}
	s.tlsMode = mode
}

// SetSendMailFunc overrides the underlying send function (for tests).
func (s *SMTPNotifier) SetSendMailFunc(fn EmailSender) {
	s.sendMailFn = fn
}

// Send formats and transmits an alert email.
func (s *SMTPNotifier) Send(ctx context.Context, alert Alert) error {
	addr := fmt.Sprintf("%s:%d", s.host, s.port)

	subject := sanitizeHeaderValue(fmt.Sprintf("[ALERT] %s is %s", alert.EndpointName, alert.Status))
	body := fmt.Sprintf(
		"Jerry Health Monitor Alert\n"+
			"==========================\n\n"+
			"Target:     %s\n"+
			"URL:        %s\n"+
			"Status:     %s\n"+
			"HTTP Code:  %d\n"+
			"Latency:    %s\n"+
			"Timestamp:  %s\n\n"+
			"Error:\n%s\n",
		alert.EndpointName,
		alert.URL,
		alert.Status,
		alert.StatusCode,
		alert.Latency.Round(time.Millisecond).String(),
		alert.Timestamp.Format(time.RFC1123),
		alert.Error,
	)

	headers := make(map[string]string)
	headers["From"] = sanitizeHeaderValue(s.from)
	headers["To"] = sanitizeHeaderValue(strings.Join(s.to, ", "))
	headers["Subject"] = subject
	headers["MIME-Version"] = "1.0"
	headers["Content-Type"] = "text/plain; charset=UTF-8"
	headers["Date"] = time.Now().Format(time.RFC1123Z)

	var message strings.Builder
	for k, v := range headers {
		message.WriteString(fmt.Sprintf("%s: %s\r\n", k, v))
	}
	message.WriteString("\r\n")
	message.WriteString(body)

	var auth smtp.Auth
	if s.username != "" {
		auth = smtp.PlainAuth("", s.username, s.password, s.host)
	}

	if err := s.sendMailFn(ctx, addr, auth, s.from, s.to, []byte(message.String())); err != nil {
		return fmt.Errorf("sending email via %s: %w", addr, err)
	}
	return nil
}

// sanitizeHeaderValue strips CR/LF so alert text cannot inject SMTP headers.
func sanitizeHeaderValue(value string) string {
	replacer := strings.NewReplacer("\r", " ", "\n", " ")
	return replacer.Replace(value)
}

// sendMailWithTLSMode connects and transmits the email using the requested
// transport security mode. Certificate verification is always enabled.

func sendMailWithTLSMode(ctx context.Context, addr string, auth smtp.Auth, from string, to []string, msg []byte, mode string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid smtp address %q: %w", addr, err)
	}

	tlsConfig := &tls.Config{
		ServerName: host,
		MinVersion: tls.VersionTLS12,
	}

	dialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("connecting to smtp server: %w", err)
	}
	defer conn.Close()

	// Bound every SMTP read/write and make context cancellation interrupt
	// blocking network I/O.
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	}
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
	})
	defer stopCancel()

	switch mode {
	case SMTPTLSImplicit:
		tlsConn := tls.Client(conn, tlsConfig)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			return fmt.Errorf("implicit tls handshake failed: %w", err)
		}
		conn = tlsConn
	case SMTPTLSStartTLS:
	case SMTPTLSNone:
	default:
		return fmt.Errorf("unsupported smtp tls_mode %q", mode)
	}

	client, err := smtp.NewClient(conn, host)
	if err != nil {
		return fmt.Errorf("creating smtp client: %w", err)
	}
	defer client.Close()

	if mode == SMTPTLSStartTLS {
		if ok, _ := client.Extension("STARTTLS"); !ok {
			return fmt.Errorf("smtp server %s does not support STARTTLS; refusing plaintext delivery", host)
		}
		if err := client.StartTLS(tlsConfig); err != nil {
			return fmt.Errorf("starttls negotiation failed: %w", err)
		}
	}

	if auth != nil {
		if ok, _ := client.Extension("AUTH"); !ok {
			return fmt.Errorf("smtp server %s does not support AUTH", host)
		}
		if err := client.Auth(auth); err != nil {
			return fmt.Errorf("smtp auth failed: %w", err)
		}
	}

	if err := client.Mail(sanitizeHeaderValue(from)); err != nil {
		return fmt.Errorf("mail from failed: %w", err)
	}

	for _, recipient := range to {
		if err := client.Rcpt(sanitizeHeaderValue(recipient)); err != nil {
			return fmt.Errorf("rcpt to %q failed: %w", recipient, err)
		}
	}

	w, err := client.Data()
	if err != nil {
		return fmt.Errorf("data command failed: %w", err)
	}

	if _, err := w.Write(msg); err != nil {
		return fmt.Errorf("writing email body: %w", err)
	}

	if err := w.Close(); err != nil {
		return fmt.Errorf("closing email data stream: %w", err)
	}

	// Send a polite QUIT only after the message was accepted. Error paths use
	// the deferred Close so an unresponsive server cannot stall shutdown.
	if err := client.Quit(); err != nil {
		return fmt.Errorf("closing smtp session: %w", err)
	}

	return nil
}
