package p2p

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

const testID = "0123456789abcdef0123456789abcdef"

func must[T any](t *testing.T, v T, err error) T {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func testCert(t *testing.T) tls.Certificate {
	t.Helper()
	cert, err := newCertificate()
	return must(t, cert, err)
}

func encode(t *testing.T, s signal) []byte {
	t.Helper()
	b, err := json.Marshal(s)
	return must(t, b, err)
}

func TestSenderFirst(t *testing.T) {
	for _, pair := range [][2]string{{"", ""}, {"", "alice"}, {"alice", "Alice"}, {"alice", ""}} {
		cfg := Config{AllowedSender: pair[0]}
		_, err := cfg.Accept(t.Context(), pair[1], []byte(`{"sender":"alice"}`), nil)
		if !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("sender %q / %q: %v", pair[0], pair[1], err)
		}
	}
	for _, url := range []string{"turn:localhost:3478", "turns:localhost:5349", "stuns:localhost:5349", "stun:host:0", "stun:host:99999"} {
		if a, err := (Config{STUN: url}).newAgent(); err == nil {
			a.Close()
			t.Fatalf("allowed %s", url)
		}
	}
}

func TestOffer(t *testing.T) {
	var cfg Config
	der := testCert(t).Certificate[0]
	s := signal{Type: offerType, Version: 1, ID: testID, Ufrag: "abcd", Pwd: strings.Repeat("p", 24),
		Candidates: []string{"1 1 udp 2122260223 192.0.2.4 4567 typ host"}, Cert: base64.StdEncoding.EncodeToString(der)}
	data := encode(t, s)
	padded := append(data, bytes.Repeat([]byte(" "), MaxSignalSize-len(data))...)
	if _, _, _, err := cfg.parseOffer(padded); err != nil {
		t.Fatal(err)
	}
	reject := func(b []byte) {
		t.Helper()
		if _, _, _, err := cfg.parseOffer(b); err == nil {
			t.Error("accepted invalid offer")
		}
	}
	reject(append(padded, ' '))
	reject(append(data, []byte(`{}`)...))
	for _, field := range []string{`"version":1,`, `"sender":"alice",`, `"ID":"x",`} {
		reject([]byte("{" + field + string(data[1:])))
	}
	for _, change := range []func(*signal){
		func(v *signal) { v.Type = answerType },
		func(v *signal) { v.Version++ },
		func(v *signal) { v.ID = strings.ToUpper(testID) },
		func(v *signal) { v.ID = testID[1:] },
		func(v *signal) { v.Ufrag = "" },
		func(v *signal) { v.Pwd = "" },
		func(v *signal) { v.Candidates = nil },
		func(v *signal) {
			for len(v.Candidates) < 33 {
				v.Candidates = append(v.Candidates, s.Candidates[0])
			}
		},
		func(v *signal) { v.Cert = "not.DER" },
		func(v *signal) { v.Cert += "\n" },
		func(v *signal) { v.Cert = base64.StdEncoding.EncodeToString(append(der, der...)) },
	} {
		v := s
		change(&v)
		reject(encode(t, v))
	}
}

func TestCandidates(t *testing.T) {
	const host = "42 1 udp 2130706431 192.0.2.1 8888 typ host"
	var cfg Config
	for _, raw := range []string{host, "1 1 udp 99 2001:db8::9 5000 typ host", "2 1 udp 98 203.0.113.2 4000 typ srflx raddr 0.0.0.0 rport 9"} {
		if _, err := cfg.parseCandidate(raw); err != nil {
			t.Errorf("%q: %v", raw, err)
		}
	}
	invalid := []string{"candidate:" + host, "garbage"}
	for _, ip := range []string{"x.local", "localhost", "0.0.0.0", "::", "224.0.0.1", "ff02::1", "fe80::1", "169.254.0.3", "::1", "127.0.0.1", "::ffff:127.0.0.1", "2001:db8::9%eth0"} {
		invalid = append(invalid, strings.Replace(host, "192.0.2.1", ip, 1))
	}
	for _, change := range [][2]string{{" 1 ", " 2 "}, {"udp", "tcp"}, {"udp", "udp4"}, {"host", "relay"}, {"host", "prflx"}, {"8888", "0"}, {"8888", "65536"}} {
		invalid = append(invalid, strings.Replace(host, change[0], change[1], 1))
	}
	for _, raw := range invalid {
		if _, err := cfg.parseCandidate(raw); err == nil {
			t.Errorf("allowed %q", raw)
		}
	}
}

func TestCertificatePin(t *testing.T) {
	server, client := testCert(t), testCert(t)
	leaf, err := x509.ParseCertificate(server.Certificate[0])
	if err != nil || !validLeaf(leaf.Raw) || leaf.VerifyHostname("turntf-p2p.invalid") != nil || !leaf.NotBefore.Before(time.Now().Add(-time.Minute)) {
		t.Fatalf("invalid server certificate: %v", err)
	}
	peer, err := x509.ParseCertificate(client.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	cfg := serverTLS(server, peer.Raw)
	if cfg.ClientAuth != tls.RequireAnyClientCert || !cfg.SessionTicketsDisabled || cfg.MinVersion != tls.VersionTLS13 {
		t.Fatal("unexpected client authentication policy")
	}
	for _, chain := range [][]*x509.Certificate{nil, {leaf}, {peer, leaf}, {peer}} {
		err := cfg.VerifyConnection(tls.ConnectionState{PeerCertificates: chain})
		if (err == nil) != (len(chain) == 1 && chain[0] == peer) {
			t.Errorf("unexpected pin result for chain of length %d: %v", len(chain), err)
		}
	}
}

func TestAcceptTimeout(t *testing.T) {
	cfg := Config{AllowedSender: "peer", AllowLoopback: true, HandshakeTimeout: 300 * time.Millisecond}
	s := signal{Type: offerType, Version: 1, ID: testID, Ufrag: "abcd", Pwd: strings.Repeat("p", 24),
		Candidates: []string{"1 1 udp 99 127.0.0.1 9 typ host"}, Cert: base64.StdEncoding.EncodeToString(testCert(t).Certificate[0])}
	called := false
	_, err := cfg.Accept(t.Context(), "peer", encode(t, s), func(context.Context, []byte) error {
		called = true
		return nil
	})
	if !called || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("called=%v, err=%v", called, err)
	}
}
