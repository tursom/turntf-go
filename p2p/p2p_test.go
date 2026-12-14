package p2p

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/pion/ice/v4"
	"github.com/quic-go/quic-go"
)

type testPeer struct {
	agent *ice.Agent
	cert  tls.Certificate
	offer []byte
}

func newPeer(t *testing.T, ctx context.Context) testPeer {
	t.Helper()
	cfg := Config{AllowLoopback: true}
	a, err := cfg.newAgent()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.GracefulClose() })
	cert := testCert(t)
	b, err := cfg.gather(ctx, a, testID, cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	var s signal
	if err := json.Unmarshal(b, &s); err != nil {
		t.Fatal(err)
	}
	s.Type = offerType
	for _, raw := range s.Candidates {
		if strings.Contains(raw, " 127.0.0.1 ") {
			s.Candidates = []string{raw}
			return testPeer{a, cert, encode(t, s)}
		}
	}
	t.Fatal("missing IPv4 loopback candidate")
	return testPeer{}
}

func (p testPeer) dialICE(t *testing.T, ctx context.Context, b []byte) (*quic.Transport, *tls.Config) {
	t.Helper()
	var s signal
	if err := json.Unmarshal(b, &s); err != nil || len(b) > MaxSignalSize || s.ID != testID || s.Version != 1 || s.Type != answerType {
		t.Fatalf("invalid answer: %v", err)
	}
	for _, raw := range s.Candidates {
		c, err := (Config{AllowLoopback: true}).parseCandidate(raw)
		if err != nil {
			t.Fatal(err)
		}
		if c.Address() == "127.0.0.1" {
			if err := p.agent.AddRemoteCandidate(c); err != nil {
				t.Fatal(err)
			}
		}
	}
	path, err := p.agent.Dial(ctx, s.Ufrag, s.Pwd)
	if err != nil {
		t.Fatal(err)
	}
	tr := &quic.Transport{Conn: packetConn{path, path.RemoteAddr()}}
	t.Cleanup(func() { tr.Close() })
	der, err := base64.StdEncoding.Strict().DecodeString(s.Cert)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	roots := x509.NewCertPool()
	roots.AddCert(must(t, leaf, err))
	return tr, &tls.Config{
		RootCAs: roots, ServerName: "turntf-p2p.invalid", NextProtos: []string{"turntf-p2p/1"},
		Certificates: []tls.Certificate{p.cert}, MinVersion: tls.VersionTLS13,
	}
}

func (p testPeer) dial(t *testing.T, ctx context.Context, b []byte) *quic.Conn {
	t.Helper()
	tr, cfg := p.dialICE(t, ctx, b)
	q, err := tr.Dial(ctx, tr.Conn.(packetConn).peer, cfg, quicConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.CloseWithError(0, "") })
	return q
}

func TestDatagrams(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	peer := newPeer(t, ctx)
	cfg := Config{AllowedSender: "test", AllowLoopback: true}
	answer := make(chan []byte, 1)
	result := make(chan error, 1)
	var server *Conn
	go func() {
		var err error
		server, err = cfg.Accept(ctx, "test", peer.offer, func(_ context.Context, data []byte) error {
			answer <- data
			return nil
		})
		result <- err
	}()
	var client *quic.Conn
	select {
	case err := <-result:
		t.Fatalf("accept before answer: %v", err)
	case b := <-answer:
		client = peer.dial(t, ctx, b)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	for _, size := range []int{0, 1, 1100, 1101} {
		data := bytes.Repeat([]byte{0xff}, size)
		if err := client.SendDatagram(data); err != nil {
			t.Fatal(err)
		}
		got, recvErr := server.ReceiveDatagram(ctx)
		sendErr := server.SendDatagram(data)
		if size == 0 || size > 1100 {
			if !errors.Is(sendErr, ErrDatagramSize) || !errors.Is(recvErr, ErrDatagramSize) || got != nil {
				t.Fatalf("invalid size %d: %v, %v", size, recvErr, sendErr)
			}
			continue
		}
		if recvErr != nil || sendErr != nil || !bytes.Equal(got, data) {
			t.Fatalf("size %d: %v, %v", size, recvErr, sendErr)
		}
		if echo, err := client.ReceiveDatagram(ctx); err != nil || !bytes.Equal(echo, data) {
			t.Fatalf("echo size %d: %v", size, err)
		}
	}
	go func() { result <- server.Close() }()
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if _, err := server.agent.GetLocalCandidates(); err == nil {
		t.Fatal("agent still open")
	}
}

func TestInterop(t *testing.T) {
	if testing.Short() {
		t.Skip("launches go run")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	peer := newPeer(t, ctx)
	cmd := exec.CommandContext(ctx, "go", "run", "./cmd/interop")
	cmd.Env = append(os.Environ(), "GOWORK=off", "TURNTF_P2P_STUN=")
	cmd.Stdin = bytes.NewReader(append(peer.offer, '\n'))
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			cmd.Wait()
		}
	}()
	r := bufio.NewReader(out)
	b, err := r.ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	client := peer.dial(t, ctx, b)
	data := bytes.Repeat([]byte{0, 255, 10, 13}, 275)
	if err := client.SendDatagram(data); err != nil {
		t.Fatal(err)
	}
	if got, err := client.ReceiveDatagram(ctx); err != nil || !bytes.Equal(data, got) {
		t.Fatalf("binary echo: %v", err)
	}
	if err := client.SendDatagram([]byte("done")); err != nil {
		t.Fatal(err)
	}
	if extra, err := io.ReadAll(r); err != nil || len(extra) != 0 {
		t.Fatalf("unexpected stdout after answer (%d bytes): %v", len(extra), err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if got, err := client.ReceiveDatagram(ctx); err == nil {
		t.Fatalf("unexpected echo: %q", got)
	}
}
