package p2p

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/pion/stun/v4"
)

func TestSTUNGather(t *testing.T) {
	// 仅测试端模拟 STUN 服务器，不依赖公网。
	sock, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer sock.Close()
	go func() {
		var buf [1500]byte
		n, src, err := sock.ReadFromUDP(buf[:])
		if err != nil {
			return
		}
		var request stun.Message
		if err := stun.Decode(buf[:n], &request); err != nil {
			return
		}
		response := stun.MustBuild(stun.NewTransactionIDSetter(request.TransactionID), stun.BindingSuccess,
			&stun.XORMappedAddress{IP: net.IPv4(203, 0, 113, 7), Port: 54321}, stun.Fingerprint)
		_, _ = sock.WriteToUDP(response.Raw, src)
	}()
	cfg := Config{STUN: "stun:" + sock.LocalAddr().String(), AllowLoopback: true}
	a, err := cfg.newAgent()
	if err != nil {
		t.Fatal(err)
	}
	defer a.GracefulClose()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	b, err := cfg.gather(ctx, a, testID, testCert(t).Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	var s signal
	if err := json.Unmarshal(b, &s); err != nil {
		t.Fatal(err)
	}
	for _, raw := range s.Candidates {
		if strings.Contains(raw, " 203.0.113.7 54321 typ srflx") {
			return
		}
	}
	t.Fatal("missing STUN server-reflexive candidate")
}

func TestCancelQUICAccept(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	peer := newPeer(t, ctx)
	cfg := Config{AllowedSender: "peer", AllowLoopback: true}
	answer := make(chan []byte, 1)
	result := make(chan error, 1)
	go func() {
		_, err := cfg.Accept(ctx, "peer", peer.offer, func(_ context.Context, data []byte) error {
			answer <- data
			return nil
		})
		result <- err
	}()
	select {
	case err := <-result:
		t.Fatalf("failed before answer: %v", err)
	case data := <-answer:
		peer.dialICE(t, ctx, data)
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked on QUIC shutdown")
	}
}
