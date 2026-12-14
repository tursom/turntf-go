package p2p

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/stun/v4"
)

func (cfg Config) newAgent() (*ice.Agent, error) {
	opts := []ice.AgentOption{
		ice.WithNetworkTypes([]ice.NetworkType{ice.NetworkTypeUDP4, ice.NetworkTypeUDP6}),
		ice.WithCandidateTypes([]ice.CandidateType{ice.CandidateTypeHost, ice.CandidateTypeServerReflexive}),
		ice.WithMulticastDNSMode(ice.MulticastDNSModeDisabled),
		ice.WithIPFilter(cfg.allowIP), ice.WithRemoteIPFilter(cfg.allowIP),
	}
	if cfg.AllowLoopback {
		opts = append(opts, ice.WithIncludeLoopback())
	}
	if cfg.STUN != "" {
		uri, err := stun.ParseURI(cfg.STUN)
		if err != nil || uri.Scheme != stun.SchemeTypeSTUN || uri.Proto != stun.ProtoTypeUDP || uri.Port < 1 || uri.Port > 65535 {
			return nil, errors.New("p2p: expected UDP stun:host:port")
		}
		opts = append(opts, ice.WithUrls([]*stun.URI{uri}), ice.WithSTUNGatherTimeout(3*time.Second))
	}
	return ice.NewAgentWithOptions(opts...)
}

func (cfg Config) gather(ctx context.Context, a *ice.Agent, id string, cert []byte) ([]byte, error) {
	done := make(chan struct{})
	if err := a.OnCandidate(func(c ice.Candidate) {
		if c == nil {
			close(done)
		}
	}); err != nil {
		return nil, err
	}
	if err := a.GatherCandidates(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-done:
	}
	local, err := a.GetLocalCandidates()
	if err != nil {
		return nil, err
	}
	ufrag, pwd, err := a.GetLocalUserCredentials()
	if err != nil {
		return nil, err
	}
	s := signal{Type: answerType, Version: 1, ID: id, Ufrag: ufrag, Pwd: pwd, Cert: base64.StdEncoding.EncodeToString(cert)}
	for _, candidate := range local {
		raw := candidate.Marshal()
		if _, err := cfg.parseCandidate(raw); err == nil {
			s.Candidates = append(s.Candidates, raw)
		}
		if len(s.Candidates) == maxCandidates {
			break
		}
	}
	if len(s.Candidates) == 0 {
		return nil, errors.New("p2p: no usable local ICE candidate")
	}
	data, err := json.Marshal(s)
	if len(data) > MaxSignalSize {
		return nil, errors.New("p2p: answer exceeds 16 KiB")
	}
	return data, err
}

// ICE 的 Read/Write 保留包边界。QUIC 只看到选定的逻辑对端，实际路径由 ICE 管理。
// 内嵌 Conn 将读截止时间直接传给 Pion 的 packetio 缓冲区，Transport.Close 可唤醒读操作。
type packetConn struct {
	*ice.Conn
	peer net.Addr
}

func (p packetConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, err := p.Read(b)
	return n, p.peer, err
}

func (p packetConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if addr == nil || addr.Network() != p.peer.Network() || addr.String() != p.peer.String() {
		return 0, errors.New("p2p: unexpected ICE peer")
	}
	return p.Write(b)
}
