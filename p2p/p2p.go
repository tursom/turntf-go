// Package p2p 在调用者认证的信令通道上应答 ICE，并在同一条 ICE 路径上接收 QUIC DATAGRAM。
package p2p

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/pion/ice/v4"
	"github.com/quic-go/quic-go"
)

const MaxDatagramSize = 1100

var (
	ErrUnauthorized = errors.New("p2p: sender not allowed")
	ErrDatagramSize = errors.New("p2p: datagram must contain 1..1100 bytes")
)

// Config 配置单个可信发送者的应答端。零值不允许任何发送者。
type Config struct {
	AllowedSender    string        // 可信通道的白名单身份，必须非空且精确匹配。
	STUN             string        // 可选 stun:host:port；留空仅收集 host。
	AllowLoopback    bool          // 仅本机测试开启。
	HandshakeTimeout time.Duration // 包括收集候选、发送 answer、ICE 和 QUIC，默认 15 秒。
}

// Accept 先校验真实 sender，再解析 offer。sender 必须取自已认证的通道，不能来自消息内容。
// sendAnswer 必须在同一可信通道发回 JSON，遵守回调的 ctx，发送后立即返回。
// ctx 仅控制建连，成功后调用者负责 Close。
func (cfg Config) Accept(ctx context.Context, sender string, offer []byte, sendAnswer func(context.Context, []byte) error) (*Conn, error) {
	if sender == "" || sender != cfg.AllowedSender {
		return nil, ErrUnauthorized
	}
	if sendAnswer == nil {
		return nil, errors.New("p2p: missing answer callback")
	}
	if cfg.HandshakeTimeout <= 0 {
		cfg.HandshakeTimeout = 15 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.HandshakeTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s, remote, peerDER, err := cfg.parseOffer(offer)
	if err != nil {
		return nil, err
	}
	cert, err := newCertificate()
	if err != nil {
		return nil, fmt.Errorf("p2p: certificate: %w", err)
	}
	agent, err := cfg.newAgent()
	if err != nil {
		return nil, err
	}
	c := &Conn{agent: agent}
	accepted := false
	defer func() {
		if !accepted {
			_ = c.Close()
		}
	}()
	answer, err := cfg.gather(ctx, agent, s.ID, cert.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("p2p: gather: %w", err)
	}
	for _, candidate := range remote {
		if err := agent.AddRemoteCandidate(candidate); err != nil {
			return nil, fmt.Errorf("p2p: add candidate: %w", err)
		}
	}
	if err := sendAnswer(ctx, answer); err != nil {
		return nil, fmt.Errorf("p2p: send answer: %w", err)
	}
	path, err := agent.Accept(ctx, s.Ufrag, s.Pwd)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("p2p: ICE accept: %w", err)
	}
	peer := path.RemoteAddr()
	if peer == nil {
		return nil, errors.New("p2p: ICE lost selected pair")
	}
	c.transport = &quic.Transport{Conn: packetConn{Conn: path, peer: peer}}
	listener, err := c.transport.Listen(serverTLS(cert, peerDER), quicConfig())
	if err != nil {
		return nil, fmt.Errorf("p2p: QUIC listen: %w", err)
	}
	defer listener.Close()
	c.session, err = listener.Accept(ctx)
	if err != nil {
		return nil, fmt.Errorf("p2p: QUIC accept: %w", err)
	}
	if !c.session.ConnectionState().SupportsDatagrams.Remote {
		return nil, errors.New("p2p: peer did not negotiate DATAGRAM")
	}
	accepted = true
	context.AfterFunc(c.session.Context(), func() { _ = c.Close() })
	return c, nil
}

func quicConfig() *quic.Config {
	return &quic.Config{
		EnableDatagrams:         true,
		Allow0RTT:               false,
		MaxIdleTimeout:          5 * time.Second,
		KeepAlivePeriod:         time.Second,
		InitialPacketSize:       1200,
		DisablePathMTUDiscovery: true,
		MaxIncomingStreams:      -1,
		MaxIncomingUniStreams:   -1,
	}
}

// Conn 表示一个已完成双向认证的 QUIC DATAGRAM 会话。
type Conn struct {
	agent     *ice.Agent
	transport *quic.Transport
	session   *quic.Conn
	closeOnce sync.Once
	closeErr  error
}

// SendDatagram 发送单个不可靠数据报，不分片、不重传。
func (c *Conn) SendDatagram(data []byte) error {
	if len(data) == 0 || len(data) > MaxDatagramSize {
		return ErrDatagramSize
	}
	return c.session.SendDatagram(data)
}

// ReceiveDatagram 接收一个数据报。越界包被丢弃并返回 ErrDatagramSize。
func (c *Conn) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	data, err := c.session.ReceiveDatagram(ctx)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || len(data) > MaxDatagramSize {
		return nil, ErrDatagramSize
	}
	return data, nil
}

// Close 依次关闭 QUIC 会话、传输层和 ICE，允许并发和重复调用。
func (c *Conn) Close() error {
	c.closeOnce.Do(func() {
		if c.session != nil {
			c.closeErr = c.session.CloseWithError(0, "")
		}
		if c.transport != nil {
			c.closeErr = errors.Join(c.closeErr, c.transport.Close())
		}
		c.closeErr = errors.Join(c.closeErr, c.agent.GracefulClose())
	})
	return c.closeErr
}
