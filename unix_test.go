package turntf

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	pb "github.com/tursom/turntf-go/internal/proto"
)

// 使用真实 AF_UNIX socket，独立编码 wire framing，避免客户端和 mock 共用解析器。
// 短临时目录避免 testing 的长测试名超过 sockaddr_un 路径长度限制。
func unixMock(t *testing.T, serve func(net.Conn, int) error) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Unix socket tests require a Unix platform")
	}
	dir, err := os.MkdirTemp("", "ttf-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "c.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var conns []net.Conn
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for attempt := 1; ; attempt++ {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			wg.Add(1)
			go func(attempt int) {
				defer wg.Done()
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
				if err := serve(conn, attempt); err != nil {
					t.Errorf("unix mock attempt %d: %v", attempt, err)
				}
			}(attempt)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-acceptDone
		mu.Lock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return path
}

func readUnixLogin(conn net.Conn, mode byte) (*pb.LoginRequest, error) {
	var header [8]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil, err
	}
	want := []byte{'T', 'N', 'T', 'F', 1, mode, 0, 0}
	if !bytes.Equal(header[:], want) {
		return nil, fmt.Errorf("handshake %x, want %x", header, want)
	}
	env, err := readUnixClient(conn)
	if err != nil {
		return nil, err
	}
	if env.GetLogin() == nil {
		return nil, fmt.Errorf("first frame is %T, want login", env.Body)
	}
	return env.GetLogin(), nil
}

func readUnixClient(conn net.Conn) (*pb.ClientEnvelope, error) {
	var header [4]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(header[:])
	if n == 0 || n > 8<<20 {
		return nil, fmt.Errorf("bad client length %d", n)
	}
	data := make([]byte, n)
	if _, err := io.ReadFull(conn, data); err != nil {
		return nil, err
	}
	var env pb.ClientEnvelope
	return &env, proto.Unmarshal(data, &env)
}

func unixWire(env proto.Message) []byte {
	payload, err := proto.Marshal(env)
	if err != nil {
		panic(err)
	}
	frame := make([]byte, 4, 4+len(payload))
	binary.BigEndian.PutUint32(frame, uint32(len(payload)))
	return append(frame, payload...)
}

func unixLoginResponse(token string, expires int64) *pb.ServerEnvelope {
	login := &pb.LoginResponse{
		User: &pb.User{NodeId: 4096, UserId: 1025}, ProtocolVersion: clientProtocolVersion,
		SessionRef: &pb.SessionRef{ServingNodeId: 4096, SessionId: "unix-session"},
	}
	login.ReconnectToken, login.ReconnectTokenExpiresAtUnix = token, expires
	return &pb.ServerEnvelope{Body: &pb.ServerEnvelope_LoginResponse{LoginResponse: login}}
}

func unixConfig(path string) Config {
	return Config{
		BaseURL: "http://unused.invalid:8080", UnixSocketPath: path,
		Credentials:    Credentials{NodeID: 4096, UserID: 1025, Password: HashedPassword("test-hash")},
		RequestTimeout: time.Second, PingInterval: time.Hour,
		InitialReconnectDelay: 5 * time.Millisecond, MaxReconnectDelay: 10 * time.Millisecond,
	}
}

func unixClient(t *testing.T, cfg Config) *Client {
	t.Helper()
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	return c
}

func unixReceive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Unix socket event")
		var zero T
		return zero
	}
}

type unixHandler struct {
	NopHandler
	logins   chan LoginInfo
	messages chan Message
	packets  chan Packet
	streams  chan StreamFrame
	results  chan StreamSendResult
}

func newUnixHandler() *unixHandler {
	return &unixHandler{
		logins: make(chan LoginInfo, 16), messages: make(chan Message, 16),
		packets: make(chan Packet, 16), streams: make(chan StreamFrame, 16), results: make(chan StreamSendResult, 16),
	}
}

func (h *unixHandler) OnLogin(_ context.Context, value LoginInfo)              { h.logins <- value }
func (h *unixHandler) OnMessage(_ context.Context, value Message)              { h.messages <- value }
func (h *unixHandler) OnPacket(_ context.Context, value Packet)                { h.packets <- value }
func (h *unixHandler) OnStream(_ context.Context, _ Packet, value StreamFrame) { h.streams <- value }
func (h *unixHandler) OnStreamSendResult(_ context.Context, value StreamSendResult) {
	h.results <- value
}

func TestUnixModesLoginPushStreamAndConcurrentPing(t *testing.T) {
	for _, mode := range []byte{1, 2} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			store := &recordingStore{}
			handler := newUnixHandler()
			ack := make(chan struct{}, 1)
			path := unixMock(t, func(conn net.Conn, _ int) error {
				login, err := readUnixLogin(conn, mode)
				if err != nil {
					return err
				}
				if login.ProtocolVersion != clientProtocolVersion || login.GetUser().GetUserId() != 1025 || login.Password != "test-hash" || login.TransientOnly || len(login.SeenMessages) != 0 {
					return fmt.Errorf("unexpected login: %v", login)
				}
				// 登录与后续推送粘在同一次 write，reader 必须跨登录阶段复用。
				wire := unixWire(unixLoginResponse("", 0))
				wire = append(wire, unixWire(&pb.ServerEnvelope{Body: &pb.ServerEnvelope_PacketPushed{PacketPushed: &pb.PacketPushed{Packet: &pb.Packet{Body: []byte{0, 255}}}}})...)
				if mode == 1 {
					wire = append(wire, unixWire(&pb.ServerEnvelope{Body: &pb.ServerEnvelope_MessagePushed{MessagePushed: &pb.MessagePushed{Message: &pb.Message{Recipient: &pb.UserRef{NodeId: 4096, UserId: 1025}, NodeId: 4096, Seq: 9}}}})...)
				}
				if _, err := conn.Write(wire); err != nil {
					return err
				}
				for {
					env, err := readUnixClient(conn)
					if err != nil {
						return nil
					}
					var response *pb.ServerEnvelope
					switch body := env.Body.(type) {
					case *pb.ClientEnvelope_AckMessage:
						store.mu.Lock()
						ok := len(store.saved) == 2 && store.saved[0] == "message" && store.saved[1] == "cursor"
						store.mu.Unlock()
						if !ok || body.AckMessage.GetCursor().GetSeq() != 9 {
							return fmt.Errorf("ack before persistence or wrong cursor")
						}
						ack <- struct{}{}
						continue
					case *pb.ClientEnvelope_Ping:
						response = &pb.ServerEnvelope{Body: &pb.ServerEnvelope_Pong{Pong: &pb.Pong{RequestId: body.Ping.RequestId}}}
					case *pb.ClientEnvelope_SendMessage:
						req := body.SendMessage
						if req.DeliveryKind == pb.ClientDeliveryKind_CLIENT_DELIVERY_KIND_TRANSIENT {
							response = &pb.ServerEnvelope{Body: &pb.ServerEnvelope_SendMessageResponse{SendMessageResponse: &pb.SendMessageResponse{RequestId: req.RequestId, Body: &pb.SendMessageResponse_TransientAccepted{TransientAccepted: &pb.TransientAccepted{PacketId: 42, Recipient: req.Target, TargetSession: req.TargetSession}}}}}
						} else if mode == 1 {
							response = &pb.ServerEnvelope{Body: &pb.ServerEnvelope_SendMessageResponse{SendMessageResponse: &pb.SendMessageResponse{RequestId: req.RequestId, Body: &pb.SendMessageResponse_Message{Message: &pb.Message{Recipient: req.Target, NodeId: 4096, Seq: 10, Body: req.Body}}}}}
						} else {
							return fmt.Errorf("unexpected persistent request in realtime mode")
						}
					case *pb.ClientEnvelope_StreamFrame:
						f := body.StreamFrame
						if !bytes.Equal(f.Payload, []byte("stream payload")) || !bytes.Equal(f.StreamId, testStreamIDBytes()) {
							return fmt.Errorf("stream changed: %v", f)
						}
						if f.RequestId != 0 {
							if _, err := conn.Write(unixWire(&pb.ServerEnvelope{Body: &pb.ServerEnvelope_StreamFrameResult{StreamFrameResult: &pb.StreamFrameResult{RequestId: f.RequestId}}})); err != nil {
								return err
							}
						}
						response = &pb.ServerEnvelope{Body: &pb.ServerEnvelope_StreamFrame{StreamFrame: &pb.StreamFramePushed{StreamId: f.StreamId, Kind: f.Kind, Epoch: f.Epoch, Offset: f.Offset, Payload: f.Payload}}}
					default:
						return fmt.Errorf("unexpected request %T", body)
					}
					// 每个字节单独写，覆盖长度前缀和 payload 拆包。
					for _, b := range unixWire(response) {
						if _, err := conn.Write([]byte{b}); err != nil {
							return err
						}
					}
				}
			})
			cfg := unixConfig(path)
			cfg.RealtimeStream, cfg.Handler, cfg.CursorStore = mode == 2, handler, store
			client := unixClient(t, cfg)
			if got, ok := client.CurrentLogin(); !ok || got.SessionRef.SessionID != "unix-session" {
				t.Fatalf("login: %+v %v", got, ok)
			}
			if packet := unixReceive(t, handler.packets); !bytes.Equal(packet.Body, []byte{0, 255}) {
				t.Fatalf("packet: %+v", packet)
			}
			if mode == 1 {
				unixReceive(t, ack)
				if msg := unixReceive(t, handler.messages); msg.Seq != 9 {
					t.Fatalf("message: %+v", msg)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			const writers = 24
			results := make(chan error, writers)
			for i := 0; i < writers; i++ {
				go func() { results <- client.Ping(ctx) }()
			}
			for i := 0; i < writers; i++ {
				if err := unixReceive(t, results); err != nil {
					t.Fatal(err)
				}
			}
			target := UserRef{NodeID: 4096, UserID: 1025}
			session := SessionRef{ServingNodeID: 4096, SessionID: "packet-target"}
			accepted, err := client.SendPacketToSession(ctx, target, session, []byte("packet"), DeliveryModeBestEffort)
			if err != nil || accepted.PacketID != 42 || accepted.TargetSession != session {
				t.Fatalf("packet send: %+v %v", accepted, err)
			}
			if mode == 1 {
				msg, err := client.SendMessage(ctx, SendMessageInput{Target: target, Body: []byte("message")})
				if err != nil || msg.Seq != 10 || string(msg.Body) != "message" {
					t.Fatalf("message send: %+v %v", msg, err)
				}
			}
			frame := StreamFrame{ID: testStreamID(), Kind: StreamFrameData, Epoch: 3, Offset: 7, Payload: []byte("stream payload")}
			if _, err := client.SendStreamFrame(ctx, UserRef{NodeID: 4096, UserID: 1025}, SessionRef{}, frame, DeliveryModeBestEffort); err != nil {
				t.Fatal(err)
			}
			if got := unixReceive(t, handler.streams); got.ID != frame.ID || got.Offset != 7 || !bytes.Equal(got.Payload, frame.Payload) {
				t.Fatalf("stream: %+v", got)
			}
			requestID, err := client.SendStreamFrameTracked(ctx, UserRef{NodeID: 4096, UserID: 1025}, SessionRef{}, frame, DeliveryModeBestEffort)
			if err != nil {
				t.Fatal(err)
			}
			if result := unixReceive(t, handler.results); result.RequestID != requestID || result.Err != nil {
				t.Fatalf("tracked stream: %+v", result)
			}
			unixReceive(t, handler.streams)
			if !bytes.Equal(frame.Payload, []byte("stream payload")) {
				t.Fatal("payload mutated")
			}
		})
	}
}

func testStreamIDBytes() []byte { id := testStreamID(); return id[:] }

func TestUnixReconnectTokenCursorAndPendingFailure(t *testing.T) {
	for _, mode := range []byte{1, 2} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			handler := newUnixHandler()
			store := &recordingStore{}
			path := unixMock(t, func(conn net.Conn, attempt int) error {
				login, err := readUnixLogin(conn, mode)
				if err != nil {
					return err
				}
				token := login.ReconnectToken
				if attempt == 1 {
					if len(token) != 0 || login.Password != "test-hash" {
						return fmt.Errorf("first login did not use password")
					}
				} else {
					if string(token) != fmt.Sprintf("token-%d", attempt-1) || login.Password != "" {
						return fmt.Errorf("reconnect did not rotate/use token")
					}
					if mode == 1 && (len(login.SeenMessages) != 1 || login.SeenMessages[0].Seq != 11) {
						return fmt.Errorf("cursor not restored: %v", login.SeenMessages)
					}
				}
				if _, err := conn.Write(unixWire(unixLoginResponse(fmt.Sprintf("token-%d", attempt), time.Now().Add(time.Hour).Unix()))); err != nil {
					return err
				}
				if attempt == 1 && mode == 1 {
					if _, err := conn.Write(unixWire(&pb.ServerEnvelope{Body: &pb.ServerEnvelope_MessagePushed{MessagePushed: &pb.MessagePushed{Message: &pb.Message{Recipient: &pb.UserRef{NodeId: 4096, UserId: 1025}, NodeId: 4096, Seq: 11}}}})); err != nil {
						return err
					}
					ack, err := readUnixClient(conn)
					if err != nil {
						return err
					}
					if ack.GetAckMessage() == nil {
						return fmt.Errorf("missing ack")
					}
				}
				if attempt <= 2 {
					// 已写入的 tracked send 和 RPC 均无响应，断线后必须释放。
					stream, err := readUnixClient(conn)
					if err != nil {
						return err
					}
					if stream.GetStreamFrame() == nil {
						return fmt.Errorf("missing stream request")
					}
					ping, err := readUnixClient(conn)
					if err != nil {
						return err
					}
					if ping.GetPing() == nil {
						return fmt.Errorf("missing ping")
					}
					return nil
				}
				_, _ = io.Copy(io.Discard, conn)
				return nil
			})
			cfg := unixConfig(path)
			cfg.RealtimeStream, cfg.Handler, cfg.CursorStore = mode == 2, handler, store
			client := unixClient(t, cfg)
			unixReceive(t, handler.logins)
			if mode == 1 {
				unixReceive(t, handler.messages)
			}
			for attempt := 1; attempt <= 2; attempt++ {
				id, err := client.SendStreamFrameTracked(context.Background(), UserRef{NodeID: 4096, UserID: 1025}, SessionRef{}, StreamFrame{ID: testStreamID(), Kind: StreamFrameData}, DeliveryModeBestEffort)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				err = client.Ping(ctx)
				cancel()
				if !errors.Is(err, ErrDisconnected) {
					t.Fatalf("pending RPC: %v", err)
				}
				if result := unixReceive(t, handler.results); result.RequestID != id || !errors.Is(result.Err, ErrDisconnected) {
					t.Fatalf("pending stream: %+v", result)
				}
				unixReceive(t, handler.logins)
			}
			client.pendingMu.Lock()
			pending := len(client.pending)
			client.pendingMu.Unlock()
			if pending != 0 {
				t.Fatalf("pending leaked: %d", pending)
			}
		})
	}
}

func TestUnixConfigurationAndHTTPHelpers(t *testing.T) {
	for _, size := range []int{-1, 0, 1, 1 << 20, 8 << 20, (8 << 20) + 1} {
		for _, enabled := range []bool{false, true} {
			cfg := unixConfig("")
			cfg.UnixMaxFrameBytes = size
			if enabled {
				cfg.UnixSocketPath = "/unused"
			}
			c, err := NewClient(cfg)
			invalid := enabled && (size < 0 || size > 8<<20)
			if (err != nil) != invalid {
				t.Fatalf("size=%d enabled=%v: %v", size, enabled, err)
			}
			if c != nil {
				if enabled && size == 0 && c.cfg.UnixMaxFrameBytes != 1<<20 {
					t.Fatal("wrong default frame size")
				}
				_ = c.Close()
			}
		}
	}
	cfg := unixConfig("/unused")
	cfg.BaseURL = ""
	if _, err := NewClient(cfg); err == nil {
		t.Fatal("BaseURL must remain required")
	}
	var requests atomic.Int32
	httpClient := &http.Client{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/auth/login" {
			t.Errorf("unexpected HTTP request %s", r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Header.Get("Authorization") != "" || r.URL.RawQuery != "" || bytes.Contains(body, []byte("private-uds-token")) {
			t.Errorf("UDS reconnect credentials leaked to explicit HTTP login")
		}
		_, _ = io.WriteString(w, `{"token":"http-token"}`)
	}))
	defer server.Close()
	path := unixMock(t, func(conn net.Conn, _ int) error {
		if _, err := readUnixLogin(conn, 1); err != nil {
			return err
		}
		if _, err := conn.Write(unixWire(unixLoginResponse("private-uds-token", time.Now().Add(time.Hour).Unix()))); err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, conn)
		return nil
	})
	cfg = unixConfig(path)
	cfg.BaseURL, cfg.HTTPClient = server.URL+"/", httpClient
	client := unixClient(t, cfg)
	if requests.Load() != 0 {
		t.Fatal("Connect sent HTTP login")
	}
	if client.HTTP().BaseURL != server.URL || client.HTTP().HTTPClient != httpClient {
		t.Fatal("HTTP helper configuration changed")
	}
	token, err := client.LoginWithPassword(context.Background(), 4096, 1025, HashedPassword("test-hash"))
	if err != nil || token != "http-token" || requests.Load() != 1 {
		t.Fatalf("explicit HTTP login: %q %v", token, err)
	}
	// 连接失败后只重试 UDS，即使 BaseURL 对应可用 HTTP 服务也不发请求。
	cfg.UnixSocketPath = filepath.Join(filepath.Dir(path), "missing.sock")
	missing, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := missing.Connect(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("missing socket: %v", err)
	}
	_ = missing.Close()
	if requests.Load() != 1 {
		t.Fatal("UDS silently fell back to HTTP/WS")
	}
}

func TestUnixLoginNameExpiredTokenAndRejectedToken(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprintf("expired=%v", expired), func(t *testing.T) {
			handler := newUnixHandler()
			var attempts atomic.Int32
			path := unixMock(t, func(conn net.Conn, attempt int) error {
				attempts.Add(1)
				login, err := readUnixLogin(conn, 2)
				if err != nil {
					return err
				}
				if login.LoginName != "alice.login" || login.User != nil || !login.TransientOnly {
					return fmt.Errorf("login selector/flags changed: %v", login)
				}
				if attempt == 1 {
					expires := time.Now().Add(time.Hour).Unix()
					if expired {
						expires = time.Now().Add(-time.Hour).Unix()
					}
					if _, err := conn.Write(unixWire(unixLoginResponse("issued-token", expires))); err != nil {
						return err
					}
					if _, err := readUnixClient(conn); err != nil {
						return err
					}
					return nil
				}
				if expired {
					if login.Password != "test-hash" || login.ReconnectToken != "" {
						return fmt.Errorf("expired token was used")
					}
					if _, err := conn.Write(unixWire(unixLoginResponse("", 0))); err != nil {
						return err
					}
					_, _ = io.Copy(io.Discard, conn)
					return nil
				}
				if login.Password != "" || login.ReconnectToken != "issued-token" {
					return fmt.Errorf("valid token missing")
				}
				_, err = conn.Write(unixWire(&pb.ServerEnvelope{Body: &pb.ServerEnvelope_Error{Error: &pb.Error{Code: "unauthorized", Message: "token rejected"}}}))
				return err
			})
			cfg := unixConfig(path)
			cfg.Credentials = Credentials{LoginName: "alice.login", Password: HashedPassword("test-hash")}
			cfg.RealtimeStream, cfg.TransientOnly, cfg.Handler = true, true, handler
			client := unixClient(t, cfg)
			unixReceive(t, handler.logins)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := client.Ping(ctx); !errors.Is(err, ErrDisconnected) {
				t.Fatalf("pending ping: %v", err)
			}
			if expired {
				unixReceive(t, handler.logins)
			} else {
				unixReceive(t, client.done)
				client.stateMu.RLock()
				token, expires := client.reconnectToken, client.reconnectTokenExpiresAt
				client.stateMu.RUnlock()
				if token != "" || expires != 0 {
					t.Fatal("rejected token was retained")
				}
			}
			if attempts.Load() != 2 {
				t.Fatalf("attempts=%d, want 2", attempts.Load())
			}
		})
	}
}

func TestUnixInvalidAndTruncatedFramesClose(t *testing.T) {
	for name, wire := range map[string][]byte{
		"zero": {0, 0, 0, 0}, "oversize": {0, 0, 0x10, 1}, "huge": {255, 255, 255, 255},
		"truncated_header": {0, 0}, "truncated_payload": {0, 0, 0, 3, 1},
	} {
		t.Run(name, func(t *testing.T) {
			closed := make(chan struct{})
			path := unixMock(t, func(conn net.Conn, _ int) error {
				if _, err := conn.Write(wire); err != nil {
					return err
				}
				if name == "truncated_header" || name == "truncated_payload" {
					_ = conn.(*net.UnixConn).CloseWrite()
				}
				var b [1]byte
				_, err := conn.Read(b[:])
				if err == nil {
					return fmt.Errorf("expected connection close")
				}
				close(closed)
				return nil
			})
			conn, err := (&net.Dialer{}).DialContext(context.Background(), "unix", path)
			if err != nil {
				t.Fatal(err)
			}
			transport := newUnixTransport(conn, 4096)
			defer transport.CloseNow()
			_, _, err = transport.Read(context.Background())
			if err == nil {
				t.Fatal("invalid frame accepted")
			}
			if name == "truncated_header" || name == "truncated_payload" {
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("truncated frame: %v", err)
				}
			} else {
				var protocolErr *ProtocolError
				if !errors.As(err, &protocolErr) {
					t.Fatalf("length error: %v", err)
				}
			}
			unixReceive(t, closed)
		})
	}
}

func TestUnixTransportExactLimitAndPayloadUnchanged(t *testing.T) {
	const size = 4096
	payload := bytes.Repeat([]byte{0, 1, 255, 127}, size/4)
	original := append([]byte(nil), payload...)
	path := unixMock(t, func(conn net.Conn, _ int) error {
		wire := make([]byte, 4+size)
		if _, err := io.ReadFull(conn, wire); err != nil {
			return err
		}
		if binary.BigEndian.Uint32(wire[:4]) != size || !bytes.Equal(wire[4:], original) {
			return fmt.Errorf("frame changed")
		}
		_, err := conn.Write(wire)
		return err
	})
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	transport := newUnixTransport(conn, size)
	defer transport.CloseNow()
	if err := transport.Write(context.Background(), websocket.MessageBinary, payload); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(payload, original) {
		t.Fatal("write modified caller payload")
	}
	_, got, err := transport.Read(context.Background())
	if err != nil || !bytes.Equal(got, original) {
		t.Fatalf("limit frame: len=%d err=%v", len(got), err)
	}
}

func TestUnixOutboundInvalidFrameClosesWithoutSending(t *testing.T) {
	for _, size := range []int{0, 17} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			closed := make(chan struct{})
			path := unixMock(t, func(conn net.Conn, _ int) error {
				var b [1]byte
				if n, err := conn.Read(b[:]); n != 0 || err == nil {
					return fmt.Errorf("invalid frame was sent: n=%d err=%v", n, err)
				}
				close(closed)
				return nil
			})
			conn, err := net.Dial("unix", path)
			if err != nil {
				t.Fatal(err)
			}
			transport := newUnixTransport(conn, 16)
			defer transport.CloseNow()
			var protocolErr *ProtocolError
			if err := transport.Write(context.Background(), websocket.MessageBinary, make([]byte, size)); !errors.As(err, &protocolErr) {
				t.Fatalf("write size %d: %v", size, err)
			}
			unixReceive(t, closed)
		})
	}
}

func TestUnixQueuedWriteCancellationAndClose(t *testing.T) {
	// 第一个大帧占满真实 socket buffer；第二个写必须能在等待串行锁时取消。
	started := make(chan struct{})
	release := make(chan struct{})
	path := unixMock(t, func(conn net.Conn, _ int) error {
		_ = conn.(*net.UnixConn).SetReadBuffer(1024)
		var header [4]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return err
		}
		close(started)
		<-release
		return nil
	})
	defer close(release)
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.(*net.UnixConn).SetWriteBuffer(1024)
	transport := newUnixTransport(conn, 8<<20)
	defer transport.CloseNow()
	first := make(chan error, 1)
	go func() { first <- transport.Write(context.Background(), websocket.MessageBinary, make([]byte, 8<<20)) }()
	// 服务端读到帧头后，第一个写已经获得锁并开始 I/O。
	unixReceive(t, started)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := transport.Write(ctx, websocket.MessageBinary, []byte("queued")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queued write: %v", err)
	}
	if err := transport.CloseNow(); err != nil {
		t.Fatal(err)
	}
	if err := unixReceive(t, first); err == nil {
		t.Fatal("Close did not interrupt first write")
	}
	if err := transport.Write(context.Background(), websocket.MessageBinary, []byte("after close")); err == nil {
		t.Fatal("closed transport accepted write")
	}
}

func TestUnixBlockedIOCancellationDeadlineAndClose(t *testing.T) {
	for _, op := range []string{"read", "write"} {
		for _, action := range []string{"cancel", "deadline", "close"} {
			t.Run(op+"/"+action, func(t *testing.T) {
				accepted := make(chan *net.UnixConn, 1)
				release := make(chan struct{})
				path := unixMock(t, func(conn net.Conn, _ int) error {
					_ = conn.(*net.UnixConn).SetReadBuffer(1024)
					accepted <- conn.(*net.UnixConn)
					<-release
					return nil
				})
				defer close(release)
				conn, err := net.Dial("unix", path)
				if err != nil {
					t.Fatal(err)
				}
				_ = conn.(*net.UnixConn).SetWriteBuffer(1024)
				transport := newUnixTransport(conn, 8<<20)
				defer transport.CloseNow()
				unixReceive(t, accepted)
				ctx, cancel := context.WithCancel(context.Background())
				if action == "deadline" {
					cancel()
					ctx, cancel = context.WithTimeout(context.Background(), 40*time.Millisecond)
				}
				defer cancel()
				done := make(chan error, 1)
				go func() {
					if op == "read" {
						_, _, err := transport.Read(ctx)
						done <- err
					} else {
						done <- transport.Write(ctx, websocket.MessageBinary, make([]byte, 8<<20))
					}
				}()
				// 大帧超过 socket buffer，确保 write 不可能完整写入。
				select {
				case err := <-done:
					t.Fatalf("I/O did not block: %v", err)
				case <-time.After(10 * time.Millisecond):
				}
				if action == "cancel" {
					cancel()
				} else if action == "close" {
					_ = transport.CloseNow()
				}
				err = unixReceive(t, done)
				if action == "cancel" && !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
				if action == "deadline" && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("deadline: %v", err)
				}
				if action == "close" && err == nil {
					t.Fatal("close did not interrupt I/O")
				}
				select {
				case <-transport.done:
				default:
					t.Fatal("failed I/O left transport open")
				}
			})
		}
	}
}

func TestUnixCloseAndConnectCancellationDuringLogin(t *testing.T) {
	for _, action := range []string{"cancel", "deadline", "close"} {
		t.Run(action, func(t *testing.T) {
			loginRead := make(chan struct{}, 1)
			path := unixMock(t, func(conn net.Conn, _ int) error {
				if _, err := readUnixLogin(conn, 1); err != nil {
					return err
				}
				loginRead <- struct{}{}
				_, _ = io.Copy(io.Discard, conn)
				return nil
			})
			client, err := NewClient(unixConfig(path))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			ctx, cancel := context.WithCancel(context.Background())
			if action == "deadline" {
				cancel()
				ctx, cancel = context.WithTimeout(context.Background(), 100*time.Millisecond)
			}
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- client.Connect(ctx) }()
			unixReceive(t, loginRead)
			if action == "cancel" {
				cancel()
			}
			if action == "close" {
				if err := client.Close(); err != nil {
					t.Fatal(err)
				}
			}
			err = unixReceive(t, done)
			if action == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatalf("Connect cancellation: %v", err)
			}
			if action == "deadline" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Connect deadline: %v", err)
			}
			if action == "close" && err == nil {
				t.Fatal("Connect succeeded after close")
			}
			unixReceive(t, client.done)
		})
	}
}
