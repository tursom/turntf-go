package turntf

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	pb "github.com/tursom/turntf-go/internal/proto"
)

// 两种真实传输共用业务断言；UDS 服务端继续使用独立的长度前缀编解码。
type syncPeer struct {
	read  func() (*pb.ClientEnvelope, error)
	write func(*pb.ServerEnvelope) error
}

func syncConfig(t *testing.T, unix, realtime bool, serve func(*syncPeer, int) error) Config {
	t.Helper()
	cfg := unixConfig("")
	cfg.RealtimeStream = realtime
	if unix {
		mode := byte(1)
		if realtime {
			mode = 2
		}
		cfg.UnixSocketPath = unixMock(t, func(conn net.Conn, attempt int) error {
			login, err := readUnixLogin(conn, mode)
			if err != nil {
				return err
			}
			first := true
			return serve(&syncPeer{
				read: func() (*pb.ClientEnvelope, error) {
					if first {
						first = false
						return &pb.ClientEnvelope{Body: &pb.ClientEnvelope_Login{Login: login}}, nil
					}
					return readUnixClient(conn)
				},
				write: func(env *pb.ServerEnvelope) error { _, err := conn.Write(unixWire(env)); return err },
			}, attempt)
		})
		return cfg
	}
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wantPath := "/ws/client"
		if realtime {
			wantPath = "/ws/realtime"
		}
		if r.URL.Path != wantPath || r.URL.RawQuery != "" || r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected handshake URL or credentials: path=%s", r.URL.Path)
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err = serve(&syncPeer{
			read: func() (*pb.ClientEnvelope, error) {
				_, data, err := conn.Read(ctx)
				if err != nil {
					return nil, err
				}
				var env pb.ClientEnvelope
				return &env, proto.Unmarshal(data, &env)
			},
			write: func(env *pb.ServerEnvelope) error {
				data, err := proto.Marshal(env)
				if err != nil {
					return err
				}
				return conn.Write(ctx, websocket.MessageBinary, data)
			},
		}, int(attempts.Add(1)))
		if err != nil {
			t.Errorf("WS mock: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	cfg.BaseURL = server.URL
	return cfg
}

func syncLogin(peer *syncPeer, token string, expires int64) (*pb.LoginRequest, error) {
	env, err := peer.read()
	if err != nil {
		return nil, err
	}
	if env.GetLogin() == nil {
		return nil, fmt.Errorf("expected login, got %T", env.Body)
	}
	return env.GetLogin(), peer.write(unixLoginResponse(token, expires))
}

func TestReconnectCredentialsWSAndUDS(t *testing.T) {
	for _, unix := range []bool{false, true} {
		for _, realtime := range []bool{false, true} {
			for _, reject := range []bool{false, true} {
				t.Run(fmt.Sprintf("unix=%v/realtime=%v/reject=%v", unix, realtime, reject), func(t *testing.T) {
					handler := newUnixHandler()
					var attempts atomic.Int32
					cfg := syncConfig(t, unix, realtime, func(peer *syncPeer, attempt int) error {
						attempts.Add(1)
						env, err := peer.read()
						if err != nil {
							return err
						}
						login := env.GetLogin()
						if login == nil || login.ProtocolVersion != clientProtocolVersion || login.LoginName != "alice.login" || login.User != nil || login.TransientOnly != realtime {
							return fmt.Errorf("login selector/flags changed")
						}
						// 1 密码，2/3 轮换 token，4 过期回退密码，5 缺失 token 回退密码。
						if attempt == 2 || attempt == 3 {
							if login.Password != "" || login.ReconnectToken != fmt.Sprintf("token-%d", attempt-1) {
								return fmt.Errorf("attempt %d did not use latest token exclusively", attempt)
							}
						} else if login.Password != "test-hash" || login.ReconnectToken != "" {
							return fmt.Errorf("attempt %d did not use password exclusively", attempt)
						}
						if reject && attempt == 2 {
							return peer.write(&pb.ServerEnvelope{Body: &pb.ServerEnvelope_Error{Error: &pb.Error{Code: "unauthorized", Message: "token rejected"}}})
						}
						expires := time.Now().Add(time.Hour).Unix()
						if attempt == 3 {
							expires = time.Now().Add(-time.Hour).Unix()
						}
						token := fmt.Sprintf("token-%d", attempt)
						if attempt >= 4 {
							token, expires = "", 0
						}
						if err := peer.write(unixLoginResponse(token, expires)); err != nil {
							return err
						}
						if attempt < 5 {
							request, err := peer.read()
							if err != nil {
								return err
							}
							if request.GetPing() == nil {
								return fmt.Errorf("expected disconnect-triggering ping")
							}
							return nil
						}
						_, _ = peer.read() // 等待客户端 Close。
						return nil
					})
					cfg.Credentials = Credentials{LoginName: "alice.login", Password: HashedPassword("test-hash")}
					cfg.Handler, cfg.TransientOnly = handler, realtime
					client := unixClient(t, cfg)
					unixReceive(t, handler.logins)
					last := 4
					if reject {
						last = 1
					}
					for i := 0; i < last; i++ {
						ctx, cancel := context.WithTimeout(context.Background(), time.Second)
						err := client.Ping(ctx)
						cancel()
						if !errors.Is(err, ErrDisconnected) {
							t.Fatalf("pending ping: %v", err)
						}
						if !reject {
							unixReceive(t, handler.logins)
						}
					}
					if reject {
						unixReceive(t, client.done)
						client.stateMu.RLock()
						cleared := client.reconnectToken == "" && client.reconnectTokenExpiresAt == 0 && client.stopReconnect
						client.stateMu.RUnlock()
						if !cleared || attempts.Load() != 2 {
							t.Fatalf("rejected token retained or retried: cleared=%v attempts=%d", cleared, attempts.Load())
						}
					} else if attempts.Load() != 5 {
						t.Fatalf("attempts=%d, want 5", attempts.Load())
					}
				})
			}
		}
	}
}

func TestSendTraceAndSyncWSAndUDS(t *testing.T) {
	for _, unix := range []bool{false, true} {
		t.Run(fmt.Sprint(unix), func(t *testing.T) {
			cfg := syncConfig(t, unix, false, func(peer *syncPeer, _ int) error {
				if _, err := syncLogin(peer, "", 0); err != nil {
					return err
				}
				for i := 0; i < 4; i++ {
					env, err := peer.read()
					if err != nil {
						return err
					}
					req := env.GetSendMessage()
					if req == nil || req.TraceRequested != (i%2 == 1) || !bytes.Equal(req.Body, []byte{0, 255}) {
						return fmt.Errorf("trace request/payload mismatch at %d", i)
					}
					response := &pb.SendMessageResponse{RequestId: req.RequestId}
					if req.TraceRequested {
						response.TraceId = fmt.Sprintf("trace-%d", i)
					}
					if i < 2 {
						if req.SyncMode != pb.ClientMessageSyncMode_CLIENT_MESSAGE_SYNC_MODE_NO_SYNC {
							return fmt.Errorf("sync_mode lost")
						}
						response.Body = &pb.SendMessageResponse_Message{Message: &pb.Message{Recipient: req.Target, NodeId: 4096, Seq: int64(i + 1), Body: req.Body}}
					} else {
						if req.DeliveryKind != pb.ClientDeliveryKind_CLIENT_DELIVERY_KIND_TRANSIENT || req.SyncMode != 0 || req.GetTargetSession().GetSessionId() != "selected" {
							return fmt.Errorf("packet options changed")
						}
						response.Body = &pb.SendMessageResponse_TransientAccepted{TransientAccepted: &pb.TransientAccepted{PacketId: uint64(i), Recipient: req.Target, TargetSession: req.TargetSession}}
					}
					if err := peer.write(&pb.ServerEnvelope{Body: &pb.ServerEnvelope_SendMessageResponse{SendMessageResponse: response}}); err != nil {
						return err
					}
				}
				_, _ = peer.read()
				return nil
			})
			client := unixClient(t, cfg)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			target := UserRef{NodeID: 4096, UserID: 1025}
			for i := 0; i < 4; i++ {
				want := ""
				if i%2 == 1 {
					want = fmt.Sprintf("trace-%d", i)
				}
				if i < 2 {
					msg, err := client.SendMessage(ctx, SendMessageInput{Target: target, Body: []byte{0, 255}, SyncMode: MessageSyncModeNoSync, TraceRequested: i%2 == 1})
					if err != nil || msg.TraceID != want || msg.Seq != int64(i+1) {
						t.Fatalf("message: %+v %v", msg, err)
					}
				} else {
					result, err := client.SendPacket(ctx, SendPacketInput{Target: target, Body: []byte{0, 255}, DeliveryMode: DeliveryModeBestEffort, TargetSession: SessionRef{ServingNodeID: 4096, SessionID: "selected"}, TraceRequested: i%2 == 1})
					if err != nil || result.TraceID != want || result.PacketID != uint64(i) || result.TargetSession.SessionID != "selected" {
						t.Fatalf("packet: %+v %v", result, err)
					}
				}
			}
		})
	}
}

func TestHTTPTraceOptionsAndLegacySend(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Header.Get("Authorization") != "Bearer http-only" {
			t.Error("HTTP bearer changed")
		}
		var req map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		trace := string(req["trace_requested"]) == "true"
		if !trace {
			if _, exists := req["trace_requested"]; exists {
				t.Error("default sends should omit trace_requested")
			}
		}
		if string(req["delivery_kind"]) == `"transient"` {
			w.WriteHeader(http.StatusAccepted)
			if trace {
				_, _ = io.WriteString(w, `{"packet_id":9,"trace_id":"http-packet","recipient":{"node_id":4096,"user_id":1025}}`)
			}
			return // 旧 PostPacket 允许空响应正文。
		}
		w.WriteHeader(http.StatusCreated)
		if trace {
			if string(req["sync_mode"]) != `"force_sync"` {
				t.Error("sync_mode not forwarded")
			}
			_, _ = io.WriteString(w, `{"node_id":4096,"seq":7,"trace_id":"http-message","body":"AP8="}`)
		} else {
			_, _ = io.WriteString(w, `{"node_id":4096,"seq":8}`)
		}
	}))
	defer server.Close()
	client := NewHTTPClient(server.URL)
	ctx := context.Background()
	target := UserRef{NodeID: 4096, UserID: 1025}
	msg, err := client.PostMessageWithOptions(ctx, "http-only", SendMessageInput{Target: target, Body: []byte{0, 255}, TraceRequested: true, SyncMode: MessageSyncModeForceSync})
	if err != nil || msg.TraceID != "http-message" || !bytes.Equal(msg.Body, []byte{0, 255}) {
		t.Fatalf("message: %+v %v", msg, err)
	}
	packet, err := client.PostPacketWithOptions(ctx, "http-only", SendPacketInput{Target: target, Body: []byte{0, 255}, DeliveryMode: DeliveryModeRouteRetry, TraceRequested: true})
	if err != nil || packet.TraceID != "http-packet" || packet.PacketID != 9 {
		t.Fatalf("packet: %+v %v", packet, err)
	}
	if msg, err := client.PostMessage(ctx, "http-only", target, []byte("simple")); err != nil || msg.TraceID != "" {
		t.Fatalf("legacy message: %+v %v", msg, err)
	}
	if err := client.PostPacket(ctx, "http-only", target.NodeID, target, []byte("simple"), DeliveryModeBestEffort); err != nil {
		t.Fatal(err)
	}
	if _, err := client.PostPacketWithOptions(ctx, "http-only", SendPacketInput{Target: target, Body: []byte("session"), DeliveryMode: DeliveryModeBestEffort, TargetSession: SessionRef{ServingNodeID: 4096, SessionID: "unsupported"}}); err == nil || requests.Load() != 4 {
		t.Fatal("HTTP silently discarded target_session")
	}
}

func TestReconnectTokenNotLeakedToHTTP(t *testing.T) {
	var httpCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/ws/") {
			if r.Header.Get("Authorization") != "" || r.URL.RawQuery != "" {
				t.Error("credentials in handshake")
			}
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer conn.CloseNow()
			mustReadClientEnvelope(t, conn)
			writeServerEnvelope(t, conn, unixLoginResponse("private-long-connection-token", time.Now().Add(time.Hour).Unix()))
			_, _, _ = conn.Read(context.Background())
			return
		}
		httpCalls.Add(1)
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "private-long-connection-token") || strings.Contains(r.Header.Get("Authorization"), "private-long-connection-token") || strings.Contains(r.URL.String(), "private-long-connection-token") {
			t.Error("reconnect token leaked to HTTP")
		}
		if r.URL.Path == "/auth/login" {
			if r.Header.Get("Authorization") != "" {
				t.Error("HTTP login inherited authentication")
			}
			_, _ = io.WriteString(w, `{"token":"explicit-http"}`)
		} else {
			if r.Header.Get("Authorization") != "Bearer explicit-http" {
				t.Error("explicit HTTP token changed")
			}
			_, _ = io.WriteString(w, `{"nodes":[]}`)
		}
	}))
	defer server.Close()
	cfg := unixConfig("")
	cfg.BaseURL = server.URL
	client := unixClient(t, cfg)
	token, err := client.LoginWithPassword(context.Background(), 4096, 1025, HashedPassword("test-hash"))
	if err != nil || token != "explicit-http" {
		t.Fatalf("HTTP login: %q %v", token, err)
	}
	if _, err := client.HTTP().ListClusterNodes(context.Background(), token); err != nil || httpCalls.Load() != 2 {
		t.Fatalf("HTTP query: %v", err)
	}
}

func TestRecipientCursorStoreAndReconnect(t *testing.T) {
	for _, unix := range []bool{false, true} {
		t.Run(fmt.Sprint(unix), func(t *testing.T) {
			store := NewMemoryCursorStore()
			handler := newUnixHandler()
			targets := []UserRef{{NodeID: 4096, UserID: 1025}, {NodeID: 4096, UserID: 2048}, {NodeID: 4096, UserID: 1}}
			cfg := syncConfig(t, unix, false, func(peer *syncPeer, attempt int) error {
				login, err := syncLogin(peer, "", 0)
				if err != nil {
					return err
				}
				if attempt == 1 {
					for _, target := range targets {
						msg := &pb.Message{Recipient: userRefToProto(target), NodeId: 8192, Seq: 7, Body: []byte{byte(target.UserID)}}
						if err := peer.write(&pb.ServerEnvelope{Body: &pb.ServerEnvelope_MessagePushed{MessagePushed: &pb.MessagePushed{Message: msg}}}); err != nil {
							return err
						}
						ack, err := peer.read()
						if err != nil {
							return err
						}
						if got := cursorFromProto(ack.GetAckMessage().GetCursor()); got != (MessageCursor{Recipient: target, NodeID: 8192, Seq: 7}) {
							return fmt.Errorf("recipient lost in ACK: %+v", got)
						}
					}
					request, err := peer.read()
					if err != nil || request.GetPing() == nil {
						return fmt.Errorf("missing ping: %v", err)
					}
					return nil
				}
				if len(login.SeenMessages) != len(targets) {
					return fmt.Errorf("recipient cursors merged: %v", login.SeenMessages)
				}
				for i, target := range targets {
					if got := cursorFromProto(login.SeenMessages[i]); got != (MessageCursor{Recipient: target, NodeID: 8192, Seq: 7}) {
						return fmt.Errorf("recipient lost in login cursor: %+v", got)
					}
				}
				request, err := peer.read()
				if err != nil {
					return nil
				}
				if err := peer.write(&pb.ServerEnvelope{Body: &pb.ServerEnvelope_Pong{Pong: &pb.Pong{RequestId: request.GetPing().RequestId}}}); err != nil {
					return err
				}
				_, _ = peer.read()
				return nil
			})
			cfg.CursorStore, cfg.Handler = store, handler
			client := unixClient(t, cfg)
			unixReceive(t, handler.logins)
			for range targets {
				unixReceive(t, handler.messages)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := client.Ping(ctx); !errors.Is(err, ErrDisconnected) {
				t.Fatal(err)
			}
			unixReceive(t, handler.logins)
			if err := client.Ping(ctx); err != nil {
				t.Fatal(err)
			}
			seen, _ := store.LoadSeenMessages(ctx)
			for i, target := range targets {
				msg, ok := store.Message(seen[i])
				if !ok || msg.Recipient != target || msg.Body[0] != byte(target.UserID) {
					t.Fatalf("stored recipients merged: %+v", msg)
				}
			}
		})
	}
}

func TestMemoryCursorStoreCommitAndCopies(t *testing.T) {
	store := NewMemoryCursorStore()
	ctx := context.Background()
	msg := Message{Recipient: UserRef{NodeID: 1, UserID: 2}, NodeID: 3, Seq: 4, Body: []byte("body")}
	_ = store.SaveMessage(ctx, msg)
	msg.Body[0] = '!'
	if seen, _ := store.LoadSeenMessages(ctx); len(seen) != 0 {
		t.Fatal("SaveMessage prematurely committed cursor")
	}
	_ = store.SaveCursor(ctx, msg.Cursor())
	_ = store.SaveCursor(ctx, msg.Cursor())
	seen, _ := store.LoadSeenMessages(ctx)
	if !reflect.DeepEqual(seen, []MessageCursor{msg.Cursor()}) {
		t.Fatalf("cursor duplicated: %+v", seen)
	}
	loaded, _ := store.Message(msg.Cursor())
	if string(loaded.Body) != "body" {
		t.Fatal("caller mutated saved body")
	}
	loaded.Body[0] = '?'
	loaded, _ = store.Message(msg.Cursor())
	if string(loaded.Body) != "body" {
		t.Fatal("reader mutated saved body")
	}
	placeholder := MessageCursor{Recipient: UserRef{NodeID: 1, UserID: 99}, NodeID: 3, Seq: 4}
	_ = store.SaveCursor(ctx, placeholder)
	loaded, _ = store.Message(placeholder)
	if loaded.Cursor() != placeholder {
		t.Fatalf("placeholder lost recipient: %+v", loaded)
	}
}
