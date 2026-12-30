package turntf

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/tursom/turntf-go/internal/proto"
)

func TestCurrentUserRPCSelectors(t *testing.T) {
	for _, unix := range []bool{false, true} {
		t.Run(fmt.Sprint(unix), func(t *testing.T) {
			var requests atomic.Int32
			cfg := syncConfig(t, unix, false, func(peer *syncPeer, _ int) error {
				if _, err := syncLogin(peer, "", 0); err != nil {
					return err
				}
				for {
					env, err := peer.read()
					if err != nil {
						return nil
					}
					requests.Add(1)
					var response pb.ServerEnvelope
					var selector *pb.UserRef
					switch body := env.Body.(type) {
					case *pb.ClientEnvelope_GetUser:
						req := body.GetUser
						selector = req.User
						response.Body = &pb.ServerEnvelope_GetUserResponse{GetUserResponse: &pb.GetUserResponse{RequestId: req.RequestId}}
					case *pb.ClientEnvelope_ListMessages:
						req := body.ListMessages
						selector = req.User
						response.Body = &pb.ServerEnvelope_ListMessagesResponse{ListMessagesResponse: &pb.ListMessagesResponse{RequestId: req.RequestId}}
					case *pb.ClientEnvelope_GetUserMetadata:
						req := body.GetUserMetadata
						selector = req.Owner
						response.Body = &pb.ServerEnvelope_GetUserMetadataResponse{GetUserMetadataResponse: &pb.GetUserMetadataResponse{RequestId: req.RequestId}}
					case *pb.ClientEnvelope_UpsertUserMetadata:
						req := body.UpsertUserMetadata
						selector = req.Owner
						response.Body = &pb.ServerEnvelope_UpsertUserMetadataResponse{UpsertUserMetadataResponse: &pb.UpsertUserMetadataResponse{RequestId: req.RequestId}}
					case *pb.ClientEnvelope_DeleteUserMetadata:
						req := body.DeleteUserMetadata
						selector = req.Owner
						response.Body = &pb.ServerEnvelope_DeleteUserMetadataResponse{DeleteUserMetadataResponse: &pb.DeleteUserMetadataResponse{RequestId: req.RequestId}}
					case *pb.ClientEnvelope_ScanUserMetadata:
						req := body.ScanUserMetadata
						selector = req.Owner
						response.Body = &pb.ServerEnvelope_ScanUserMetadataResponse{ScanUserMetadataResponse: &pb.ScanUserMetadataResponse{RequestId: req.RequestId}}
					case *pb.ClientEnvelope_UpsertUserAttachment:
						req := body.UpsertUserAttachment
						selector = req.Owner
						if req.AttachmentType != pb.AttachmentType_ATTACHMENT_TYPE_CHANNEL_SUBSCRIPTION && req.AttachmentType != pb.AttachmentType_ATTACHMENT_TYPE_USER_BLACKLIST {
							return fmt.Errorf("unexpected self attachment type")
						}
						response.Body = &pb.ServerEnvelope_UpsertUserAttachmentResponse{UpsertUserAttachmentResponse: &pb.UpsertUserAttachmentResponse{RequestId: req.RequestId}}
					case *pb.ClientEnvelope_DeleteUserAttachment:
						req := body.DeleteUserAttachment
						selector = req.Owner
						response.Body = &pb.ServerEnvelope_DeleteUserAttachmentResponse{DeleteUserAttachmentResponse: &pb.DeleteUserAttachmentResponse{RequestId: req.RequestId}}
					case *pb.ClientEnvelope_ListUserAttachments:
						req := body.ListUserAttachments
						selector = req.Owner
						response.Body = &pb.ServerEnvelope_ListUserAttachmentsResponse{ListUserAttachmentsResponse: &pb.ListUserAttachmentsResponse{RequestId: req.RequestId}}
					default:
						return fmt.Errorf("unexpected RPC %T", body)
					}
					if selector != nil {
						return fmt.Errorf("self selector should be omitted: %v", selector)
					}
					if err := peer.write(&response); err != nil {
						return err
					}
				}
			})
			c := unixClient(t, cfg)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			target := UserRef{NodeID: 4096, UserID: 2048}
			calls := []func() error{
				func() error { _, e := c.GetUser(ctx, UserRef{}); return e },
				func() error { _, e := c.WSListMessages(ctx, UserRef{}, 10); return e },
				func() error { _, e := c.WSGetUserMetadata(ctx, UserRef{}, "profile:key"); return e },
				func() error {
					_, e := c.WSUpsertUserMetadata(ctx, UserRef{}, "profile:key", UpsertUserMetadataRequest{Value: []byte("v")})
					return e
				},
				func() error { _, e := c.WSDeleteUserMetadata(ctx, UserRef{}, "profile:key"); return e },
				func() error { _, e := c.WSScanUserMetadata(ctx, UserRef{}, ScanUserMetadataRequest{}); return e },
				func() error { _, e := c.SubscribeChannel(ctx, "", UserRef{}, target); return e },
				func() error { _, e := c.UnsubscribeChannel(ctx, UserRef{}, target); return e },
				func() error { _, e := c.ListSubscriptions(ctx, UserRef{}); return e },
				func() error { _, e := c.BlockUser(ctx, "", UserRef{}, target); return e },
				func() error { _, e := c.UnblockUser(ctx, "", UserRef{}, target); return e },
				func() error { _, e := c.ListBlockedUsers(ctx, "", UserRef{}); return e },
				func() error { _, e := c.ListAttachments(ctx, UserRef{}, ""); return e },
			}
			for i, call := range calls {
				if err := call(); err != nil {
					t.Fatalf("self RPC %d: %v", i, err)
				}
			}
			if requests.Load() != int32(len(calls)) {
				t.Fatalf("requests=%d", requests.Load())
			}
		})
	}
}

func TestCurrentUserHTTPSelectors(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if !strings.HasPrefix(r.URL.Path, "/nodes/0/users/0") {
			t.Errorf("self sentinel path: %s", r.URL.Path)
		}
		_, _ = io.WriteString(w, `{}`)
	}))
	defer server.Close()
	c := NewHTTPClient(server.URL)
	ctx := context.Background()
	target := UserRef{NodeID: 4096, UserID: 2048}
	calls := []func() error{
		func() error { _, e := c.GetUser(ctx, "", UserRef{}); return e },
		func() error { _, e := c.ListMessages(ctx, "", UserRef{}, 10, 0, 0); return e },
		func() error { _, e := c.GetUserMetadata(ctx, "", UserRef{}, "profile:key"); return e },
		func() error {
			_, e := c.UpsertUserMetadata(ctx, "", UserRef{}, "profile:key", UpsertUserMetadataRequest{Value: []byte("v")})
			return e
		},
		func() error { _, e := c.DeleteUserMetadata(ctx, "", UserRef{}, "profile:key"); return e },
		func() error { _, e := c.ScanUserMetadata(ctx, "", UserRef{}, ScanUserMetadataRequest{}); return e },
		func() error { return c.CreateSubscription(ctx, "", UserRef{}, target) },
		func() error { _, e := c.BlockUser(ctx, "", UserRef{}, target); return e },
		func() error { _, e := c.UnblockUser(ctx, "", UserRef{}, target); return e },
		func() error { _, e := c.ListBlockedUsers(ctx, "", UserRef{}); return e },
		func() error { _, e := c.ListAttachments(ctx, "", UserRef{}, ""); return e },
		func() error {
			_, e := c.DeleteAttachment(ctx, "", UserRef{}, target, AttachmentTypeChannelSubscription)
			return e
		},
	}
	for i, call := range calls {
		if err := call(); err != nil {
			t.Fatalf("HTTP self call %d: %v", i, err)
		}
	}
	if requests.Load() != int32(len(calls)) {
		t.Fatalf("requests=%d", requests.Load())
	}
}

func TestInvalidSelfSelectorsRejectedBeforeIO(t *testing.T) {
	c, err := NewClient(unixConfig(""))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	h := NewHTTPClient("http://unused.invalid")
	ctx := context.Background()
	for _, ref := range []UserRef{{NodeID: 1}, {UserID: 2}, {NodeID: -1, UserID: 2}, {NodeID: 1, UserID: -2}} {
		calls := []func() error{
			func() error { _, e := c.GetUser(ctx, ref); return e },
			func() error { _, e := c.WSListMessages(ctx, ref, 10); return e },
			func() error { _, e := c.WSGetUserMetadata(ctx, ref, "profile:key"); return e },
			func() error { _, e := c.ListAttachments(ctx, ref, ""); return e },
			func() error { _, e := h.GetUser(ctx, "", ref); return e },
			func() error { _, e := h.ListMessages(ctx, "", ref, 10, 0, 0); return e },
			func() error { _, e := h.ScanUserMetadata(ctx, "", ref, ScanUserMetadataRequest{}); return e },
			func() error { _, e := h.ListAttachments(ctx, "", ref, ""); return e },
		}
		for i, call := range calls {
			if e := call(); e == nil || !strings.Contains(e.Error(), "invalid") {
				t.Fatalf("ref=%+v call=%d: %v", ref, i, e)
			}
		}
	}
	target := UserRef{NodeID: 1, UserID: 2}
	for _, kind := range []AttachmentType{AttachmentTypeChannelManager, AttachmentTypeChannelWriter} {
		if _, e := c.UpsertAttachment(ctx, UserRef{}, target, kind, nil); e == nil || !strings.Contains(e.Error(), "invalid owner") {
			t.Fatalf("channel owner omitted: %v", e)
		}
		if _, e := h.ListAttachments(ctx, "", UserRef{}, kind); e == nil || !strings.Contains(e.Error(), "invalid owner") {
			t.Fatalf("HTTP channel owner omitted: %v", e)
		}
	}
	if _, e := c.UpdateUser(ctx, UserRef{}, UpdateUserRequest{}); e == nil || !strings.Contains(e.Error(), "invalid user") {
		t.Fatalf("update unexpectedly allowed self omission: %v", e)
	}
}

func TestOperationsStatusPreservesEventLogTrim(t *testing.T) {
	status := operationsStatusFromProto(&pb.OperationsStatus{EventLogTrim: &pb.EventLogTrimStatus{TrimmedTotal: 19, LastTrimmedAt: "trimmed-at"}})
	if status.EventLogTrim.TrimmedTotal != 19 || status.EventLogTrim.LastTrimmedAt != "trimmed-at" {
		t.Fatalf("event_log_trim lost: %+v", status)
	}
}
