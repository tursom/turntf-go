package turntf

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/coder/websocket"
)

const defaultUnixMaxFrameBytes = 1 << 20

// unixTransport 的 reader 由登录阶段和 readLoop 顺序复用；只有一个读者。
// 写锁支持等待期间取消；帧开始写入后任何错误都关闭连接，避免复用半帧。
type unixTransport struct {
	conn      net.Conn
	reader    *bufio.Reader
	maxFrame  int
	writeSem  chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

func newUnixTransport(conn net.Conn, maxFrame int) *unixTransport {
	return &unixTransport{
		conn: conn, reader: bufio.NewReader(conn), maxFrame: maxFrame,
		writeSem: make(chan struct{}, 1), done: make(chan struct{}),
	}
}

func dialUnixTransport(ctx context.Context, path string, maxFrame int, realtime bool) (clientTransport, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
	if err != nil {
		return nil, &ConnectionError{Op: "dial unix", Err: err}
	}
	t := newUnixTransport(conn, maxFrame)
	mode := byte(1)
	if realtime {
		mode = 2
	}
	header := []byte{'T', 'N', 'T', 'F', 1, mode, 0, 0}
	if err := t.writeBuffers(ctx, net.Buffers{header}); err != nil {
		return nil, &ConnectionError{Op: "unix handshake", Err: err}
	}
	return t, nil
}

// ioContext 在取消时直接关闭 socket，使无期限/阻塞中的 read/write 立即退出。
// 回调不修改 deadline，结束时无需等待回调来防止它污染下一帧的期限。
func (t *unixTransport) ioContext(ctx context.Context, setDeadline func(time.Time) error, budget time.Duration) (func() bool, error) {
	if err := ctx.Err(); err != nil {
		_ = t.CloseNow()
		return nil, err
	}
	deadline := time.Now().Add(budget)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := setDeadline(deadline); err != nil {
		_ = t.CloseNow()
		return nil, err
	}
	return context.AfterFunc(ctx, func() { _ = t.CloseNow() }), nil
}

func (t *unixTransport) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	stop, err := t.ioContext(ctx, t.conn.SetReadDeadline, 45*time.Second)
	if err != nil {
		return 0, nil, err
	}
	defer stop()
	var header [4]byte
	if _, err = io.ReadFull(t.reader, header[:]); err != nil {
		return 0, nil, t.ioError(ctx, err)
	}
	n := binary.BigEndian.Uint32(header[:])
	if n == 0 || uint64(n) > uint64(t.maxFrame) {
		_ = t.CloseNow()
		return 0, nil, &ProtocolError{Message: fmt.Sprintf("invalid unix frame length %d (limit %d)", n, t.maxFrame)}
	}
	payload := make([]byte, int(n))
	if _, err = io.ReadFull(t.reader, payload); err != nil {
		return 0, nil, t.ioError(ctx, err)
	}
	return websocket.MessageBinary, payload, nil
}

func (t *unixTransport) Write(ctx context.Context, _ websocket.MessageType, payload []byte) error {
	if len(payload) == 0 || len(payload) > t.maxFrame {
		_ = t.CloseNow()
		return &ProtocolError{Message: fmt.Sprintf("invalid unix frame length %d (limit %d)", len(payload), t.maxFrame)}
	}
	select {
	case t.writeSem <- struct{}{}:
		defer func() { <-t.writeSem }()
	case <-ctx.Done():
		return ctx.Err()
	case <-t.done:
		return net.ErrClosed
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	// net.Buffers 只推进本地 slice header，不改变调用方 payload 内容。
	return t.writeBuffers(ctx, net.Buffers{header[:], payload})
}

func (t *unixTransport) writeBuffers(ctx context.Context, buffers net.Buffers) error {
	stop, err := t.ioContext(ctx, t.conn.SetWriteDeadline, 10*time.Second)
	if err != nil {
		return err
	}
	defer stop()
	var want int64
	for _, b := range buffers {
		want += int64(len(b))
	}
	n, err := buffers.WriteTo(t.conn)
	if err == nil && n != want {
		err = io.ErrShortWrite
	}
	if err != nil {
		return t.ioError(ctx, err)
	}
	return nil
}

func (t *unixTransport) ioError(ctx context.Context, err error) error {
	_ = t.CloseNow()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// socket deadline 与 context timer 可能同时到期，保留调用方期限分类。
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return err
}

func (t *unixTransport) Close(websocket.StatusCode, string) error { return t.CloseNow() }

func (t *unixTransport) CloseNow() error {
	t.closeOnce.Do(func() {
		close(t.done)
		_ = t.conn.Close()
	})
	return nil
}
